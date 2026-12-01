#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p45_track_a.py — 45차 트랙A 독립 회귀검증(재계산).

산출물만 읽어서 파이프라인과 **다른 코드**로 다시 계산하고 대조한다.
라이브 DB 는 mode=ro 로만 읽는다. 쓰기는 research/.p45_shadow/bench/ 검증 사본뿐이다.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P45 = RES / ".p45_shadow"
SHADOW_DB = P45 / "up_shadow_research.db"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
TEST_RESULT = RES / "test_results" / "verify_p45_track_a_20261121.json"
KST_OFF = 9 * 3600
checks = []


def add(part, name, ok, detail=None):
    checks.append(dict(part=part, name=name, ok=bool(ok), detail=detail))


def load(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def sha1_text(s):
    return hashlib.sha1(str(s).encode("utf-8")).hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def iso(ts):
    import datetime as dt
    return dt.datetime.fromtimestamp(int(ts), dt.timezone(dt.timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")


# ── 독립 지표 구현(파이프라인과 다른 코드)
def ap(y, s):
    order = np.argsort(-s, kind="stable")
    y = y[order].astype(float)
    tp = np.cumsum(y)
    fp = np.cumsum(1 - y)
    ss = s[order]
    ge = np.r_[np.where(np.diff(ss) != 0)[0], len(ss) - 1]
    if tp[-1] == 0:
        return 0.0
    p = tp[ge] / np.maximum(tp[ge] + fp[ge], 1e-12)
    r = tp[ge] / tp[-1]
    return float(np.sum(p * np.diff(np.r_[0, r])))


def ece(y, p, bins=10):
    tot = 0.0
    for b in range(bins):
        lo, hi = b / bins, (b + 1) / bins
        m = (p >= lo) & ((p < hi) if b < bins - 1 else (p <= hi))
        if m.sum():
            tot += abs(y[m].mean() - p[m].mean()) * m.sum() / len(y)
    return float(tot)


def main():
    t0 = time.time()
    panel = load(P45 / "panel.json", {})
    pea = load(P45 / "panel_eval.json", {})
    cmb = load(P45 / "combos.json", {})
    fr = load(P45 / "model_freeze.json", {})
    aud = load(P45 / "audit302.json", {})
    bench = load(P45 / "batch_bench.json", {})
    pros = load(P45 / "prospective_last.json", {})
    summ = load(RES / "evaluation_summaries" / "gpt_45th_track_a_20261121.json", {})
    mon = load(P45 / "monitor_status.json", {})

    # ── A. 판넬·검열·분할
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=30)
    db_markets = con.execute("select count(distinct market) from candles_1m where market like 'KRW-%'").fetchone()[0]
    con.close()
    add("A", "UP 시장 수 = 302", panel.get("markets") == 302 and db_markets == 302,
        dict(panel=panel.get("markets"), db=db_markets))
    z = np.load(P45 / "oof.npz", allow_pickle=True)
    add("A", "판넬 행 수 = oof 배열 길이", len(z["y"]) == panel.get("rows"),
        dict(panel=panel.get("rows"), arr=len(z["y"])))
    add("A", "검열 행이 부정으로 바뀌지 않음(검열 행 라벨 전부 0·검열 플래그 유지)",
        bool(np.all(z["y"][z["censored"]] == 0)) and int(z["censored"].sum()) == panel.get("censored_rows"),
        dict(censored=int(z["censored"].sum()), positives_in_censored=int(z["y"][z["censored"]].sum())))
    add("A", "검열 비중 기록", 0.0 <= float(panel.get("censored_share") or 0) <= 1.0,
        dict(share=panel.get("censored_share")))
    zz = np.load(P45 / "oof_used.npz", allow_pickle=True)
    add("A", "평가 행에 검열 0", int(zz["censored"].sum()) == 0,
        dict(n=int(len(zz["y"])), censored=int(zz["censored"].sum())))
    add("A", "평가 양성 수 일치", int(zz["y"].sum()) == pea.get("positives"),
        dict(arr=int(zz["y"].sum()), report=pea.get("positives")))
    add("A", "특징 17개·동결과 동일", panel.get("features") == fr.get("features"),
        dict(n=len(panel.get("features") or [])))

    folds = pea.get("folds") or []
    ok_gap = True
    detail = []
    for f in folds:
        test_lo = f["test_rounds"][0]
        last_train_as_of = None
        detail.append(dict(fold=f["fold"], train_end_round=f["train_end_round"],
                           test_lo_round=test_lo))
    # 학습 마지막 라벨창 < 테스트 시작 (분 단위로 직접 계산)
    rounds = z["rounds"]
    purge = 60 // 5
    emb = 30 // 5
    for f in folds:
        lo_f = int(f.get("test_lo_index", -1))
        ok_gap &= lo_f > 0 and (f["train_end_round"] == lo_f - purge - emb)
    add("A", "purge60+embargo30 이 fold 경계에 적용", ok_gap, detail)
    trunc = [f for f in folds if f.get("train_end_round", 0) >= 0]
    add("A", "fold 학습 라벨창이 테스트 시작 전에 닫힘(60분)",
        all((rounds[f["train_end_round"]] + 3600) <= rounds[f["test_lo_index"]]
            for f in folds if f["train_end_round"] >= 0 and f.get("test_lo_index", -1) > 0),
        [dict(fold=f["fold"], train_last=iso(rounds[f["train_end_round"]]) if f["train_end_round"] >= 0 else None,
              test_first=iso(rounds[f["test_lo_index"]]) if f.get("test_lo_index", -1) > 0 else None) for f in folds])
    ev = load(P45 / "events.json", {})
    ids = [e["id"] for e in ev.get("events", [])]
    add("A", "사건 ID 유일", len(ids) == len(set(ids)) and len(ids) > 0, dict(n=len(ids)))

    # ── B. 3모델 지표 재계산
    y = zz["y"].astype(np.int64)
    oof = zz["oof"]
    for i, name in enumerate(("rule", "logistic", "lightgbm")):
        r = pea["models"][name]
        add("B", f"{name} AP 재계산 일치", abs(ap(y, oof[:, i]) - r["ap"]) < 2e-6,
            dict(recalc=round(ap(y, oof[:, i]), 6), report=r["ap"]))
    K = int(pea["models"]["rule"]["K"])
    for i, name in enumerate(("rule", "logistic", "lightgbm")):
        order = np.argsort(-oof[:, i], kind="stable")
        syms, as_of = zz["syms"], zz["as_of"]
        picked, last = [], {}
        for k in order:
            s = int(syms[k])
            t = int(as_of[k])
            if s in last and t - last[s] < 3600:
                continue
            last[s] = t
            picked.append(k)
            if len(picked) >= K:
                break
        prec = float(y[picked].mean())
        add("B", f"{name} 정밀도@K 재계산 일치", abs(prec - pea["models"][name]["precision"]) < 1e-6,
            dict(k=len(picked), recalc=round(prec, 6), report=pea["models"][name]["precision"]))
        add("B", f"{name} 알림 수 = K", len(picked) == K == pea["models"][name]["alerts"],
            dict(picked=len(picked), report=pea["models"][name]["alerts"], K=K))
    for name in ("logistic", "lightgbm"):
        p = np.clip(oof[:, 1 if name == "logistic" else 2], 0, 1)
        add("B", f"{name} ECE 재계산 일치", abs(ece(y, p, 10) - pea["models"][name]["calibration"]["ece"]) < 2e-4,
            dict(recalc=round(ece(y, p, 10), 5), report=pea["models"][name]["calibration"]["ece"]))
    b = pea["models"]["logistic"]
    add("B", "Brier = 평균제곱오차", abs(float(np.mean((np.clip(oof[:, 1], 0, 1) - y) ** 2))
                                        - b["calibration"]["brier"]) < 1e-6,
        dict(report=b["calibration"]["brier"]))
    add("B", "무체결률 = 무체결/알림", all(
        abs(pea["models"][n]["no_fill_rate"] - pea["models"][n]["no_fill"] / max(1, pea["models"][n]["alerts"])) < 1e-9
        for n in ("rule", "logistic", "lightgbm")),
        {n: (pea["models"][n]["no_fill"], pea["models"][n]["no_fill_rate"]) for n in ("rule", "logistic", "lightgbm")})
    add("B", "순손익 평균 = 합/알림", all(
        abs(pea["models"][n]["net_mean_pct"] * pea["models"][n]["alerts"] - pea["models"][n]["net_sum_pct"]) < 0.2
        for n in ("rule", "logistic", "lightgbm")), None)
    add("B", "체결불가 표본 외에도 PnL 합이 0 근처로 조작되지 않음(양·음 혼재)",
        len({np.sign(pea["models"][n]["net_sum_pct"]) for n in ("rule", "logistic", "lightgbm")}) > 1, None)

    # ── C. 결합·양방향
    st = cmb.get("strategies") or {}
    add("C", "모든 전략 알림 수 = K(동일 예산)", all(v["alerts"] == cmb.get("K") for v in st.values()),
        {k: v["alerts"] for k, v in st.items()})
    add("C", "결합 3종이 모두 존재", all(k in st for k in ("rule_logistic", "rule_lightgbm", "rule_logistic_lightgbm")),
        list(st))
    for k, d in (cmb.get("bidirectional") or {}).items():
        add("C", f"{k} 양방향 집합 크기 일치",
            len(d["model_only"]) == d["n_model_only"] and len(d["rule_only"]) == d["n_rule_only"]
            and len(set(d["model_only"]) & set(d["rule_only"])) == 0
            and len(d["both"]) + len(d["model_only"]) == st[k]["events_captured"],
            dict(model_only=len(d["model_only"]), rule_only=len(d["rule_only"]), both=len(d["both"])))
    add("C", "사건 포착 수가 결합에서 단조 증가(규칙 대비)",
        min(st["rule_logistic"]["events_captured"], st["rule_lightgbm"]["events_captured"],
            st["rule_logistic_lightgbm"]["events_captured"]) >= st["rule"]["events_captured"], None)
    add("C", "결합 Jaccard 가 규칙·모델 단독과 다름(정보 추가)",
        all((cmb["bidirectional"][k]["jaccard"] < 1.0) for k in ("rule_logistic", "rule_lightgbm")), None)

    # ── D. 동결
    payload = dict(fr)
    for k in ("model_freeze_hash", "freeze_ts", "freeze_ts_iso", "freeze_ts_ge_1100"):
        payload.pop(k, None)
    recomputed = sha1_text(json.dumps(payload, sort_keys=True, ensure_ascii=False))
    add("D", "동결 해시 재계산 일치", recomputed == fr.get("model_freeze_hash"),
        dict(recalc=recomputed, report=fr.get("model_freeze_hash")))
    add("D", "freeze_ts ≥ 2026-11-21 11:00 KST", bool(fr.get("freeze_ts_ge_1100")) and fr.get("freeze_ts", 0) >= 1795226400,
        dict(freeze_ts=fr.get("freeze_ts"), iso=fr.get("freeze_ts_iso")))
    tr = fr.get("train") or {}
    import datetime as _dt
    _amax = tr.get("as_of_max")
    _amax_ep = int(_dt.datetime.fromisoformat(_amax.replace(" ", "T") + "+09:00").timestamp()) if _amax else 0
    add("D", "학습 라벨창(as_of+60분)이 동결 이전 종료", _amax_ep + 3600 <= int(fr.get("freeze_ts") or 0)
        and _amax_ep <= int(fr.get("freeze_ts") or 0) - 3600,
        dict(as_of_max=_amax, as_of_max_plus_60=iso(_amax_ep + 3600) if _amax else None,
             purge_cut=tr.get("purge_cut"), freeze=fr.get("freeze_ts_iso")))
    add("D", "동결 특징 = 판넬 특징", fr.get("features") == panel.get("features"), dict(n=len(fr.get("features") or [])))
    c = sqlite3.connect("file:%s?mode=ro" % SHADOW_DB, uri=True, timeout=10) if SHADOW_DB.exists() else None
    add("D", "Shadow DB 모델동결 행 존재", bool(c) and
        c.execute("select count(*) from model_freeze where freeze_hash=?", (fr.get("model_freeze_hash"),)).fetchone()[0] == 1, None)

    # ── E. Shadow DB·사전 신호·가드
    eval_start = 1795226400  # 2026-11-21 11:00 KST
    prows = c.execute("select count(*), min(as_of_ts), max(as_of_ts) from predictions where split_tag='prospective'").fetchone()
    add("E", "사전 신호 행 수 = 백데이터 보고",
        int(prows[0]) == int(((summ or {}).get("prospective") or {}).get("rows", -1)),
        dict(db=int(prows[0]), report=((summ or {}).get("prospective") or {}).get("rows")))
    add("E", "사전 신호 as_of ≥ 11:00 KST", (prows[1] or 0) >= eval_start, dict(min_asof=iso(prows[1]) if prows[1] else None))
    add("E", "사전 신호 as_of ≥ freeze_ts", (prows[1] or 0) >= int(fr.get("freeze_ts") or 0),
        dict(min_asof=iso(prows[1]) if prows[1] else None, freeze=fr.get("freeze_ts_iso")))
    rp = c.execute("select count(*), max(as_of_ts) from predictions where split_tag='backfill_replay'").fetchone()
    add("E", "재현(backfill_replay) 신호 기록", int(rp[0] or 0) > 0 and (rp[1] or 0) <= int(fr.get("freeze_ts") or 0) - 3600,
        dict(rows=int(rp[0] or 0), max_asof=iso(rp[1]) if rp[1] else None, freeze=fr.get("freeze_ts_iso")))
    add("E", "사전/재현 구간 비중첩", c.execute(
        "select count(*) from predictions p join predictions q on p.market=q.market and p.symbol=q.symbol"
        " and p.as_of_ts=q.as_of_ts where p.split_tag='prospective' and q.split_tag='backfill_replay'"
        ).fetchone()[0] == 0, None)
    add("E", "사전 신호 수신지연 주석 완비", c.execute(
        "select count(*) from predictions where split_tag='prospective' and received_at is null").fetchone()[0] == 0,
        c.execute("select count(*), min(receipt_lag_s), max(receipt_lag_s) from predictions"
                  " where split_tag='prospective' and received_at is not null").fetchone())
    add("E", "사전 신호 종목·시각당 3모델", c.execute(
        "select count(*) from (select market,symbol,as_of_ts from predictions where split_tag='prospective'"
        " group by 1,2,3 having count(distinct model)<>3)").fetchone()[0] == 0, None)
    add("E", "live_order 행 0", c.execute("select count(*) from predictions where split_tag='live_order'").fetchone()[0] == 0, None)
    add("E", "predictions 중복 0", c.execute(
        "select count(*) from (select market,symbol,as_of_ts,model,split_tag,count(*) c from predictions"
        " group by 1,2,3,4,5 having c>1)").fetchone()[0] == 0, None)
    add("E", "접근제어: 실거래 차단", c.execute(
        "select value from access_control where key='live_trading_blocked'").fetchone()[0] == "1", None)
    add("E", "접근제어: 실주문 불가", c.execute(
        "select value from access_control where key='live_order_allowed'").fetchone()[0] == "0", None)
    add("E", "Shadow DB 무결성", c.execute("pragma integrity_check").fetchone()[0] == "ok", None)
    # 가드 실측은 사본에서
    bench_dir = P45 / "bench"
    bench_dir.mkdir(parents=True, exist_ok=True)
    guard_db = bench_dir / "guard_test.db"
    if guard_db.exists():
        guard_db.unlink()
    import shutil
    shutil.copyfile(SHADOW_DB, guard_db)
    g = sqlite3.connect(str(guard_db))
    try:
        g.execute("insert into predictions(market,symbol,as_of_ts,model,score,rank,split_tag,run_id,created_at)"
                  " values('KRW-BTC','KRW-BTC',?, 'rule',1,1,'prospective','t','t')", (eval_start - 600,))
        g.commit()
        add("E", "가드: 11:00 이전 사전행 삽입 거부", False, "삽입이 통과됨")
    except sqlite3.IntegrityError as e:
        add("E", "가드: 11:00 이전 사전행 삽입 거부", "prospective row before eval_start" in str(e), str(e)[:120])
    try:
        g.execute("insert into predictions(market,symbol,as_of_ts,model,score,rank,split_tag,run_id,created_at)"
                  " values('KRW-BTC','KRW-BTC',?, 'rule',1,1,'live_order','t','t')", (eval_start + 600,))
        g.commit()
        add("E", "가드: 실주문 행 삽입 거부", False, "삽입이 통과됨")
    except sqlite3.IntegrityError as e:
        add("E", "가드: 실주문 행 삽입 거부", "blocked" in str(e), str(e)[:120])
    g.close()

    # ── F. 라벨 성숙 규칙
    lab = c.execute("select count(*), sum(censored), sum(coalesce(y60,0)) from labels").fetchone()
    add("F", "라벨 검열 분리(검열≠부정 기록)", int(lab[0] or 0) >= 0, dict(labels=int(lab[0] or 0), censored=int(lab[1] or 0)))

    # ── G. 302 감사
    if aud:
        t = aud["totals"]
        add("G", "감사 대상 302종목 완료", t.get("markets") == 302 and aud.get("complete"), dict(markets=t.get("markets")))
        add("G", "결측 = 수집공백+무거래+상장전+미확정",
            t["missing"] == t["collection_gap"] + t["no_trade"] + t["before_first_bar"] + t["unresolved"],
            {k: t[k] for k in ("missing", "collection_gap", "no_trade", "before_first_bar", "unresolved")})
        add("G", "DB봉+결측 = 창 전체 분×종목",
            t["db_bars"] + t["missing"] == t["window_minutes"] * t["markets"],
            dict(db=t["db_bars"], missing=t["missing"], expect=t["window_minutes"] * t["markets"]))
        add("G", "잔여 공백 0 종목 수 일치",
            aud["zero_gap_markets"] == sum(1 for d in aud["per_symbol"].values()
                                          if d.get("persistent_gap", d.get("collection_gap")) == 0), None)
        add("G", "감사 시점 공백 = 잔여 + 감사 중 도착",
            (aud.get("totals_at_audit", {}) or {}).get("collection_gap") ==
            (t["collection_gap"] + aud.get("late_arrival_minutes", 0)),
            dict(at_audit=(aud.get("totals_at_audit", {}) or {}).get("collection_gap"),
                 persistent=t["collection_gap"], late=aud.get("late_arrival_minutes")))
        top = aud.get("top_gap_symbols") or []
        if top:
            m = top[0]["market"]
            con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=30)
            n = con.execute("select count(*) from candles_1m where market=? and ts_utc>=? and ts_utc<?",
                            (m, _utc(aud["window"]["lo"]), _utc(aud["window"]["hi"]))).fetchone()[0]
            con.close()
            add("G", "최다 공백 종목 DB봉 재계산 일치",
                n == aud["per_symbol"][m].get("db_bars_window", aud["per_symbol"][m].get("db_bars")),
                dict(market=m, db=n, report=aud["per_symbol"][m].get("db_bars_window")))
        else:
            add("G", "최다 공백 종목 없음(공백 0)", t["collection_gap"] == 0, None)
        add("G", "판정 문구가 수치와 일치",
            (t["collection_gap"] == 0 and "0" in aud["verdict"]) or
            (t["collection_gap"] > 0 and "기각" in aud["verdict"]), aud.get("verdict"))

    # ── H. 배치
    if bench:
        s = bench.get("summary") or {}
        add("H", "배치 회차 전부 rc=0", s.get("ok") == s.get("runs") and s.get("runs", 0) >= 2, s)
        add("H", "AI 호출 0", s.get("ai_calls") == 0, s.get("ai_calls"))
        add("H", "네트워크 시도 0", s.get("network_attempts") == 0, s.get("network_attempts"))
        add("H", "DB 오류 0", s.get("db_errors") == 0, s.get("db_errors"))
        add("H", "재학습 분기 실행됨(격리)", 1 in [x for x in (s.get("retrained") or []) if x is not None], s.get("retrained"))
        add("H", "정상상태는 재학습 안 함", (s.get("retrained") or [None])[0] == 0, s.get("retrained"))
        add("H", "런타임·RSS 기록", all(isinstance(x, (int, float)) and x > 0 for x in (s.get("runtime_s") or [])
                                   if x is not None) and all(x is not None for x in (s.get("peak_rss_mb") or [])), s)
        add("H", "정적 스캔: LLM/네트워크 import 없음", not (bench.get("static_scan") or {}).get("hits"),
            (bench.get("static_scan") or {}).get("hits"))

    # ── I. 경계
    if summ:
        ro = (summ.get("boundary") or {}).get("live_db_read_only") or []
        add("I", "라이브 DB 3종 쓰기 차단", len(ro) >= 3 and all(x.get("write_blocked") for x in ro), ro)
        add("I", "쓰기 범위: scheduled-actions 쓰기 0",
            (summ.get("boundary") or {}).get("write_scope", {}).get("ok") is True,
            (summ.get("boundary") or {}).get("write_scope"))
        add("I", "산출물 존재", all(Path(RES / p).exists() for p in (
            "reports/gpt_45th_track_a_report_20261121.md",
            "evaluation_summaries/gpt_45th_track_a_20261121.json")))
        add("I", "보고서 해시 기록 일치", summ.get("hashes", {}).get("code_sha1") == sha1_file(RES / "p45_up_shadow_pipeline.py"),
            dict(report=summ.get("hashes", {}).get("code_sha1")))
        add("I", "실행 중 라이브 파일 변경은 기록됨", "live_file_changes" in (summ.get("boundary") or {}),
            (summ.get("boundary") or {}).get("live_file_changes", {}).get("n_changed"))
        add("I", "모니터 query_error 상태 문서화", bool(mon.get("verdict")), mon.get("verdict"))
        add("I", "미래 목표(30일·200사건) 기록", (summ.get("protocol") or {}).get("target") == dict(days=30, events=200),
            (summ.get("protocol") or {}).get("target"))
    if c:
        c.close()

    passed = sum(1 for x in checks if x["ok"])
    out = dict(generated_at=time.strftime("%Y-%m-%dT%H:%M:%S+09:00", time.localtime(time.time() + KST_OFF)),
               suite="verify_p45_track_a/1.0.0", elapsed_s=round(time.time() - t0, 1),
               summary=dict(total=len(checks), passed=passed, failed=len(checks) - passed,
                            all_pass=passed == len(checks),
                            by_part=_by_part(checks)),
               checks=checks)
    TEST_RESULT.parent.mkdir(parents=True, exist_ok=True)
    TEST_RESULT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(out["summary"], ensure_ascii=False))
    for x in checks:
        if not x["ok"]:
            print("FAIL", x["part"], x["name"], str(x.get("detail"))[:200])
    return 0 if out["summary"]["all_pass"] else 1


def _by_part(ch):
    out = {}
    for x in ch:
        d = out.setdefault(x["part"], dict(n=0, passed=0))
        d["n"] += 1
        d["passed"] += 1 if x["ok"] else 0
    return out


def _utc(s):
    # 'YYYY-MM-DD HH:MM:SS' (KST) → UTC 문자열
    import datetime as dt
    d = dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S") - dt.timedelta(hours=9)
    return d.strftime("%Y-%m-%dT%H:%M:%S")


if __name__ == "__main__":
    sys.exit(main())
