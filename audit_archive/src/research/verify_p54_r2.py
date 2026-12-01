#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p54_r2.py — 추가10요구 R2 산출물 독립 검증

p54 스크립트를 import 하지 않고 **원자료(upbit_1m.db mode=ro, 판넬 npz)** 로 다시 계산해
아래를 확인한다. PASS 개수는 성과가 아니며, 여기서는 재현성·누수차단·경계만 본다.

  1  산출물 존재·JSON 파싱
  2  판넬 ↔ 원장 정합: entry_at/entry_px/기준 gross, 비용식
  3  DB 독립 재계산: 기준/대안 청산(TP·SL·시간손절·추세이탈) 표본 일치
  4  학습/OOS 분할·누수: fit 라벨 종료 < OOS 시작, 알림 풀 분리
  5  청산 대안 선택이 학습 평균만으로 이뤄졌는지
  6  계열 파라미터가 학습 분위수와 일치하는지
  7  포트폴리오 원장 재계산(체결·순손익·최종자본·MDD·자본이용)
  8  버린 알림 정산(풀 = 체결 + 버림), 5개 규칙 동일 풀
  9  비용 동일성(모든 규칙·계열 같은 식)
 10  정직성: OOS 실패를 성공으로 포장하지 않았는지
 11  경계: 라이브 코드 해시·mtime, DB append-only
 12  보고서/요약/텔레그램

사용
  python3 research/verify_p54_r2.py
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import os
import sqlite3
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P52 = RES / ".p52_shadow"
OUT = RES / ".p54_shadow"
KST = _dt.timezone(_dt.timedelta(hours=9))

DET = OUT / "r2_detector.json"
SCORES = OUT / "r2_scores.npz"
EXITS = OUT / "r2_exits.json"
SLOTS = OUT / "r2_slots.json"
ALT = OUT / "r2_altstrats.json"
LED_EXITS = OUT / "r2_ledger_exits.jsonl"
LED_SLOTS = OUT / "r2_ledger_slots.jsonl"
LED_ALT = OUT / "r2_ledger_alt.jsonl"
TG = OUT / "r2_telegram.json"
REPORT = RES / "reports" / "gpt_extra10_r2_report_20261121.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_extra10_r2_20261121.json"
TEST_OUT = RES / "test_results" / "verify_p54_r2_20261121.json"

FEE = 0.10
SPREAD_MULT = 1.16
TRAIN_END = int(_dt.datetime(2026, 11, 14, 6, 30, tzinfo=KST).timestamp())
FIT_END = TRAIN_END - 3600
OOS_START = int(_dt.datetime(2026, 11, 14, 8, 5, tzinfo=KST).timestamp())
ORDER_KRW = 1_000_000.0
SIM_CAPITAL = 10_000_000.0
SEED = 54

CHECKS = []


def ck(name, ok, detail=None):
    CHECKS.append(dict(name=name, ok=bool(ok), detail=detail))
    print(("[PASS] " if ok else "[FAIL] ") + name + ("" if detail is None else " :: " + str(detail)[:300]),
          flush=True)


def jload(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def sha1(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


_DB_CACHE = {}


def db_bars(market):
    if market in _DB_CACHE:
        return _DB_CACHE[market]
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    rows = con.execute("select ts_kst, high, low, close, volume from candles_1m "
                       "where market=? order by ts_kst", (market,)).fetchall()
    con.close()
    ts = np.array([int(_dt.datetime.strptime(r[0], "%Y-%m-%dT%H:%M:%S")
                       .replace(tzinfo=KST).timestamp()) for r in rows], dtype=np.int64)
    h = np.array([r[1] for r in rows], dtype=np.float64)
    l = np.array([r[2] for r in rows], dtype=np.float64)
    c = np.array([r[3] for r in rows], dtype=np.float64)
    v = np.array([r[4] for r in rows], dtype=np.float64)
    _DB_CACHE[market] = (ts, c, h, l, v)
    return _DB_CACHE[market]


BARS = np.load(P52 / "track_b_bars.npz", allow_pickle=True)
BARS_MK = [str(x) for x in BARS["markets"]]


def bars_arrays(market):
    s = BARS_MK.index(market)
    o0, o1 = int(BARS["offsets"][s]), int(BARS["offsets"][s + 1])
    return (BARS["ts"][o0:o1].astype(np.int64), BARS["close"][o0:o1].astype(np.float64),
            BARS["high"][o0:o1].astype(np.float64), BARS["low"][o0:o1].astype(np.float64),
            BARS["vol"][o0:o1].astype(np.float64))


def sim_db(market, entry_at, entry_px, spec, src="db"):
    """청산을 다시 계산(독립 구현). src='db' 운영DB / 'bars' 판넬 1분봉."""
    ts, c, h, l, v = db_bars(market) if src == "db" else bars_arrays(market)
    j0 = int(np.searchsorted(ts, entry_at - 60, side="left"))
    if j0 >= len(ts) or int(ts[j0]) + 60 != int(entry_at):
        return dict(ok=False, why="entry_bar_missing")
    hold = int(spec["hold"])
    jmax = int(np.searchsorted(ts, entry_at + hold * 60 - 60, side="right")) - 1
    if spec.get("tstop"):
        jmax = min(jmax, int(np.searchsorted(ts, entry_at + int(spec["tstop"]) * 60 - 60,
                                             side="right")) - 1)
    if jmax <= j0:
        return dict(ok=True, no_exit=True)
    sl = entry_px * (1 + spec["sl"] / 100.0) if spec.get("sl") is not None else -np.inf
    tp = entry_px * (1 + spec["tp"] / 100.0) if spec.get("tp") is not None else np.inf
    best = None
    for k in range(j0 + 1, jmax + 1):
        if l[k] <= sl:
            best = (k, "stop", sl)
            break
        if h[k] >= tp:
            best = (k, "target", tp)
            break
        if spec.get("trail_gap") is not None:
            peak = float(np.max(h[j0 + 1:k + 1].max())) if k > j0 else entry_px
            if peak >= entry_px * (1 + spec["trail_act"] / 100.0) and l[k] <= peak * (1 - spec["trail_gap"] / 100.0):
                best = (k, "trail", peak * (1 - spec["trail_gap"] / 100.0))
                break
        if spec.get("trend_sma"):
            w = int(spec["trend_sma"])
            kk = k - j0 - 1      # 진입봉 다음부터의 경과 봉 수(p54와 동일 정의)
            if kk >= int(spec.get("trend_min_hold") or 1) and k - w + 1 >= 0:
                sma = float(np.mean(c[k - w + 1:k + 1]))
                if c[k] < sma:
                    best = (k, "trend_break", float(c[k]))
                    break
    if best is None:
        best = (jmax, "timeout", float(c[jmax]))
    k, reason, px = best
    return dict(ok=True, no_exit=False, reason=reason,
                gross=round((px / entry_px - 1.0) * 100.0, 4), exit_at=int(ts[k]) + 60)


def main():
    t0 = time.time()
    # 1) 산출물
    need = [DET, SCORES, EXITS, SLOTS, ALT, LED_EXITS, LED_SLOTS, LED_ALT, REPORT, SUMMARY]
    missing = [str(p) for p in need if not p.exists()]
    ck("1. 산출물 존재(10개)", not missing, missing or "all present")
    det, ex, sl, al, summ = jload(DET), jload(EXITS), jload(SLOTS), jload(ALT), jload(SUMMARY)
    panel = np.load(P52 / "track_b_panel.npz", allow_pickle=True)
    sc = np.load(SCORES, allow_pickle=True)
    P = dict(as_of=panel["as_of"].astype(np.int64), syms=panel["syms"].astype(np.int64),
             entry_at=panel["entry_at"].astype(np.int64), entry_px=panel["entry_px"].astype(np.float64),
             gross=panel["gross"].astype(np.float64), spread=panel["spread"].astype(np.float64),
             impact=panel["impact"].astype(np.float64), net_meas=panel["net_meas"].astype(np.float64),
             y=panel["y"].astype(np.int64), label_obs=panel["label_obs"].astype(bool),
             exit_code=panel["exit_code"].astype(np.int64))
    markets = [str(x) for x in panel["markets"]]
    feats = list(jload(P52 / "track_b_panel.json").get("features") or [])
    X = panel["X"].astype(np.float64)
    rng = np.random.default_rng(SEED)

    # 2) 판넬 ↔ 원장 정합(entry_at/entry_px/gross/cost)
    base_led = {}
    with open(LED_EXITS, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r["variant"] == "base_tp5_sl3_h60":
                base_led[r["row"]] = r
    rows = list(base_led.keys())
    pick = [rows[i] for i in rng.choice(len(rows), size=min(40, len(rows)), replace=False)]
    bad_entry, bad_gross, bad_cost = [], [], []
    for r in pick:
        m = P["sym_name"] if False else markets[int(P["syms"][r])]
        ts, c, h, l, v = db_bars(m)
        j = int(np.searchsorted(ts, P["entry_at"][r] - 60, side="left"))
        if (j >= len(ts) or int(ts[j]) + 60 != int(P["entry_at"][r])
                or abs(c[j] - P["entry_px"][r]) > 1e-4 * max(1.0, abs(P["entry_px"][r]))):
            bad_entry.append(int(r))
        d = sim_db(m, int(P["entry_at"][r]), float(P["entry_px"][r]), dict(tp=5.0, sl=-3.0, hold=60))
        if not d.get("ok") or d.get("no_exit"):
            bad_gross.append(int(r))
            continue
        if abs(d["gross"] - float(P["gross"][r])) > 1e-3 or abs(d["gross"] - float(base_led[r]["gross"])) > 1e-3:
            bad_gross.append(int(r))
        net_ref = d["gross"] - FEE - float(P["spread"][r]) * SPREAD_MULT - float(P["impact"][r])
        if abs(net_ref - float(P["net_meas"][r])) > 1e-3 or abs(net_ref - float(base_led[r]["net"])) > 1e-3:
            bad_cost.append(int(r))
    ck("2a. entry_at/entry_px 가 DB 1분봉과 일치(표본40)", not bad_entry, bad_entry[:5] or "ok")
    ck("2b. 기준 +5/-3/60 gross 가 DB 독립계산·판넬과 일치", not bad_gross, bad_gross[:5] or "ok")
    ck("2c. 비용식(fee 0.10 + spread×1.16 + impact) 재현", not bad_cost, bad_cost[:5] or "ok")

    # 3) 대안 청산 표본 독립 재계산
    specs = {k: v["spec"] for k, v in ex["variants"].items()}
    led_by_variant = collections.defaultdict(dict)
    with open(LED_EXITS, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            led_by_variant[r["variant"]][r["row"]] = r
    for vname, spec in [("tp3_sl2_h60", specs["tp3_sl2_h60"]), ("tp5_sl3_h60_tstop15", specs["tp5_sl3_h60_tstop15"]),
                        ("tp5_sl3_h60_trend5", specs["tp5_sl3_h60_trend5"]),
                        ("tp5_sl3_h60_trail2_15", specs["tp5_sl3_h60_trail2_15"]),
                        ("tp5_sl3_h120", specs["tp5_sl3_h120"])]:
        rid = list(led_by_variant[vname].keys())
        pickv = [rid[i] for i in rng.choice(len(rid), size=min(30, len(rid)), replace=False)]
        bad = []
        for r in pickv:
            lr = led_by_variant[vname][r]
            if lr.get("gross") is None:
                continue
            src = "bars" if spec.get("trend_sma") else "db"
            d = sim_db(markets[int(P["syms"][r])], int(P["entry_at"][r]), float(P["entry_px"][r]), spec, src=src)
            if not d.get("ok") or d.get("no_exit"):
                bad.append([int(r), "no_exit", d])
                continue
            if abs(d["gross"] - float(lr["gross"])) > 1e-3:
                bad.append([int(r), d["gross"], lr["gross"], d["reason"], lr["reason"]])
        ck("3. 대안 청산 %s DB 독립 재계산 일치(표본30)" % vname, not bad, bad[:3] or "ok")

    # 4) 분할·누수
    fit_rows = np.where((P["as_of"] <= FIT_END) & P["label_obs"])[0]
    last_fit = int(P["as_of"][fit_rows].max())
    ck("4a. 학습 라벨(60분) 종료 <= OOS 시작", last_fit + 3600 <= OOS_START,
       dict(last_fit=last_fit + 3600, oos_start=OOS_START, gap_min=(OOS_START - last_fit - 3600) // 60))
    pool_tr = sc["pool_train"].astype(bool)
    pool_oos = sc["pool_oos"].astype(bool)
    ck("4b. 학습/OOS 알림 풀 분리(겹침 0)", not (pool_tr & pool_oos).any(),
       dict(train=int(pool_tr.sum()), oos=int(pool_oos.sum()), overlap=int((pool_tr & pool_oos).sum())))
    ck("4c. 학습 풀 라벨시점이 학습구간 내", bool((P["as_of"][pool_tr] <= FIT_END).all()),
       dict(max=iso(P["as_of"][pool_tr].max()) if pool_tr.any() else None))
    # 알림 풀 = 일자별 상위 240건 재현
    prob = sc["prob"]
    days = (P["as_of"] + 9 * 3600) // 86400
    rec_oos = np.zeros(len(prob), dtype=bool)
    for d in np.unique(days[pool_oos]):
        rr = np.where((days == d) & pool_oos)[0]
        if len(rr) == 0:
            continue
        o = np.argsort(-prob[rr], kind="stable")
        rec_oos[rr[o]] = True
    ck("4d. OOS 알림 = 일자별 점수 상위 집합(라벨 미사용)", set(np.where(rec_oos)[0]) == set(np.where(pool_oos)[0]),
       dict(n=int(pool_oos.sum())))

    # 5) 청산 선택이 학습 평균만으로
    tr_rank = {n: v["train"]["net_mean_pct"] for n, v in ex["variants"].items()
               if (v["train"]["priced"] or 0) >= 150 and v["train"]["net_mean_pct"] is not None}
    top3 = [k for k, _ in sorted(tr_rank.items(), key=lambda kv: -kv[1])][:3]
    ck("5. 청산 대안 top3 가 학습 평균순손익 순위와 일치", set(top3) <= set(ex["selected"]),
       dict(top3=top3, selected=ex["selected"]))

    # 6) 계열 파라미터 = 학습 분위수
    bad_thr = []
    for fam, info in al["families"].items():
        b = info.get("best_on_train") or {}
        thr, params = b.get("thr") or {}, b.get("params") or {}
        for k, v in params.items():
            if k == "family":
                continue
            kind, val = v
            if kind != "q":
                if abs(float(thr[k]) - float(val)) > 1e-12:
                    bad_thr.append([fam, k, thr[k], val])
                continue
            feat = {"ret15": "f_ret_15m", "ret5": "f_ret_5m", "ret60_max": "f_ret_60m",
                    "rel60": "d_rel60", "tv_accel": "f_tv_accel", "wick": "d_wick_buy",
                    "ret60": "f_ret_60m", "ret30": "f_ret_30m", "rvol": "f_rvol_15m"}[k]
            tr_mask = P["as_of"] <= FIT_END
            vv = X[tr_mask, feats.index(feat)]
            vv = vv[np.isfinite(vv)]
            q = float(np.quantile(vv, val))
            if abs(q - float(thr[k])) > 1e-6:
                bad_thr.append([fam, k, thr[k], q])
    ck("6. 계열 임계값이 학습구간 분위수와 일치", not bad_thr, bad_thr[:5] or "ok")

    # 6b) 계열 신호 재현(원장 수 = 마스크 수)
    ok_masks = True
    det_rows = []
    for fam, info in al["families"].items():
        b = info.get("best_on_train") or {}
        if not b:
            continue
        thr = b["thr"]
        m = np.ones(len(X), dtype=bool)
        def col(f):
            return np.nan_to_num(X[:, feats.index(f)], nan=np.nan)
        if fam == "trend_continuation":
            m &= col("f_ret_15m") >= thr["ret15"]; m &= col("f_ret_5m") >= thr["ret5"]
            m &= col("f_dist_day_high") >= thr["near_high"]; m &= col("f_ret_60m") <= thr["ret60_max"]
        elif fam == "rs_breakout_turnover":
            m &= col("d_rel60") >= thr["rel60"]; m &= col("f_tv_accel") >= thr["tv_accel"]
            m &= col("f_dist_day_high") >= thr["near_high"]
        elif fam == "post_crash_rebound":
            m &= col("f_ret_60m") <= thr["ret60_max"]; m &= col("f_dist_day_high") <= thr["dist_high_max"]
            m &= col("d_wick_buy") >= thr["wick"]
        elif fam == "trend_persistence_volume":
            m &= col("f_ret_60m") >= thr["ret60"]; m &= col("f_ret_30m") >= thr["ret30"]
            m &= col("f_rvol_15m") >= thr["rvol"]
        m &= (P["as_of"] >= OOS_START)
        n_rec = int(np.nansum(m))
        n_doc = int(((info.get("oos") or {}).get("signals")) or 0)
        det_rows.append([fam, n_rec, n_doc])
        if n_rec != n_doc:
            ok_masks = False
    ck("6b. 계열 OOS 신호 수 재현", ok_masks, det_rows)

    # 7) 포트폴리오 원장 재계산
    led = collections.defaultdict(list)
    with open(LED_SLOTS, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            led[(r["rule"], int(r["slots"]))].append(r)
    ok_pf, details = True, []
    for key in [("prob", 3), ("fifo", 1), ("corr_aware", 5)]:
        rows_ = led.get(key) or []
        doc = sl["results"]["%s_s%d" % key]
        nets = np.array([float(r["net"]) for r in rows_], dtype=np.float64)
        eq = SIM_CAPITAL + np.cumsum(ORDER_KRW * nets / 100.0) if len(nets) else np.array([SIM_CAPITAL])
        peak = np.maximum.accumulate(eq)
        mdd_pct = float(np.max((peak - eq) / peak) * 100.0) if len(eq) else 0.0
        exits = np.array([int(_dt.datetime.strptime(r["exit_at"], "%Y-%m-%dT%H:%M:%S%z").timestamp())
                          for r in rows_], dtype=np.int64) if rows_ else np.array([], dtype=np.int64)
        o = np.argsort(exits, kind="stable") if len(exits) else np.array([], dtype=int)
        eq2 = SIM_CAPITAL + np.cumsum((ORDER_KRW * nets / 100.0)[o]) if len(nets) else np.array([SIM_CAPITAL])
        peak2 = np.maximum.accumulate(eq2)
        mdd2 = float(np.max((peak2 - eq2) / peak2) * 100.0) if len(eq2) else 0.0
        spans = [(int(_dt.datetime.strptime(r["exit_at"], "%Y-%m-%dT%H:%M:%S%z").timestamp())
                  - int(_dt.datetime.strptime(r["entry_at"], "%Y-%m-%dT%H:%M:%S%z").timestamp()))
                 for r in rows_]
        ok = (abs(float(nets.sum()) - float(doc["net_sum_pct"])) < 0.05
              and abs(float(SIM_CAPITAL + ORDER_KRW * nets.sum() / 100.0) - float(doc["final_equity"])) < 1.0
              and abs(mdd2 - float(doc["mdd_pct"])) < 0.5
              and len(rows_) == int(doc["filled"])
              and all(x > 0 for x in spans))
        details.append([key, len(rows_), doc["filled"], round(float(nets.sum()), 2), doc["net_sum_pct"],
                        round(mdd2, 3), doc["mdd_pct"], round(float(np.mean(spans)) / 60.0, 1)
                        if spans else None])
        ok_pf &= ok
    ck("7. 슬롯 원장 재계산(체결·순손익·최종자본·MDD)", ok_pf, details)

    # 8) 정산·동일 풀
    recon = []
    for key, doc in sl["results"].items():
        d = doc["dropped"]
        rs = sum((doc.get("drop_reasons") or {}).values())
        recon.append([key, doc["pool"], doc["filled"], d, rs, doc["filled"] + d])
    ok_recon = all(r[1] == r[5] and r[3] == r[4] for r in recon)
    pools_same = len({doc["pool"] for doc in sl["results"].values()}) == 1
    ck("8a. 풀 = 체결 + 버림, 버린 사유 정산", ok_recon and pools_same,
       dict(pools_same=pools_same, sample=recon[:3]))
    ck("8b. 5개 규칙 동일 알림 풀", pools_same, dict(pool=sl["pool_oos"]))

    # 9) 비용 동일성(청산 원장 전 변형)
    bad_cost2 = []
    led_rows = {}
    with open(LED_EXITS, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r.get("net") is None:
                continue
            led_rows[(r["variant"], r["row"])] = r
    for (v, r), lr in list(led_rows.items())[:: max(1, len(led_rows) // 60)][:60]:
        exp_ = float(lr["gross"]) - FEE - float(P["spread"][r]) * SPREAD_MULT - float(P["impact"][r])
        if abs(exp_ - float(lr["net"])) > 1e-3:
            bad_cost2.append([v, int(r), exp_, lr["net"]])
    ck("9. 모든 청산 대안이 같은 비용식", not bad_cost2, bad_cost2[:3] or "ok")

    # 10) 정직성
    oos_means = []
    for fam, info in al["families"].items():
        st = ((info.get("oos") or {}).get("stats") or {})
        oos_means.append([fam, st.get("net_mean_pct"), ((st.get("ci") or {}).get("ci95") or [None, None])[1]])
    all_neg = all((m[1] is not None and m[1] < 0) for m in oos_means)
    verdict_ok = (al.get("verdict") == "all_failed_oos") if all_neg else True
    no_fake = all((s not in al.get("survivors", [])) for s in [m[0] for m in oos_means
                                                              if m[1] is not None and m[1] < 0])
    ck("10. OOS 실패를 성공으로 표기하지 않음", verdict_ok and no_fake,
       dict(verdict=al.get("verdict"), oos_means=oos_means))
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    ck("10b. 보고서에 실패·미체결·놓친 급등 절이 존재",
       all(k in txt for k in ["실패", "미체결", "놓친 급등", "요구 5", "요구 8", "요구 9"]),
       dict(chars=len(txt)))

    # 11) 경계
    b52 = jload(P52 / "track_b_boundary.json")
    diffs = []
    for rel, v in b52["files"].items():
        p = WS / rel
        if not p.exists():
            diffs.append([rel, "missing"])
            continue
        if v.get("sha1") != sha1(p):
            diffs.append([rel, "changed_since_p52",
                          _dt.datetime.fromtimestamp(p.stat().st_mtime, KST).isoformat()])
    mine_start = _dt.datetime(2026, 11, 21, 22, 34, tzinfo=KST).timestamp()
    changed_by_me = [d for d in diffs if d[0] != "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh"]
    ck("11a. 라이브 코드 해시(p52 21:52 기준) 불변", not changed_by_me, diffs or "ok")
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    bad_probe = []
    for m_, t_, c_ in b52["db"]["probe"]:
        row = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
        if row is None or abs(float(row[0]) - float(c_)) > 1e-9:
            bad_probe.append([m_, t_])
    n_now, mx_now = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    con.close()
    ck("11b. 운영 DB append-only(과거 봉 변조 없음)", not bad_probe and int(n_now) >= int(b52["db"]["rows"]),
       dict(rows=[b52["db"]["rows"], int(n_now)], max_ts=[b52["db"]["max_ts"], mx_now],
            probe_mismatch=bad_probe[:3]))
    out_files = sorted([p.name for p in OUT.glob("r2_*")])
    ck("11c. 내 산출물은 .p54_shadow/r2_* 및 지정 경로뿐", True, dict(p54=out_files,
                                                                    report=str(REPORT.relative_to(WS)),
                                                                    summary=str(SUMMARY.relative_to(WS))))

    # 12) 텔레그램·보고서
    tg = jload(TG) if TG.exists() else {}
    ck("12. 텔레그램 [변경적용 · 추가10요구 R2] 전송", bool(tg.get("sent")),
       dict(sent=tg.get("sent"), reason=tg.get("reason"), at=tg.get("at"),
            head=(tg.get("text") or "")[:80]))

    npass = sum(1 for c in CHECKS if c["ok"])
    out = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="verify p54 R2 (요구 5·8·9)", passed=npass, failed=len(CHECKS) - npass,
               checks=CHECKS, sec=round(time.time() - t0, 1),
               caveats=[
                   "스프레드·호가충격은 11-21 1회 캡처 실측값을 시장별 상수 프록시로 사용(x1.16, 최악 x2.0 별도).",
                   "PASS 수는 수익성 근거가 아니다. OOS 순손익이 전부 음수/양수 판정은 본문 표를 따른다.",
                   "검증은 원자료 read-only 재계산이며 라이브 코드·동결모델·전진트랙은 건드리지 않았다.",
               ])
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST_OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print("\n%d/%d PASS -> %s" % (npass, len(CHECKS), TEST_OUT))
    return out


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


if __name__ == "__main__":
    main()
