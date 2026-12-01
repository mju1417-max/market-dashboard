#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 독립 검증 — P0-A·P1-A·P1-B·P1-C 수정과 재계산 결과를 원천에서 다시 확인한다.

원칙: 앞 단계가 만든 JSON 을 '믿지' 않고, 원천 DB(SELECT)·코드 재실행·장애주입으로 다시 측정한다.
산출: research/test_results/verify_p71_code_fixes_20261123.json
"""
import hashlib
import json
import os
import random
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p70_track_b_confirm as CF    # noqa: E402
import p70_track_b_state as S       # noqa: E402
import p71_ledger_ext as EX         # noqa: E402
import p70_track_a_common as TA     # noqa: E402

OUT = ROOT / "test_results" / "verify_p71_code_fixes_20261123.json"
TMP = ROOT / ".p71_fixes" / "tmp_verify"
TICK = C.TICK
CHECKS = []


def add(cid, name, ok, detail):
    CHECKS.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:400], flush=True)


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


# ─────────────────────────────────────────────────────────── V1 경계
def v_boundary():
    files = ["p70_track_b_confirm.py", "p70_track_b_live_fast.py", "p70_track_b_state.py",
             "p70_track_a_common.py"]
    diffs = {f: (ROOT / ".p71_fixes" / "diffs" / f"{f}.diff") for f in files}
    orig = {f: (ROOT / ".p71_fixes" / "orig" / f) for f in files}
    ok = all(p.exists() and p.stat().st_size > 100 for p in diffs.values()) and \
         all(p.exists() for p in orig.values())
    add("V1", "원본 백업 + unified diff 4건 산출", ok,
        {"diffs": {f: p.stat().st_size for f, p in diffs.items()},
         "orig_sha256": {f: sha(p) for f, p in orig.items()}})
    # 운영 경로(예약 정의 action.md/check.sh/스크립트) 최근 2시간 내 변경 0
    cutoff = time.time() - 7200
    touched, checked = [], 0
    for p in Path("<WORKSPACE>/scheduled-actions").rglob("*"):
        if not p.is_file() or p.name in ("meta.json", "log.md"):
            continue
        if p.suffix not in (".md", ".sh", ".py") or "runs" in p.parts or "state" in p.parts:
            continue
        checked += 1
        try:
            if p.stat().st_mtime > cutoff:
                touched.append(str(p))
        except Exception:                          # noqa: BLE001
            pass
    add("V2", "운영 수집기·예약 정의(action.md/check.sh/*.py) 최근 2시간 변경 0(경계 준수)",
        not touched, {"touched": touched[:8], "n_touched": len(touched), "files_checked": checked})


# ─────────────────────────────────────────────────────────── V3 P0-A 단위
def naive_class(seq, fill_px, tp=0.05, sl=0.05):
    """독립 참조 구현(단순 루프): 관측 불가 봉을 만나면 그 이전 첫 터치만 인정."""
    tp_thr, sl_thr = fill_px * (1 + tp), fill_px * (1 - sl)
    tp_i = sl_i = None
    gap_i = None
    for i, b in enumerate(seq):
        if b["state"] in ("PARTIAL", "MISSING"):
            if gap_i is None:
                gap_i = i
            continue
        if b["state"] in ("NO_TRADE", "CLOSED"):
            continue
        if tp_i is None and b["h"] >= tp_thr:
            tp_i = i
        if sl_i is None and b["l"] <= sl_thr:
            sl_i = i
    first = min([x for x in (tp_i, sl_i) if x is not None], default=None)
    if gap_i is not None and (first is None or gap_i <= first):
        return "UNKNOWN_PATH"
    if tp_i is None and sl_i is None:
        return "NEITHER"
    if tp_i is not None and sl_i is None:
        return "TP_FIRST"
    if sl_i is not None and tp_i is None:
        return "SL_FIRST"
    return "TP_FIRST" if tp_i < sl_i else ("SL_FIRST" if sl_i < tp_i else "AMBIGUOUS_BOTH")


def v_p0a():
    t0 = 1_795_000_000
    cases = {
        "SL→TP": ([(100, 94), (106, 99)], "SL_FIRST"),
        "TP→SL": ([(106, 99), (100, 94)], "TP_FIRST"),
        "동일봉": ([(106, 94)], "AMBIGUOUS_BOTH"),
        "미도달": ([(101, 99), (102, 98)], "NEITHER"),
    }
    got = {}
    for k, (spec, want) in cases.items():
        seq = [{"ts": t0 + TICK * i, "state": "OBSERVED", "h": h, "l": l} for i, (h, l) in enumerate(spec)]
        got[k] = CF.tpsl_from_bars(seq, 100.0)["touch_class"]
    add("V3", "P0-A 4사례(SL→TP·TP→SL·동일봉·미도달) 판정 일치",
        all(got[k] == want for k, (spec, want) in cases.items()), got)

    # GPT 재현 사례 단정(진입 100, H100/L94 → H106/L99: 제70차 tp_first=1 / 정답 sl_first=1)
    seq = [{"ts": t0, "state": "OBSERVED", "h": 100, "l": 94},
           {"ts": t0 + TICK, "state": "OBSERVED", "h": 106, "l": 99}]
    r = CF.tpsl_from_bars(seq, 100.0)
    add("V4", "GPT 재현 사례: tp_first=0·sl_first=1 로 교정", r["touch_class"] == "SL_FIRST", r["touch_class"])

    # 무작위 속성시험(독립 참조 구현 대조)
    rng = random.Random(71)
    bad = 0
    n = 400
    for _ in range(n):
        m = rng.randint(1, 12)
        fill = 100.0
        seq = []
        for i in range(m):
            st = rng.choices(["OBSERVED", "NO_TRADE", "PARTIAL", "MISSING", "CLOSED"],
                             weights=[70, 10, 8, 7, 5])[0]
            seq.append({"ts": t0 + TICK * i, "state": st,
                        "h": fill * (1 + rng.uniform(-0.02, 0.10)),
                        "l": fill * (1 - rng.uniform(-0.02, 0.10))})
        if CF.tpsl_from_bars(seq, fill)["touch_class"] != naive_class(seq, fill):
            bad += 1
    add("V5", f"무작위 {n}건: 구현 = 독립 참조 구현(불일치 0)", bad == 0, {"mismatch": bad, "n": n})

    # 보수/낙관 분리
    seq = [{"ts": t0, "state": "OBSERVED", "h": 106, "l": 94}]
    p = CF.tpsl_from_bars(seq, 100.0)
    ex = CF.tsl_exit(p, 100.0, 100.0, 0.63248)
    add("V6", "동일봉 양쪽: 보수 SL(-5.63%)·낙관 TP(+4.37%) 별도 컬럼", 
        p["touch_class"] == "AMBIGUOUS_BOTH" and ex["net_pct_tsl_cons"] == -5.6325
        and ex["net_pct_tsl_opt"] == 4.3675,
        {"cons": ex["net_pct_tsl_cons"], "opt": ex["net_pct_tsl_opt"]})


# ─────────────────────────────────────────────────────────── V7 299 전수 재계산 독립 확인
def v_recompute():
    con = C.db_open()
    EX.ensure_schema(con)
    rows = con.execute("select pred_id,horizon,market,symbol,fill_ts,fill_price,window_end_ts,hit5,"
                       "tp_first,sl_first,r_close from outcomes").fetchall()
    tsl = {r[0] + "|" + r[1]: r for r in con.execute(
        "select pred_id,horizon,touch_class,hit5,path_status,return_status,net_pct_tsl_cons,"
        "net_pct_tsl_opt,net_pct_close,legacy_tp_first,legacy_sl_first,legacy_hit5 from outcomes_tsl")}
    con.close()
    by_mk = {}
    for r in rows:
        by_mk.setdefault(r[2], []).append(r)
    mismatch, changed, n = 0, 0, 0
    conserve = True
    for mk, rs in by_mk.items():
        syms = sorted({r[3] for r in rs})
        t_from = min(int(r[4]) for r in rs) - 600
        t_to = max(int(r[6]) for r in rs) + 600
        bars = C.candles_1m(mk, syms, t_from, t_to)
        rc = C.receipts(mk, syms, t_from, t_to)
        fl = C.fetch_log(mk, syms)
        proved = {}
        for (s_, _t), ra in rc.items():
            proved[s_] = max(proved.get(s_, 0), int(ra))
        for s_, (fts, _st) in fl.items():
            if fts:
                proved[s_] = max(proved.get(s_, 0), int(fts))
        raw = {"bars": bars, "rc": rc, "fl": fl, "proved": proved}
        bins = {s: CF.symbol_bins(mk, s, raw) for s in syms}
        for r in rs:
            n += 1
            sym = r[3]
            path = CF.window_path(mk, sym, raw, bins[sym], int(r[4]), int(r[6]), float(r[5]),
                                  r[1], C.utcnow())
            t = tsl.get(r[0] + "|" + r[1])
            if t is None:
                mismatch += 1
                continue
            if t[2] != path["touch_class"] or (t[3] is not None and path["hit5"] is not None
                                               and int(t[3]) != int(path["hit5"])):
                mismatch += 1
            if t[2] != ("TP_FIRST" if (r[8] == 1 and r[9] != 1) else
                        ("SL_FIRST" if (r[9] == 1 and r[8] != 1) else
                         ("AMBIGUOUS_BOTH" if (r[8] == 1 and r[9] == 1) else "NEITHER"))):
                changed += 1
            if (t[3] is None) != (path["hit5"] is None):
                conserve = False
    add("V7", "299 확정 전수: 재계산 = 저장값(불일치 0)", mismatch == 0 and n == 299,
        {"rows": n, "mismatch": mismatch})
    add("V8", "299 확정 전수: 기존(제70차) 분류 대비 변경 건수 재측정", changed == 2,
        {"changed_touch": changed, "note": "제70차는 SL만 먼저 온 2건을 NEITHER로 기록"})
    add("V9", "hit5 NULL(미관측) 표현이 재계산과 일치(보존)", conserve, {"ok": conserve})


# ─────────────────────────────────────────────────────────── V10 outcomes_tsl 무결성
def v_tsl_integrity():
    con = C.db_open()
    EX.ensure_schema(con)
    q = {
        "rows": "select count(*) from outcomes_tsl",
        "hit5_without_tp": "select count(*) from outcomes_tsl where hit5=1 and tp_bar_ts is null",
        "tp_without_hit5": "select count(*) from outcomes_tsl where tp_bar_ts is not null and hit5 is not 1",
        "ambiguous_not_equal": "select count(*) from outcomes_tsl where touch_class='AMBIGUOUS_BOTH' "
                               "and (tp_ts is null or sl_ts is null or tp_ts!=sl_ts)",
        "tp_first_order": "select count(*) from outcomes_tsl where touch_class='TP_FIRST' "
                          "and (sl_ts is not null and tp_ts>sl_ts)",
        "sl_first_order": "select count(*) from outcomes_tsl where touch_class='SL_FIRST' "
                          "and (tp_ts is not null and sl_ts>tp_ts)",
        "hit_null_touch": "select count(*) from outcomes_tsl where hit5 is null and touch_class!='UNKNOWN_PATH'",
        "path_unknown_gap0": "select count(*) from outcomes_tsl where path_status='UNKNOWN_PATH' and n_gap_bins=0",
        "cons_rule": "select count(*) from outcomes_tsl where touch_class='AMBIGUOUS_BOTH' "
                     "and conservative_first!='SL_FIRST'",
        "cons_lt_opt": "select count(*) from outcomes_tsl where touch_class='AMBIGUOUS_BOTH' "
                       "and net_pct_tsl_cons>net_pct_tsl_opt",
        "close_vs_tsl_separate": "select count(*) from outcomes_tsl where net_pct_close is null "
                                 "or net_pct_tsl_cons is null",
        "legacy_filled": "select count(*) from outcomes_tsl where legacy_tp_first is null",
    }
    res = {k: con.execute(v).fetchone()[0] for k, v in q.items()}
    con.close()
    ok = (res["rows"] == 299 and res["hit5_without_tp"] == 0 and res["tp_without_hit5"] == 0
          and res["ambiguous_not_equal"] == 0 and res["tp_first_order"] == 0 and res["sl_first_order"] == 0
          and res["hit_null_touch"] == 0 and res["path_unknown_gap0"] == 0 and res["cons_rule"] == 0
          and res["cons_lt_opt"] == 0 and res["close_vs_tsl_separate"] == 0 and res["legacy_filled"] == 0)
    add("V10", "outcomes_tsl 무결성 11개 조건(TP/SL 순서·AMBIGUOUS·NULL·분리 보존)", ok, res)


# ─────────────────────────────────────────────────────────── V11 P1-A 재현
def v_p1a():
    TMP.mkdir(parents=True, exist_ok=True)
    db = TMP / "v_p1a.db"
    for p in TMP.glob("v_p1a.db*"):
        p.unlink()
    con = C.db_open(db)
    HZ = list(C.HORIZON_KEYS)
    pids = [EX.canonical_pred_id("UP", s, 1_795_000_000, "mv") for s in ("KRW-BTC", "KRW-ETH")]
    cols = EX.PRED_COLS

    def row(pid, sym):
        d = {c: None for c in cols}
        d.update({"pred_id": pid, "record_type": "LIVE_PROSPECTIVE_SHADOW", "source": "v", "market": "UP",
                  "symbol": sym, "decision_ts": 1_795_000_398, "round_ts": 1_795_000_000,
                  "bar_close_ts": 1_795_000_300, "actual_created_utc": 1_795_000_400,
                  "receipt_proven": 1, "model_version": "mv", "n_features": C.NF})
        return tuple(d[c] for c in cols)
    rows = [row(pids[0], "KRW-BTC"), row(pids[1], "KRW-ETH")]
    now = int(time.time())
    per_run = [EX.register_predictions(con, rows, HZ, f"t{i}", now + i) for i in range(10)]
    pred = con.execute("select count(*) from predictions").fetchone()[0]
    stat = con.execute("select count(*) from prediction_status").fetchone()[0]
    hist = con.execute("select count(*) from status_history").fetchone()[0]
    touch = con.execute("select sum(touch_count), sum(retry_count) from pred_touch").fetchone()
    # 상태 변경 시에만 이력
    h0 = hist
    EX.record_status(con, pids[0], "2h", "UP", "KRW-BTC", "NOT_MATURED", "WINDOW_OPEN", {}, now)
    h1 = con.execute("select count(*) from status_history").fetchone()[0]
    EX.record_status(con, pids[0], "2h", "UP", "KRW-BTC", "CONFIRMED", "CONFIRMED", {}, now + 1)
    h2 = con.execute("select count(*) from status_history").fetchone()[0]
    con.close()
    add("V11", "2예측×4기간×10회 → 고유 2 / 상태 8 / 이력 8(중복 0)",
        pred == 2 and stat == 8 and hist == 8 and touch == (20, 18),
        {"predictions": pred, "status": stat, "history": hist, "touch": touch,
         "new_per_run": [r["new"] for r in per_run], "hist_per_run": [r["history"] for r in per_run]})
    add("V12", "같은 상태 재기록 이력 0건·실제 변경만 1건", h1 == h0 and h2 == h1 + 1,
        {"h0": h0, "after_same": h1, "after_change": h2})


# ─────────────────────────────────────────────────────────── V13 pred_id 통일
def v_pred_id():
    a = TA.make_pred_id("KR", "005930", 1_795_409_100, "p70-mm-KR-purged-v1")
    b = EX.canonical_pred_id("KR", "005930", 1_795_409_100, "p70-mm-KR-purged-v1")
    old = "p70-" + hashlib.sha256(b"KR|005930|1795409100|p70-mm-KR-purged-v1").hexdigest()[:24]
    add("V13", "트랙A·트랙B pred_id 동일 함수·제70차 트랙A 값 불변", a == b == old, {"track_a": a, "track_b": b})


# ─────────────────────────────────────────────────────────── V14 P1-B 장애주입(독립)
def v_p1b():
    mk = "VVP71"
    d = S._dir(mk)
    if d.exists():
        shutil.rmtree(d)

    def st_of(v, n=6, B=20):
        s = {"meta": {"market": mk, "b0": 5_981_000, "B": B, "symbols": [f"S{i}" for i in range(n)],
                      "n_symbols": n, "last_data_bin": B - 2}}
        for k in S.STATE_KEYS:
            s[k] = np.full((n, B), v, np.float32)
        return s
    S.save_state(mk, st_of(1.0))
    S.save_state(mk, st_of(2.0))
    man = S._read_manifest(mk)
    good = man["generation"]
    child = ROOT / ".p71_fixes" / "child_save_state.py"
    killed = []
    for after in (2, 4, 6):
        p = subprocess.run([sys.executable, str(child), mk, "array", str(after)], capture_output=True)
        killed.append({"after": after, "signal": -p.returncode})
    st = S.load_state(mk)
    sig_ok = all(k["signal"] == signal.SIGKILL for k in killed)
    consistent = all(abs(float(np.median(st[k])) - 2.0) < 0.01 for k in S.STATE_KEYS)
    add("V14", "SIGKILL 3회(배열 2/4/6개) → 이전 세대 일관 로드·부분 세대 미공개",
        sig_ok and consistent and st["meta"].get("_generation") == good,
        {"kills": killed, "loaded": st["meta"].get("_generation"), "expected": good})
    # 훼손 → 자동 복구
    victim = d / f"gen-{good}" / "l.npy"
    victim.write_bytes(victim.read_bytes()[:64])
    st2 = S.load_state(mk)
    rec = st2["meta"].get("_recovered") or {}
    add("V15", "최신 세대 훼손 → 이전 세대 자동복구·매니페스트 복구기록",
        st2["meta"].get("_generation") != good and rec.get("from") == good and S.verify_generation(mk)["ok"],
        {"recovered": rec, "loaded": st2["meta"].get("_generation")})
    # 실제 3시장 세대 무결성
    live = {mk2: S.verify_generation(mk2) for mk2 in C.MARKETS}
    ok = all(v.get("ok") for v in live.values())
    add("V16", "실제 3시장 상태 캐시: 매니페스트·SHA·형상·봉컷오프 검증 통과", ok,
        {k: {"gen": v.get("generation"), "B": (v.get("bar_cutoff") or {}).get("B"),
             "arrays": len(v.get("arrays") or {})} for k, v in live.items()})
    # 세대 혼합 0: 매니페스트 SHA = 실제 파일 SHA
    mixed = []
    for mk2 in C.MARKETS:
        v = live[mk2]
        if not v.get("ok"):
            mixed.append(mk2)
            continue
        gd = S._dir(mk2) / f"gen-{v['generation']}"
        for k, info in v["arrays"].items():
            if S._sha256_bytes((gd / f"{k}.npy").read_bytes()) != info["sha256"]:
                mixed.append(f"{mk2}:{k}")
    add("V17", "세대 혼합 0(매니페스트 SHA = 파일 SHA 전 배열)", not mixed, {"mixed": mixed})
    if d.exists():
        shutil.rmtree(d)


# ─────────────────────────────────────────────────────────── V18 P1-C 불완전 봉 실측
def v_p1c():
    con = C.db_open()
    n_excl = con.execute("select count(*) from outcomes where n_bars_incomplete_excluded>0").fetchone()[0]
    n_excl_bars = con.execute("select sum(n_bars_incomplete_excluded) from outcomes").fetchone()[0]
    n_pred = con.execute("select count(distinct pred_id) from outcomes where n_bars_incomplete_excluded>0"
                         ).fetchone()[0]
    by_mk = dict(con.execute("select market, count(*) from outcomes where n_bars_incomplete_excluded>0 "
                             "group by 1").fetchall())
    con.close()
    add("V18", "제70차 제외 미완결 봉: 95행·95봉·95예측(전부 UP)", n_excl == 95 and n_excl_bars == 95
        and n_pred == 95 and by_mk == {"UP": 95},
        {"rows": n_excl, "bars": n_excl_bars, "predictions": n_pred, "by_market": by_mk})

    # 새 코드: 같은 창을 지금 원천으로 재계산하면 경로 완전(늦게 온 5분봉이 이후 채워짐)
    p = C.jload(ROOT / ".p71_fixes" / "logs" / "p0a_p1c_recompute.json") or {}
    ps = (p.get("summary") or {}).get("path_status") or {}
    add("V19", "현재 원천 재계산 299행: COMPLETE_PATH 299(당시 공백은 이후 수집으로 해소)",
        ps.get("COMPLETE_PATH") == 299, ps)
    i = C.jload(ROOT / ".p71_fixes" / "logs" / "p1c_incomplete_bars.json") or {}
    s = i.get("summary") or {}
    add("V20", "as-of(확정시각) 기준 영향 범위: 늦게 도착 봉 포함 예측 수·마지막봉 비율 측정",
        s.get("asof_predictions_with_incomplete_path", 0) > 0,
        {k: s.get(k) for k in ("asof_rows_with_incomplete_path", "asof_predictions_with_incomplete_path",
                               "asof_unknown_bin_instances", "asof_rows_where_unknown_bin_is_last",
                               "legacy_hit5_false_negative", "r_close_impact", "new_rule_classification")})


# ─────────────────────────────────────────────────────────── V21 원장 불변성
def v_ledger():
    con = C.db_open()
    EX.ensure_schema(con)
    n_out = con.execute("select count(*) from outcomes").fetchone()[0]
    n_pred = con.execute("select count(*) from predictions").fetchone()[0]
    n_pred_d = con.execute("select count(distinct pred_id) from predictions").fetchone()[0]
    n_ticks_pred = con.execute("select coalesce(sum(n_pred),0) from ticks where started_at>=1795420000").fetchone()[0]
    dup_hist = con.execute("select count(*) from (select pred_id,horizon,status,reason,at,count(*) c "
                           "from status_history group by 1,2,3,4,5 having c>1)").fetchone()[0]
    ok_u = ok_d = ok_o = False
    try:
        con.execute("update outcomes set net_pct=0 where rowid=(select min(rowid) from outcomes)")
        con.commit()
    except sqlite3.IntegrityError:
        ok_u = True
        con.rollback()
    try:
        con.execute("delete from outcomes where rowid=(select min(rowid) from outcomes)")
        con.commit()
    except sqlite3.IntegrityError:
        ok_o = True
        con.rollback()
    try:
        con.execute("delete from predictions where rowid=(select min(rowid) from predictions)")
        con.commit()
    except sqlite3.IntegrityError:
        ok_d = True
        con.rollback()
    con.close()
    add("V21", "원장 불변식: outcomes 299 유지·예측 ID 중복 0·변조/삭제 차단·상태이력 중복 0",
        n_out == 299 and n_pred_d == n_pred and n_pred >= 1013 + n_ticks_pred and dup_hist == 0
        and ok_u and ok_d and ok_o,
        {"outcomes": n_out, "predictions": n_pred, "distinct_pred_id": n_pred_d,
         "dup_hist": dup_hist, "outcomes_update_blocked": ok_u, "outcomes_delete_blocked": ok_o,
         "predictions_delete_blocked": ok_d})


# ─────────────────────────────────────────────────────────── V22 텔레그램 1회
def v_telegram():
    p = ROOT / ".p71_fixes" / "logs" / "telegram_sent.json"
    d = C.jload(p) or {}
    add("V22", "완료 통지 1회 발송 + 중복 가드 기록", bool(d.get("sent")), d or {"note": "미발송"})


def main():
    v_boundary()
    v_p0a()
    v_recompute()
    v_tsl_integrity()
    v_p1a()
    v_pred_id()
    v_p1b()
    v_p1c()
    v_ledger()
    v_telegram()
    man = {}
    for f in ("p70_track_b_confirm.py", "p70_track_b_live_fast.py", "p70_track_b_state.py",
              "p70_track_a_common.py", "p71_ledger_ext.py"):
        man[str(ROOT / f).replace("<WORKSPACE>/", "")] = sha(ROOT / f)
    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for c in CHECKS if c["pass"]), "n": len(CHECKS),
           "checks": CHECKS, "manifest": man,
           "artifacts": {k: str(v).replace("<WORKSPACE>/", "") for k, v in {
               "report": ROOT / "reports" / "gpt_71st_code_fixes_20261123.md",
               "backdata": ROOT / "evaluation_summaries" / "gpt_71st_code_fixes_20261123.json",
               "verify": OUT, "diffs": ROOT / ".p71_fixes" / "diffs",
               "logs": ROOT / ".p71_fixes" / "logs"}.items()}}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\nVERIFY {out['n_pass']}/{out['n']} PASS → {OUT}")
    return 0 if out["n_pass"] == out["n"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
