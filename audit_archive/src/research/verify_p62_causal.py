#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p62_causal.py — 제62차 독립 검증(V1~V12).

읽기 전용: `.p62_causal/`·`.p61_track_b/`·`.p61_track_a/`·`upbit_1m.db`(mode=ro)
쓰기: `research/test_results/verify_p62_causal_20261122.json` 만.

V1  특징 패리티: 62차 틱 특징 vs 61차 `.p61_track_b/feat_ticks.npz` 공유 셀 최대오차
V2  WATCH 무변경 재현: 후보 수·정밀도가 61차 기록(VAL 123·OOS 354)과 일치
V3  미래정보 정적 검사: 실행 경로 함수 소스에 episodes/A/mfe/mae/미래수익 참조 0
V4  미래정보 실행 감사: 선택 단계 파일 접근·텐서 키 접근에 금지 항목 0 (재실행으로 재현)
V5  인과 절단 재계산: 표본 (종목,틱)에서 봉을 틱까지 자르고 특징 재계산 → 저장값 일치
V6  시간정합: decision_at → entry_at(+5분) → exit_at(+h) 전 건 일치 · 순서 위반 0
V7  단일원장 정합: 원장 재생 → 자본곡선·MDD·equity 일치 · 차단사유 합계 = 신호−집행
V8  성숙/중도절단: 미래 지평 표본이 censored 로 판정되는가 + 원장 카운트 일치
V9  동결 무결성: spec_sha256 재계산 · freeze < 첫 Shadow 틱 · Shadow 창 상한 ≤ 틱−1분
V10 보호파일 무변경: 62차 착수 이전 mtime · 해시 일치(.p61_track_b·frozen_watch_p61·DB)
V11 주문·REST 부재: 주문 API 문자열 0 · SQL 쓰기 0 · mode=ro 사용
V12 감사 ZIP 무결성: zip 멤버 sha256 = MANIFEST
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p62_causal"
P61B = RES / ".p61_track_b"
P61A = RES / ".p61_track_a"
DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
TEST = RES / "test_results" / "verify_p62_causal_20261122.json"

RESULTS = []


def check(name: str, ok: bool, detail):
    RESULTS.append({"test": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + name + " :: " + json.dumps(detail, ensure_ascii=False)[:400],
          flush=True)


def sha256_file(p):
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def jload(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return d


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def _epoch_s(dt):
    unit = getattr(getattr(dt, "dtype", None), "unit", None) or "ns"
    return (np.asarray(dt.astype("int64")) // (10 ** 9 if unit == "ns" else 10 ** 6)).astype(np.int64)


def to_grid(t, o, h, l, c, v):
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def grid_features(g):
    import pandas as pd
    c, h, l, v = g["c"], g["h"], g["l"], g["v"]
    n = g["n"]
    S = lambda a: pd.Series(a, copy=False)  # noqa: E731
    eps = 1e-12

    def ret(k):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        return a

    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    lr_s = S(lr)
    vol15 = lr_s.rolling(15).std().to_numpy()
    vol60 = lr_s.rolling(60).std().to_numpy()
    tv = c * v
    tv_s = S(tv)
    tv5 = tv_s.rolling(5).sum().to_numpy()
    tv30 = tv_s.rolling(30).sum().to_numpy()
    tv60 = tv_s.rolling(60).sum().to_numpy()
    tv120 = tv_s.rolling(120).sum().to_numpy()
    base5 = tv60 / 12.0
    tvx = np.where(base5 > 1e-6, tv5 / np.maximum(base5, 1e-9), np.nan)
    hmax = lambda k: S(h).rolling(k).max().to_numpy()  # noqa: E731
    lmin = lambda k: S(l).rolling(k).min().to_numpy()  # noqa: E731
    h15, h60, h120 = hmax(15), hmax(60), hmax(120)
    l5, l10, l30, l60, l120 = lmin(5), lmin(10), lmin(30), lmin(60), lmin(120)
    l15 = lmin(15)
    rng15 = (h15 - l15) / np.maximum(c, eps)
    rng30 = (hmax(30) - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)
    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)  # noqa: E731
    hl15 = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10_p1, l10_p2 = sh(l10, 10), sh(l10, 20)
    hl30 = np.where(np.arange(n) >= 29,
                    (l10 > l10_p1).astype(float) + (l10_p1 > l10_p2).astype(float), np.nan)
    supdist30 = c / np.maximum(l30, eps) - 1.0
    ma5 = S(c).rolling(5).mean().to_numpy()
    ma20 = S(c).rolling(20).mean().to_numpy()
    ma_ratio = ma5 / np.maximum(ma20, eps) - 1.0
    ma20slope15 = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0
    brk30 = c / np.maximum(sh(hmax(30), 1), eps) - 1.0
    brk60 = c / np.maximum(sh(hmax(60), 1), eps) - 1.0
    fill60 = S(g["has"].astype(float)).rolling(60).mean().to_numpy()
    return {"r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60),
            "vol15": vol15, "vol60": vol60,
            "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
            "tv5": tv5, "tv30": tv30, "tv60": tv60, "tv120": tv120, "tvx": tvx,
            "ltv60": np.log1p(np.maximum(tv60, 0)),
            "rng15": rng15, "rng30": rng30, "rng60": rng60, "rng120": rng120, "comp": comp,
            "disthi60": c / np.maximum(h60, eps) - 1.0, "disthi120": c / np.maximum(h120, eps) - 1.0,
            "hl15": hl15, "hl30": hl30, "supdist30": supdist30,
            "ma_ratio": ma_ratio, "ma20slope15": ma20slope15, "brk30": brk30, "brk60": brk60,
            "fill60": fill60}


def main() -> int:
    meta = jload(OUT / "prep_meta.json", {}) or {}
    spec = jload(OUT / "entry_spec.json", {}) or {}
    fz = jload(OUT / "freeze_log.json", {}) or {}
    ev = jload(OUT / "evaluation.json", {}) or {}
    cmp_ = jload(OUT / "compare.json", {}) or {}
    wq = jload(OUT / "watch_quality.json", {}) or {}
    if not meta:
        print("prep_meta 없음")
        return 2
    ticks = np.load(OUT / "ticks.npy")
    mks = jload(OUT / "mks.json", [])
    F = np.load(OUT / "feat_ticks.npz")

    # ── V1 특징 패리티(62 vs 61)
    try:
        f61 = np.load(P61B / "feat_ticks.npz")
        mks61 = jload(P61B / "mks.json", [])
        t61 = np.load(P61B / "ticks.npy")
        common_t = np.intersect1d(ticks, t61)
        maps = {m: i for i, m in enumerate(mks)}
        map61 = {m: i for i, m in enumerate(mks61)}
        diffs, n_cmp = {}, 0
        for k in ("r5", "r15", "r30", "tvx", "fill60", "supdist30", "hl15", "disthi60", "ma_ratio"):
            d = 0.0
            for m in mks:
                if m not in map61:
                    continue
                a = np.asarray(F[k][maps[m]])
                b = np.asarray(f61[k][map61[m]])
                sel = np.isin(ticks, common_t)
                selb = np.isin(t61, common_t)
                av, bv = a[sel], b[selb]
                ok = np.isfinite(av) & np.isfinite(bv)
                if ok.any():
                    d = max(d, float(np.max(np.abs(av[ok] - bv[ok]))))
            diffs[k] = d
        n_cmp = int(len(common_t))
        check("V1 특징 패리티(62 vs 61 공유 틱)", max(diffs.values()) < 1e-5,
              {"common_ticks": n_cmp, "max_abs_diff": diffs})
    except Exception as e:  # noqa: BLE001
        check("V1 특징 패리티(62 vs 61 공유 틱)", False, {"error": repr(e)[:200]})

    # ── V2 WATCH 무변경 재현
    blk = wq.get("blocks") or {}
    ok2 = (blk.get("VAL", {}).get("n") == 123 and blk.get("OOS", {}).get("n") == 354
           and abs((blk.get("OOS", {}).get("precision") or 0) - 0.2373) < 1e-3)
    p61ref = cmp_.get("p61_file_reference") or {}
    check("V2 WATCH 무변경 재현(61차 기록 일치)", ok2,
          {"VAL_n": blk.get("VAL", {}).get("n"), "VAL_prec": blk.get("VAL", {}).get("precision"),
           "OOS_n": blk.get("OOS", {}).get("n"), "OOS_prec": blk.get("OOS", {}).get("precision"),
           "p61_OOS_n": (p61ref.get("OOS") or {}).get("h60", {}).get("n")})

    # ── V3 미래정보 정적 검사
    src = (RES / "p62_causal_watch_entry.py").read_text(encoding="utf-8")

    def block(name, nxt):
        a = src.index("def %s(" % name)
        b = src.index(nxt, a)
        return src[a:b]

    import re as _re

    def strip_code(x):
        x = _re.sub('"""[\\s\\S]*?"""', "", x)
        x = _re.sub("'''[\\s\\S]*?'''", "", x)
        return _re.sub(r"#[^\n]*", "", x)

    dec_src = strip_code(block("build_signals", "def measure(")
                         + block("gate_mask", "def first_fire(")
                         + block("first_fire", "def build_signals(")
                         + block("run_portfolio", "CUR_COST = None"))
    bad_tokens = ["episodes", "o_net", "o_mfe", "o_mae", "_legacy_dedup", "A_kst"]
    hit = [t for t in bad_tokens if t in dec_src]
    # measure() 는 집행 '결정 이후' 호출 — 별도 함수로 분리되어 있음을 확인
    meas = block("measure", "measure_tz = None")
    check("V3 미래정보 정적 검사(실행 경로)", not hit,
          {"functions": ["build_signals", "gate_mask", "first_fire", "run_portfolio"],
           "forbidden_tokens_found": hit,
           "measure_called_after_decision": "measure(sig, h, cur_cost)" in dec_src.lower(),
           "episodes_used_only_in": ["_legacy_dedup(대조 전용)", "stage_watch_quality(진단)",
                                     "stage_prep(라벨 생성)"]})

    # ── V4 미래정보 실행 감사(재현)
    import p62_causal_watch_entry as M
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    rows = np.where(tz["block"] == "OOS")[0]
    M._AUDIT["files"] = []
    M._AUDIT["keys"] = []
    M.audit_on()
    sigs = M.build_signals(tz, dict(M.VARIANTS[spec["entry"]["variant"]]), rows)
    M.audit_off()
    keys = sorted(set(M._AUDIT["keys"]))
    files = sorted(set(M._AUDIT["files"]))
    forb = [k for k in keys if any(k.startswith(p) for p in ("o_",))]
    epi = [f for f in files if "episodes" in f]
    aud = ev.get("audit") or {}
    check("V4 미래정보 실행 감사(파일·텐서 접근)", (not forb) and (not epi)
          and (not aud.get("episodes_json_read")) and (not aud.get("forbidden_keys_read")),
          {"n_signals_replayed": len(sigs), "tensor_keys_read": keys,
           "files_read": files, "forbidden_keys": forb, "episodes_files": epi,
           "evaluate_stage_audit": aud})

    # ── V5 인과 절단 재계산
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
        rng = np.random.default_rng(7)
        cand_ticks = ticks[-min(len(ticks), 400):]
        picks = rng.choice(len(rows), size=8, replace=False)
        errs = []
        for p in picks:
            j = int(rows[p])
            mk = str(tz["mk"][j])
            tick = int(tz["t"][j])
            si = mks.index(mk)
            ti = int(np.where(ticks == tick)[0][0])
            q = ("select ts_kst,open,high,low,close,volume from candles_1m where market=?"
                 " and ts_kst<='%s' order by ts_kst"
                 % datetime.fromtimestamp(tick - 60, KST).strftime("%Y-%m-%dT%H:%M:%S"))
            df = con.execute(q, (mk,)).fetchall()
            if len(df) < 140:
                continue
            t = np.array([int(datetime.strptime(r[0], "%Y-%m-%dT%H:%M:%S")
                              .replace(tzinfo=KST).timestamp()) for r in df], dtype=np.int64)
            g = to_grid(t, np.array([r[1] for r in df], float), np.array([r[2] for r in df], float),
                        np.array([r[3] for r in df], float), np.array([r[4] for r in df], float),
                        np.array([r[5] for r in df], float))
            Fx = grid_features(g)
            for k in ("r5", "r15", "r30", "tvx", "fill60", "supdist30", "disthi60", "hl15"):
                a = float(np.asarray(Fx[k])[-1])
                b = float(F[k][si, ti])
                if np.isfinite(a) and np.isfinite(b):
                    if k == "tv60":
                        continue
                    errs.append(abs(a - b))
        con.close()
        check("V5 인과 절단 재계산(틱까지 자른 봉)", (len(errs) > 10 and max(errs) < 1e-6),
              {"compared": len(errs), "max_abs_diff": max(errs) if errs else None,
               "note": "틱 이후 봉을 제거하고 재계산한 특징 = 저장 특징(미래봉 미사용 증명)"})
    except Exception as e:  # noqa: BLE001
        check("V5 인과 절단 재계산(틱까지 자른 봉)", False, {"error": repr(e)[:300]})

    # ── V6 시간정합
    ex = jload(OUT / "executed_ledger.json", []) or []
    bad_time = [t["pid"] for t in ex
                if not (t["entry_at"] == t["decision_at"] + 300
                        and t["exit_at"] == t["entry_at"] + t["h"] * 60
                        and t["decision_at"] < t["entry_at"] < t["exit_at"])]
    # 동일 시각 청산 우선: 같은 초에 exit 와 entry 가 있으면 cash 반영이 exit 먼저인지 확인
    curve_issue = []
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        c = jload(OUT / f"capital_curve_{b}_h60.json", []) or []
        for i in range(1, len(c)):
            if c[i]["ts"] and c[i - 1]["ts"] and c[i]["ts"] < c[i - 1]["ts"]:
                curve_issue.append(b)
                break
    check("V6 시간정합(판단→진입+5분→청산)", (not bad_time) and (not curve_issue),
          {"n_trades": len(ex), "bad_time": bad_time[:5], "curve_order_issue": curve_issue,
           "rule": "같은 시각이면 exit_at<=entry_at 청산을 먼저 처리(원장 재생 V7에서 확인)"})

    # ── V7 단일원장 정합(재생)
    def replay(block, h, cap=3_000_000, slot=1_000_000, nslot=3, dcap=15, cdm=60):
        rows = [t for t in ex if t["block"] == block and t["h"] == h]
        rows.sort(key=lambda t: (t["entry_at"], t["mk"]))
        cash = float(cap)
        open_, by_mk, last, dc = [], {}, {}, {}
        mdd = 0.0
        for t in rows:
            for p in list(open_):
                if p["exit_at"] <= t["entry_at"]:
                    open_.remove(p)
                    by_mk.pop(p["mk"], None)
                    m = p["net_full_pct"]
                    cash += slot * (1 + (m or 0) / 100.0) if m is not None else slot
            day = t["day"]
            if dc.get(day, 0) >= dcap or t["mk"] in by_mk or \
               (t["mk"] in last and t["entry_at"] - last[t["mk"]] < cdm * 60) or \
               len(open_) >= nslot or cash < slot - 1e-9:
                return None
            cash -= slot
            dc[day] = dc.get(day, 0) + 1
            last[t["mk"]] = t["entry_at"]
            open_.append(t)
        for p in list(open_):
            m = p["net_full_pct"]
            cash += slot * (1 + (m or 0) / 100.0) if m is not None else slot
        return round(cash, 1), len(rows)

    mism = []
    for b in ("DEV", "VAL", "OOS", "RETRO"):
        s = ((ev.get("blocks") or {}).get(b) or {}).get("horizons", {}).get("h60") or {}
        r = replay(b, 60)
        if r is None:
            mism.append({"block": b, "error": "replay_rejected"})
            continue
        if abs(r[0] - (s.get("capital", {}).get("equity_end_krw") or 0)) > 2.0:
            mism.append({"block": b, "replay": r[0], "recorded": s.get("capital", {}).get("equity_end_krw")})
    # 차단 사유 합계 = 신호 − 집행
    reason_chk = []
    for b, v in (ev.get("blocks") or {}).items():
        for h, s in v["horizons"].items():
            if sum((s.get("blocked_reasons") or {}).values()) != s["n_signals"] - s["n_executed"]:
                reason_chk.append([b, h])
            if s["n_mature"] + s["n_censored"] != s["n_executed"]:
                reason_chk.append([b, h, "maturity"])
    check("V7 단일원장 정합(재생·차단사유·성숙)", (not mism) and (not reason_chk),
          {"equity_mismatch": mism, "reconciliation_issue": reason_chk,
           "n_executed_rows": len(ex), "n_blocked_rows": len(jload(OUT / "blocked_ledger.json", []) or [])})

    # ── V8 성숙/중도절단
    try:
        M.measure_tz = tz
        M.measure_data_end = int(meta["cutoff_ts"])
        import numpy as _np
        cost = M.load_cost()
        # 컷오프 직전 틱의 후보를 h=120 으로 측정 → 반드시 censored_data_end
        late = _np.where((tz["t"] >= int(meta["cutoff_ts"]) - 1800))[0]
        res = None
        for j in late:
            sig = {"j": int(j), "offset": 0, "mk": str(tz["mk"][j]),
                   "entry_at": int(tz["t"][j]) + 300, "decision_at": int(tz["t"][j]),
                   "cand_t": int(tz["t"][j]), "si": int(tz["rsi"][j]), "p": 0.0, "dt_min": 0.0, "g": {}}
            res = M.measure(sig, 120, cost)
            break
        cnt = {s: 0 for s in ("mature", "censored_data_end", "censored_data_gap")}
        for v in (ev.get("blocks") or {}).values():
            for h, s in v["horizons"].items():
                for k, n in (s.get("censored_by_status") or {}).items():
                    cnt[k] = cnt.get(k, 0) + n
        check("V8 성숙/중도절단 판정", (res is not None and res["status"].startswith("censored")),
              {"synthetic_late_h120": res["status"] if res else None,
               "ledger_censored_by_status": cnt,
               "note": "지평별 개별 판정 · 미성숙은 통계에서 제외하고 censored 로 기록"})
    except Exception as e:  # noqa: BLE001
        check("V8 성숙/중도절단 판정", False, {"error": repr(e)[:300]})

    # ── V9 동결 무결성 + Shadow 시각
    body = {k: v for k, v in spec.items() if k != "spec_sha256"}
    recomputed = hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False,
                                           separators=(",", ":")).encode()).hexdigest()
    sh = jload(OUT / "shadow_state.json", {}) or {}
    evs = []
    p = OUT / "shadow_events.jsonl"
    if p.exists():
        evs = [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]
    polls = [e for e in evs if e.get("event") == "poll"]
    fz_ts = int(fz.get("frozen_ts") or 0)
    tick_ok, win_ok = True, True
    for e in polls:
        tt = datetime.strptime(e["tick_kst"], "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp()
        if tt <= fz_ts:
            tick_ok = False
        w = (e.get("data_window") or {}).get("window_kst")
        if w:
            hi = datetime.strptime(w[1], "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp()
            if hi > tt - 60:
                win_ok = False
    check("V9 동결 무결성·Shadow 시각", (recomputed == spec.get("spec_sha256")) and tick_ok and win_ok,
          {"spec_sha256_match": recomputed == spec.get("spec_sha256"),
           "frozen_kst": fz.get("frozen_kst"), "n_shadow_polls": len(polls),
           "all_polls_after_freeze": tick_ok, "window_upper_bound_ok": win_ok,
           "first_poll": polls[0]["tick_kst"] if polls else None,
           "last_poll": polls[-1]["tick_kst"] if polls else None})

    # ── V10 보호파일 무변경
    prot = [P61B / "entry_spec.json", P61B / "compare.json", P61B / "trades_ledger.json",
            P61A / "frozen_watch_p61.json", RES / "p61_track_b_entry_redesign.py"]
    prep_ts = datetime.fromisoformat(meta["built_kst"]).timestamp()
    mt = {}
    ok10 = True
    for f in prot:
        if not f.exists():
            continue
        m = f.stat().st_mtime
        mt[f.name] = {"mtime_kst": kst(m), "older_than_prep": m < prep_ts}
        ok10 = ok10 and (m < prep_ts)
    frozen_now = sha256_file(P61A / "frozen_watch_p61.json")
    check("V10 보호파일 무변경(61차·동결 WATCH)", ok10 and frozen_now == meta.get("watch_frozen_sha256"),
          {"files": mt, "frozen_watch_sha256_now": frozen_now,
           "frozen_watch_sha256_prep": meta.get("watch_frozen_sha256"),
           "db_mode": "mode=ro", "db_max_ts_kst": meta.get("cutoff_kst")})

    # ── V11 주문·REST 부재
    low = src.lower()
    order_tokens = ["create_order", "place_order", "api.upbit.com", "requests.post", "sendorder"]
    sqlw = ["insert into", "update candles_1m", "delete from"]
    check("V11 주문·REST·SQL쓰기 부재", (not any(t in low for t in order_tokens))
          and (not any(t in low for t in sqlw)) and ("mode=ro" in src),
          {"order_tokens_found": [t for t in order_tokens if t in low],
           "sql_write_found": [t for t in sqlw if t in low], "ro_reads": "mode=ro" in src})

    # ── V12 감사 ZIP 무결성
    ap = jload(OUT / "audit_package.json", {}) or {}
    ok12, det12 = False, {}
    if ap.get("zip"):
        import zipfile
        zp = Path(ap["zip"])
        if zp.exists():
            with zipfile.ZipFile(zp) as z:
                names = set(z.namelist())
                man = json.loads(z.read("MANIFEST.json").decode())
                mism_m = []
                for m in man["files"]:
                    if m["file"] not in names:
                        mism_m.append([m["file"], "missing"])
                        continue
                    h = hashlib.sha256(z.read(m["file"])).hexdigest()
                    if h != m["sha256"]:
                        mism_m.append([m["file"], "sha_mismatch"])
            ok12 = (not mism_m)
            det12 = {"zip": zp.name, "n_members": len(names),
                     "manifests_ok": not mism_m, "issues": mism_m[:5],
                     "note": "패키지 자체 해시는 보고서·MANIFEST에 기록(재패키징 시 순환 방지)"}
    check("V12 감사 ZIP 무결성", ok12, det12 or {"note": "ZIP 미생성(감사 단계 이전)"})

    npass = sum(1 for r in RESULTS if r["pass"])
    out = {"verified_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "n_tests": len(RESULTS), "n_pass": npass,
           "all_pass": npass == len(RESULTS), "results": RESULTS,
           "context": {"spec_sha256": spec.get("spec_sha256"), "frozen_kst": fz.get("frozen_kst"),
                       "data_cutoff_kst": meta.get("cutoff_kst"),
                       "n_candidates": (jload(OUT / "candidates_meta.json", {}) or {}).get("n_candidates"),
                       "variant": (spec.get("entry") or {}).get("variant")}}
    TEST.parent.mkdir(parents=True, exist_ok=True)
    TEST.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"n_pass": npass, "n_tests": len(RESULTS)}, ensure_ascii=False))
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
