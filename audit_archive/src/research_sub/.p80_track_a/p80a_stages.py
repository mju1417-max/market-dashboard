#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙A — 2단계 효과 분리(회계만 교체 vs 청산·미확정·동일봉 교정) 측정.

단계 정의
  1단계(STAGE1): 구버전과 **동일한 입력·청산 규칙**, 회계만 교체(진입시점 고정).
                 만기 미도래(_unresolved)도 구버전처럼 마지막 관측가로 정산.
  2단계(STAGE2): 1단계 + ① 세션종료 강제청산(CENSORED/SESSION_END) 라벨 분리
                 ② 만기 미도래(NOT_MATURED) 포지션을 **청산 전 슬롯·자금 점유**(미확정)
                 ③ 동일봉 TP/SL 보수(AMBIGUOUS_ORDER) 처리·플래그.
비교군
  · DELETE : 만기 미도래 행을 후보에서 삭제(단순 행 삭제) — 슬롯·자금 즉시 해제
  · LEGACY : 구버전 회계(청산 시점 잔고) — 거래 ID·개별 손익률 회귀 대조

경계: 원천 DB 는 mode=ro 로만 읽고, 산출물은 research/.p80_track_a/ 아래에만 쓴다.
"""
from __future__ import annotations

import json
import os
import sys
import time

import numpy as np
import polars as pl

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C      # noqa: E402
import p78_strategy as ST   # noqa: E402

BASE = "<WORKSPACE>/research/.p80_track_a"
OUT = f"{BASE}/out"
os.makedirs(OUT, exist_ok=True)
R = C.PRIMARY_RULE
SLOTS, COOLDOWN = 3, 3600
COST = {"UP": 0.20, "KR": 0.41, "US": 0.20}
P79C = "<WORKSPACE>/research/.p79_track_c/out"


# ─────────────────────────────────────────────────────────── 거래 딕셔너리
def t_from_row(r, rule, cost, path_row=None):
    net = r.get(f"{rule}_net", r.get(rule))
    ex = r.get(f"{rule}_exit_ts", r.get(f"{rule}_exit"))
    reason = r.get(f"{rule}_reason")
    # 창 상태(NOT_MATURED=자료 말단)는 청산 reason 이 'TIME' 으로 뭉뚱그려지므로 status 로 판독한다.
    # primary rule 의 창은 H=120 이므로 h120_status 가 동일 판정을 준다(같은 _win_bounds).
    status = r.get("exit_status") or r.get("h120_status")
    alt = r.get(f"{rule}_net_alt")
    px = r.get("entry", r.get("entry_px"))
    t = dict(symbol=r["symbol"], entry_ts=int(r["entry_ts"]),
             exit_ts=(int(ex) if ex is not None and np.isfinite(ex) else None),
             entry_px=(float(px) if px is not None and np.isfinite(px) else None),
             hold=r.get(f"{rule}_hold", r.get("hold")),
             score=float(r.get("lr60", 0.5) if r.get("lr60") is not None else 0.5),
             pattern=r.get("pattern"), family=r.get("family"),
             is_train=bool(r.get("is_train", False)),
             _reason=reason, _status=status, _ambig=bool(r.get(f"{rule}_ambig")),
             _unresolved=(status == "NOT_MATURED"),
             _early_forced=(reason == "SESSION_END"),
             _net_alt=(None if alt is None or not np.isfinite(alt) else float(alt) - cost))
    t[rule] = None if net is None or not np.isfinite(net) else float(net) - cost
    t["_mtm_net"] = t[rule]
    if path_row is not None:
        t["path_row"] = int(path_row)
    return t


# ─────────────────────────────────────────────────────────── MTM 경로(체결분만)
def db_paths(market, fills, max_min=121):
    """체결된 거래의 (symbol, entry_ts)별 1분 종가 경로를 DB(ro)에서 만든다."""
    cfg = C.MARKETS[market]
    by_sym = {}
    for f in fills:
        by_sym.setdefault(f["symbol"], []).append(f)
    conn = C.ro(cfg["db"])
    paths = np.full((len(fills), max_min), np.nan, dtype=np.float32)
    idx = {(f["symbol"], int(f["entry_ts"])): k for k, f in enumerate(fills)}
    for sym, fs in by_sym.items():
        try:
            d = C.load_symbol_sqlite(conn, cfg["key"], sym, cfg["ts_kind"], C.CUTOFF_TS)
        except Exception:
            continue
        if d is None:
            continue
        ts, _o, _h, _l, c, _v = d
        for f in fs:
            k = idx[(sym, int(f["entry_ts"]))]
            offs = int(f["entry_ts"]) + 60 * np.arange(max_min)
            j = np.clip(np.searchsorted(ts, offs, side="right") - 1, 0, ts.size - 1)
            px = c[j].astype(np.float32)
            stale = (offs - (ts[j] + 60)) > 300
            end = int(f["exit_ts"]) if f["exit_ts"] else int(ts[-1] + 60)
            px = np.where(stale | (offs > end + 60), np.nan, px)
            paths[k] = px
    conn.close()
    return paths


def run_variants(trades, rule, off, paths=None, want_fills=True):
    """LEGACY / STAGE1 / DELETE / STAGE2 네 가지 회계·청산 정책을 같은 입력에 적용."""
    out = {}
    out["LEGACY"] = ST.portfolio_legacy([dict(t) for t in trades], rule, off=off,
                                        collect_fills=want_fills)
    out["STAGE1"] = ST.portfolio(trades, rule, off=off, paths=paths,
                                 unresolved_policy="settle", collect_fills=want_fills)
    out["DELETE"] = ST.portfolio(trades, rule, off=off, paths=paths,
                                 unresolved_policy="delete", collect_fills=want_fills)
    out["STAGE2"] = ST.portfolio(trades, rule, off=off, paths=paths,
                                 unresolved_policy="hold_open", collect_fills=want_fills)
    return out


def id_check(a, b):
    """두 결과의 체결 거래 ID·개별 손익률 일치 검사."""
    fa = {(x[0], x[1]): x[2] for x in a.get("fill_ids", [])}
    fb = {(x[0], x[1]): x[2] for x in b.get("fill_ids", [])}
    common = set(fa) & set(fb)
    only_a, only_b = set(fa) - set(fb), set(fb) - set(fa)
    diffs = [abs(fa[k] - fb[k]) for k in common if abs(fa[k] - fb[k]) > 1e-9]
    return dict(n_a=len(fa), n_b=len(fb), n_common=len(common),
                n_only_a=len(only_a), n_only_b=len(only_b), n_net_diff=len(diffs),
                max_net_abs_diff=(max(diffs) if diffs else 0.0),
                id_match_pct=round(100.0 * len(common) / max(len(fa), 1), 4),
                ids_only_a_sample=sorted(only_a)[:5], ids_only_b_sample=sorted(only_b)[:5])


def strip(res):
    """JSON 저장용: 원장·긴 곡선 제거."""
    keep = {k: v for k, v in res.items() if k not in ("fill_ids", "realized_curve")}
    return keep


# ─────────────────────────────────────────────────────────── UP 90일 4폴드
FOLDS = [
    dict(name="F1", train=("2026-08-24", "2026-09-19"), val=("2026-09-20", "2026-10-04"),
         oos=("2026-10-05", "2026-10-14")),
    dict(name="F2", train=("2026-08-24", "2026-10-04"), val=("2026-10-05", "2026-10-19"),
         oos=("2026-10-20", "2026-10-29")),
    dict(name="F3", train=("2026-08-24", "2026-10-19"), val=("2026-10-20", "2026-11-03"),
         oos=("2026-11-04", "2026-11-13")),
    dict(name="F4", train=("2026-08-24", "2026-11-03"), val=("2026-11-04", "2026-11-13"),
         oos=("2026-11-14", "2026-11-21")),
]


def day_of(ts):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d")


def up90():
    """p79c 스캔(원 P78 wf와 동일 조건·동일 행수)을 입력으로 4폴드 재계산."""
    df = pl.read_parquet(f"{P79C}/scan_UP90.parquet").with_row_index("path_row")
    paths = np.load(f"{P79C}/paths_UP90.npy")
    rows = df.to_dicts()
    for r in rows:
        r["day"] = day_of(r["ts"])
    out = dict(market="UP", source="research/.p79_track_c/out/scan_UP90.parquet",
               n_rows=len(rows), rule=R, cost_pct=COST["UP"], folds=[])
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    for fd in FOLDS:
        tr = [r for r in rows if fd["train"][0] <= r["day"] <= fd["train"][1]]
        va = [r for r in rows if fd["val"][0] <= r["day"] <= fd["val"][1]]
        oo = [r for r in rows if fd["oos"][0] <= r["day"] <= fd["oos"][1]]
        Xtr = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in tr], float)
                               for c in C.FEATURE_COLS])
        ytr = np.array([1 if (r["h60"] is not None and r["h60"] >= 2.0) else 0 for r in tr])
        med = np.nanmedian(Xtr, axis=0); med = np.where(np.isfinite(med), med, 0.0)
        sc = StandardScaler().fit(np.where(np.isfinite(Xtr), Xtr, med))
        mdl = LogisticRegression(max_iter=3000, C=0.5).fit(
            sc.transform(np.where(np.isfinite(Xtr), Xtr, med)), ytr)

        def sc_(sub):
            X = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in sub], float)
                                 for c in C.FEATURE_COLS])
            return mdl.predict_proba(sc.transform(np.where(np.isfinite(X), X, med)))[:, 1]
        pv = sc_(va)
        thr_hi, thr_md = float(np.quantile(pv, 0.90)), float(np.quantile(pv, 0.75))
        for r, v in zip(oo, sc_(oo)):
            r["lr60"] = float(v)
        trades = [t_from_row(r, R, COST["UP"], path_row=r["path_row"]) for r in oo]
        variants = run_variants(trades, R, 9 * 3600, paths=paths)
        rec = dict(name=fd["name"], windows=fd, n_train=len(tr), n_val=len(va), n_oos=len(oo),
                   thr_q90=round(thr_hi, 5), thr_q75=round(thr_md, 5),
                   id_check_stage1_vs_legacy=id_check(variants["LEGACY"], variants["STAGE1"]),
                   variants={k: strip(v) for k, v in variants.items()},
                   n_unresolved_candidates=int(sum(1 for t in trades if t["_unresolved"])),
                   n_early_forced_candidates=int(sum(1 for t in trades if t["_early_forced"])),
                   n_ambig_candidates=int(sum(1 for t in trades if t["_ambig"])))
        # 상위 10%/25% 필터에서도 동일한 단계 분리(주 보고는 전체 패턴)
        for nm, sub in (("lr_top10", [t for t, p in zip(trades, sc_(oo)) if p >= thr_hi]),
                        ("lr_top25", [t for t, p in zip(trades, sc_(oo)) if p >= thr_md])):
            vv = run_variants([dict(t) for t in sub], R, 9 * 3600, paths=paths, want_fills=False)
            rec[nm] = {k: strip(v) for k, v in vv.items()}
        out["folds"].append(rec)
        a, b = variants["STAGE1"], variants["STAGE2"]
        print(f"  {fd['name']} oos={len(oo)} IDmatch={rec['id_check_stage1_vs_legacy']['id_match_pct']}%"
              f" | S1 n={a['n_filled']} end={a['equity_end_realized']} rMDD={a['realized_mdd_pct']}"
              f" | S2 n={b['n_filled']} settled={b['n_settled']} open={b['n_open_unresolved']}"
              f" end={b['equity_end_realized']} endMTM={b['equity_end_mtm']}"
              f" mMDD={b['mtm_mdd_pct']}", flush=True)
    return out


# ─────────────────────────────────────────────────────────── 단일 분할(UP/KR/US)
SINGLE = [("UP", "UP_full"), ("KR", "KR_full"), ("US", "US_regular_v2")]


def single():
    out = dict(markets={})
    for market, tag in SINGLE:
        cost = COST[market]
        off = C.MARKETS[market]["offset"]
        sc, med, m60, m120, cols, linfo, meta, _p = ST.fit_lr(tag)
        df = C.read_signals(tag)
        need = (["symbol", "entry_ts", "is_train", "pattern", "family", "entry", "h120_status"]
                + [f"{R}_net", f"{R}_exit_ts", f"{R}_hold", f"{R}_reason"]
                + [c for c in ("TP2_SL1.5_120_ambig", "TP2_SL1.5_120_net_alt") if c in df.columns])
        rows = df.select([c for c in need if c in df.columns]).to_dicts()
        del df
        pat = [r for r in rows if r["family"] == "pattern"]
        p = ST.score(pat, sc, med, m60, cols)
        for r, v in zip(pat, p):
            r["lr60"] = float(v)
        rec = dict(tag=tag, cost_pct=cost, n_signals=len(rows), n_pattern=len(pat),
                   pools={})
        for pool_name, sub in (("all_signals", rows), ("p1_p5_selected", pat),
                               ("p1_p5_oos", [r for r in pat if not r["is_train"]])):
            trades = [t_from_row(r, R, cost) for r in sub]
            v1 = ST.portfolio(trades, R, off=off, unresolved_policy="settle", collect_fills=True)
            fid = v1.get("fill_ids", [])
            fills = [dict(symbol=x[0], entry_ts=x[1], exit_ts=x[3]) for x in fid]
            paths = db_paths(market, fills) if fills else None
            if paths is not None:
                k = {(x[0], x[1]): i for i, x in enumerate(fid)}
                for t in trades:
                    kk = (t["symbol"], t["entry_ts"])
                    if kk in k:
                        t["path_row"] = k[kk]
            variants = run_variants(trades, R, off, paths=paths)
            rec["pools"][pool_name] = dict(
                n_candidates=len(sub),
                n_unresolved=int(sum(1 for t in trades if t["_unresolved"])),
                n_early_forced=int(sum(1 for t in trades if t["_early_forced"])),
                n_ambig=int(sum(1 for t in trades if t["_ambig"])),
                id_check_stage1_vs_legacy=id_check(variants["LEGACY"], variants["STAGE1"]),
                variants={k: strip(v) for k, v in variants.items()})
            a, b = variants["STAGE1"], variants["STAGE2"]
            print(f"  {market}/{pool_name} n={len(sub)} IDm="
                  f"{rec['pools'][pool_name]['id_check_stage1_vs_legacy']['id_match_pct']}% "
                  f"S1 n={a['n_filled']} end={a['equity_end_realized']} | S2 n={b['n_filled']} "
                  f"open={b['n_open_unresolved']} end={b['equity_end_realized']} "
                  f"endMTM={b['equity_end_mtm']} mMDD={b['mtm_mdd_pct']}", flush=True)
        out["markets"][market] = rec
    return out


def main():
    t0 = time.time()
    res = dict(generated_kst=time.strftime("%Y-%m-%d %H:%M:%S"), rule=R,
               slots=SLOTS, cooldown_sec=COOLDOWN, cost_pct=COST,
               defs=dict(STAGE1="회계만 교체(구 청산규칙)", STAGE2="1단계+세션종료 라벨·미확정 슬롯/자금 점유·동일봉 보수",
                          DELETE="만기 미도래 행 삭제", LEGACY="구버전 회계(대조)"),
               up90=up90(), single=single())
    json.dump(res, open(f"{OUT}/p80a_stages.json", "w"), ensure_ascii=False, indent=1)
    print(f"[done] {time.time()-t0:.0f}s -> {OUT}/p80a_stages.json")


if __name__ == "__main__":
    main()
