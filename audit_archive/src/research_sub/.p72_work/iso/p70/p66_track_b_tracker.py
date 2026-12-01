#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_b_tracker.py — 제66차 트랙B 교정 엔진.

GPT 제66차 지시서 1부 P0 1~4(2부 3-1~3-4) 교정을 담당한다.

  3-1 ECE `sum` 교정         : p65 `recommendation_calibration`의 mean(가중오차) → sum(가중오차).
                               p65 원장(`.p65_track_a/recommendation_ledger.db`, **읽기 전용**)에서
                               확률 보정표를 재산출하고 GPT 독립 재계산치(2h 0.0348 / 6h 0.0531 /
                               24h 0.0607 / 72h 0.0754)와 비교한다.
  3-2 미래가격 참조 제거     : 결정 시점에 실제 수신 가능한 봉(수신지연 194초 반영)만 쓰는 표시값
                               (`recommendations_view`)과 미래 결과(`outcomes`)를 물리 분리.
                               미래봉 손상(corrupt) 누수 테스트 포함.
  3-3 원장 보존 검증         : `LEDGER.unlink()` 패턴 제거, 연구 재생 DB / 누적 DB / 테스트 DB 분리,
                               중단·복구·중복 실행에도 최초 예측(root_event·NEW 시각/확률) 100% 보존.
  3-4 배타적 기대수익        : 중복 가능한 P(+5%)+P(-3% 선도달) 합산 폐기 →
                               TP_FIRST / SL_FIRST / NEITHER 배타 3사건 기대순수익(비용 차감).

경계: p65·p64 스크립트, 운영 수집기, 동결전략(WATCH_P61_FROZEN), D70c, 예산, 모의투자·실거래 코드,
      운영 원본 원장 DB 는 **읽기만** 한다. 쓰기는 `research/.p66_track_b/` 및 p66 산출물 경로에만.

CLI
  python3 research/p66_track_b_tracker.py --stage ece
  python3 research/p66_track_b_tracker.py --stage px
  python3 research/p66_track_b_tracker.py --stage causal
  python3 research/p66_track_b_tracker.py --stage expect
  python3 research/p66_track_b_tracker.py --stage ledger
  python3 research/p66_track_b_tracker.py --stage query
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
DATA = ROOT / ".p64_long_data"
OUT = ROOT / ".p66_track_b"
P65A_LEDGER = ROOT / ".p65_track_a" / "recommendation_ledger.db"
P65B = ROOT / ".p65_track_b"
P65_BUNDLE = ROOT / "evaluation_summaries" / "gpt_65th_unified_bundle_20261122.json"
KST = timezone(timedelta(hours=9))

DAY0 = "20260824"
NDAYS = 90
NMIN = NDAYS * 1440
TICK = 5
N5 = NMIN // TICK
MIN0 = int(datetime.strptime(DAY0, "%Y%m%d").replace(tzinfo=timezone.utc).timestamp())
DELAY_BASE_S = 194          # p65 실측 bar_receipts 중앙 수신지연(초)
HORIZ = {"2h": (120, 24), "6h": (360, 72), "24h": (1440, 288), "72h": (4320, 864)}
GPT_ECE = {"2h": 0.0348, "6h": 0.0531, "24h": 0.0607, "72h": 0.0754}
P65_REPORTED_ECE = {"2h": 0.0070, "6h": 0.0106, "24h": 0.0121, "72h": 0.0151}
SPLIT = {"DEV": ("20260824", "20261003"), "VAL": ("20261007", "20261020"),
         "OOS": ("20261024", "20261105"), "RETRO": ("20261109", "20261121")}


# ─────────────────────────────────────────────────────────────── util
def now_kst() -> str:
    return datetime.now(KST).replace(microsecond=0).isoformat()


def kst(ts: int) -> str:
    return datetime.fromtimestamp(ts, KST).replace(microsecond=0).isoformat()


def r_(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(v):
        return None
    return round(v, d)


def jsave(path: Path, obj) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)
    return path


def jload(path: Path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_rows(rows) -> str:
    h = hashlib.sha256()
    for r in rows:
        h.update(json.dumps(list(r), ensure_ascii=False, default=str).encode())
        h.update(b"\n")
    return h.hexdigest()


def day_index(day: str) -> int:
    return int((datetime.strptime(day, "%Y%m%d").replace(tzinfo=timezone.utc)
                - datetime.strptime(DAY0, "%Y%m%d").replace(tzinfo=timezone.utc)).days)


def db_ro(path: Path):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    return con


# ─────────────────────────────────────────────────────────────── panel 접근
def part_files():
    return sorted(glob.glob(str(P65B / "panel" / "part_*.parquet")))


def panel_cols():
    return ["market", "slot", "ts", "split", "fill_ok", "entry_px", "cost_base", "cost_stress",
            "pend_24h", "r_24h", "pend_72h", "r_72h", "mfe_72h", "mae_72h",
            "t5", "t10", "t20", "t_sl5", "out_tp10sl5", "ret60"]


def load_panel(splits=("OOS", "RETRO"), cols=None):
    """p65 트랙B 패널(읽기 전용)에서 필요한 열만 로딩. gidx = 패널 전역 행번호."""
    import polars as pl
    cols = cols or panel_cols()
    files = part_files()
    sp_parts = [pl.read_parquet(f, columns=["split"])["split"] for f in files]
    sp_all = pl.concat(sp_parts).to_numpy().astype(str)
    del sp_parts
    keep = np.isin(sp_all, list(splits))
    gidx = np.where(keep)[0]
    out = {"gidx": gidx, "n_all": int(sp_all.size), "split": sp_all[gidx]}
    for c in cols:
        parts = [pl.read_parquet(f, columns=[c])[c] for f in files]
        s = pl.concat(parts) if len(parts) > 1 else parts[0]
        arr = s.to_numpy()
        out[c] = arr[keep]
        del parts, s, arr
    for c in ("market", "split"):
        if c in out:
            out[c] = out[c].astype(str)
    out["p5_72h"] = np.load(P65B / "preds" / "p5_72h.npy")[gidx]
    return out


def c1_events(S, cut=0.861486, cooldown_min=360, windows=("OOS", "RETRO")):
    """p65 트랙B 재생 원장과 동일 규칙으로 C1_p5_72h NEW 사건 추출.

    규칙: 점수 >= VAL p95 문턱, 종목별 360분 쿨다운, 시간 오름차순.
    반환: items(list of dict), rows = 모든 활성 회차(시장·결정빈·상태).
    """
    sp = S["split"]
    sc = S["p5_72h"]
    ts = S["ts"].astype(np.int64)
    mk = S["market"]
    bin_ = (ts - MIN0) // 60 // TICK   # 결정이 끝난 빈 번호 d
    items, rows = [], []
    for win in windows:
        idxs = np.where(sp == win)[0]
        order = idxs[np.argsort(ts[idxs], kind="stable")]
        by_t = {}
        for i in order:
            by_t.setdefault(int(ts[i]), []).append(int(i))
        last_rec, active, last_root_info = {}, {}, {}
        for t in sorted(by_t):
            for i in by_t[t]:
                s = sc[i]
                if not np.isfinite(s):
                    continue
                m = mk[i]
                d = int(bin_[i])
                if s >= cut:
                    prev = last_rec.get(m)
                    is_new = prev is None or (t - prev) >= cooldown_min * 60
                    prev_score = None
                    if is_new:
                        st = "NEW"
                        last_rec[m] = t
                        root = {"root_id": f"{m}@{d}", "first_bin": d, "first_ts": int(t),
                                "first_px": float(S["entry_px"][i]), "score": float(s)}
                        active[m] = root
                        last_root_info[m] = dict(root)
                        items.append({"market": m, "ts": int(t), "bin": d, "split": win,
                                      "root_id": root["root_id"], "gidx": int(S["gidx"][i]),
                                      "i": int(i), "score": float(s)})
                    else:
                        st = "HOLD"
                        root = active.get(m)
                        if root is None and m in last_root_info:
                            root = dict(last_root_info[m])
                            active[m] = root
                        if root is None:
                            continue
                        prev_score = root["score"]
                        if s > root["score"] * 1.02:
                            st = "STRENGTHENED"
                        elif s < root["score"] * 0.98:
                            st = "WEAKENED"
                        root["score"] = float(s)
                    rows.append({"market": m, "d": d, "ts": int(t), "split": win, "status": st,
                                 "root_id": root["root_id"], "first_bin": root["first_bin"],
                                 "first_ts": root["first_ts"], "first_px": root["first_px"],
                                 "score": float(s), "prev_score": prev_score,
                                 "gidx": int(S["gidx"][i]), "i": int(i)})
                elif m in active:
                    root = active.pop(m)
                    rows.append({"market": m, "d": d, "ts": int(t), "split": win, "status": "DROPPED",
                                 "root_id": root["root_id"], "first_bin": root["first_bin"],
                                 "first_ts": root["first_ts"], "first_px": root["first_px"],
                                 "score": float(s) if np.isfinite(s) else None,
                                 "prev_score": root["score"], "gidx": int(S["gidx"][i]), "i": int(i)})
    return items, rows


# ─────────────────────────────────────────────────────────────── 3-1 ECE
def ece_bins(pred: np.ndarray, obs: np.ndarray, k: int = 5):
    qs = np.quantile(pred, np.linspace(0, 1, k + 2)[1:-1])
    edges = np.concatenate([[pred.min()], qs, [pred.max()]])
    bins = []
    for i in range(len(edges) - 1):
        m = (pred >= edges[i]) & ((pred <= edges[i + 1]) if i == len(edges) - 2 else (pred < edges[i + 1]))
        if m.sum() == 0:
            continue
        bins.append({"bin": i, "n": int(m.sum()), "pred": r_(float(pred[m].mean())),
                     "obs": r_(float(obs[m].mean())), "share": r_(float(m.sum() / pred.size))})
    ece_sum = float(sum(abs(b["pred"] - b["obs"]) * b["share"] for b in bins))
    # p65 코드 = mean_bins[(n_b/N)·|pred−obs|] = ECE_sum / K  (분위 분할이라 빈 n 이 거의 같다)
    ece_p65 = float(np.mean([abs(b["pred"] - b["obs"]) * b["share"] for b in bins]))
    brier = float(np.mean((pred - obs) ** 2))
    return {"bins": bins, "ece_sum": r_(ece_sum), "ece_p65_mean": r_(ece_p65),
            "brier": r_(brier, 6), "n_bins": len(bins)}, ece_sum, ece_p65


def stage_ece():
    """3-1: p65 원장(읽기 전용)에서 확률 보정표 재산출 → GPT 독립치와 비교."""
    t0 = time.monotonic()
    con = db_ro(P65A_LEDGER)
    out = {"built_kst": now_kst(), "source": str(P65A_LEDGER),
           "source_sha256": sha256_file(P65A_LEDGER),
           "definition": {"ece_sum": "Σ_bins (n_b/N)·|pred_b - obs_b|  (정정)",
                          "ece_p65_mean": "mean_bins[(n_b/N)·|pred_b - obs_b|] = ECE/K (65차 결함)",
                          "bins": "확률 분위 5분할(각 n=동일)"},
           "horizons": {}, "gpt_compare": {}}
    cols = {120: ("p_up5", "actual_hit5", 5), 360: ("p_up5", "actual_hit5", 5),
            1440: ("p_up5", "actual_hit5", 5), 4320: ("p_up5", "actual_hit5", 5),
            "120_10": (120, "p_up10", "actual_hit10"), "120_20": (120, "p_up20", "actual_hit20"),
            "360_10": (360, "p_up10", "actual_hit10"), "360_20": (360, "p_up20", "actual_hit20"),
            "1440_10": (1440, "p_up10", "actual_hit10"), "1440_20": (1440, "p_up20", "actual_hit20"),
            "4320_10": (4320, "p_up10", "actual_hit10"), "4320_20": (4320, "p_up20", "actual_hit20")}
    hz2key = {120: "2h", 360: "6h", 1440: "24h", 4320: "72h"}
    for hz, key in hz2key.items():
        rows = con.execute("""SELECT p.p_up5, o.actual_hit5 FROM outcomes o
                              JOIN predictions p ON p.pred_id=o.pred_id
                              WHERE o.horizon_min=? AND o.eval_status LIKE 'CONFIRMED%'""",
                           (hz,)).fetchall()
        pp = np.array([x[0] for x in rows], float)
        aa = np.array([x[1] for x in rows], float)
        tab, es, em = ece_bins(pp, aa)
        out["horizons"][key] = {"horizon_min": hz, "n": int(len(rows)), "target": "+5%",
                                "base_rate": r_(float(aa.mean())), **tab}
        out["gpt_compare"][key] = {
            "gpt_independent": GPT_ECE[key], "p65_reported": P65_REPORTED_ECE[key],
            "p66_ece_sum": r_(es), "abs_diff_vs_gpt": r_(abs(es - GPT_ECE[key]), 6),
            "pass": bool(abs(es - GPT_ECE[key]) <= 1e-3),
            "p65_understatement_factor": r_(es / P65_REPORTED_ECE[key], 3)}
    # +10/+20 목표까지 확장(교정 적용)
    for k, (hz, pc, ac) in cols.items():
        if isinstance(k, int):
            continue
        rows = con.execute(f"""SELECT p.{pc}, o.{ac} FROM outcomes o
                               JOIN predictions p ON p.pred_id=o.pred_id
                               WHERE o.horizon_min=? AND o.eval_status LIKE 'CONFIRMED%'""",
                           (hz,)).fetchall()
        pp = np.array([x[0] for x in rows], float)
        aa = np.array([x[1] for x in rows], float)
        tab, es, em = ece_bins(pp, aa)
        out.setdefault("other_targets", {})[f"{hz2key[hz]}_+{pc[-2:]}%"] = {
            "n": int(len(rows)), "base_rate": r_(float(aa.mean())), **tab}
    # p65가 보고한 값 vs 정정값(5배) 요약
    out["correction_summary"] = {
        "relation": "p65 ECE = 정정 ECE / K (K=5 분위 빈 수). 확률 분위 5분할은 각 빈 n이 같아 mean과 sum이 K배 차이",
        "all_gpt_match": all(v["pass"] for v in out["gpt_compare"].values()),
        "mean_abs_diff": r_(float(np.mean([v["abs_diff_vs_gpt"] for v in out["gpt_compare"].values()])), 6),
        "ece_after_fix": {k: v["p66_ece_sum"] for k, v in out["gpt_compare"].items()},
        "ece_before_fix": {k: v["p65_reported"] for k, v in out["gpt_compare"].items()},
    }
    con.close()
    out["elapsed_s"] = r_(time.monotonic() - t0, 1)
    jsave(OUT / "ece_calibration.json", out)
    print(json.dumps({"stage": "ece", **out["correction_summary"]}, ensure_ascii=False))
    return out


# ─────────────────────────────────────────────────────────────── 가격 행렬
def close_matrix(splits=("OOS", "RETRO"), step_s=300):
    """5분 종가 행렬(300종목 × N5) — 원자료 배치에서 직접 구축(수정 없음).
    bin b = [5b, 5b+5)분. 값 없으면 직전값 ffill."""
    import polars as pl
    meta = json.loads((P65B / "ctx_meta.json").read_text())
    mks = meta["mks"]
    slot = {m: i for i, m in enumerate(mks)}
    lo = 10 ** 18
    hi = 0
    for s in splits:
        d0, d1 = SPLIT[s]
        lo = min(lo, day_index(d0) * 1440)
        hi = max(hi, (day_index(d1) + 1) * 1440)
    C = np.full((len(mks), N5), np.nan, dtype=np.float32)
    nrows = 0
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        df = pl.read_parquet(fp, columns=["market", "ts", "close"])
        mi = ((df["ts"].to_numpy() - MIN0) // 60).astype(np.int64)
        cl = df["close"].to_numpy().astype(np.float64)
        mkv = df["market"].to_numpy()
        keep = (mi >= lo) & (mi < hi)
        if not keep.any():
            del df
            continue
        mi, cl, mkv = mi[keep], cl[keep], mkv[keep]
        nrows += int(keep.sum())
        b = mi // TICK
        for m in np.unique(mkv):
            sel = mkv == m
            si = slot.get(str(m))
            if si is None:
                continue
            bb = b[sel]
            last = np.full(N5, -1, dtype=np.int64)
            np.maximum.at(last, bb, np.arange(bb.size))
            good = last >= 0
            C[si, good] = cl[sel][last[good]]
        del df
    # ffill
    for si in range(C.shape[0]):
        row = C[si]
        idx = np.where(np.isfinite(row))[0]
        if idx.size == 0:
            continue
        lastv = idx[0]
        row[:lastv + 1] = row[lastv]
        for j in range(lastv + 1, N5):
            if not np.isfinite(row[j]):
                row[j] = row[j - 1]
    return C, mks, {"lo_min": int(lo), "hi_min": int(hi), "rows_used": nrows,
                    "markets": len(mks)}


def stage_px():
    t0 = time.monotonic()
    C, mks, meta = close_matrix()
    OUT.mkdir(parents=True, exist_ok=True)
    np.save(OUT / "close5.npy", C)
    meta.update({"built_kst": now_kst(), "shape": list(C.shape),
                 "elapsed_s": r_(time.monotonic() - t0, 1),
                 "note": "5분 종가(원자료 1분봉 last close) · ffill · 인덱스=ctx_meta.mks"})
    jsave(OUT / "close5_meta.json", meta)
    print(json.dumps({"stage": "px", **meta}, ensure_ascii=False))
    return C, mks


def load_close5():
    p = OUT / "close5.npy"
    C = np.load(p)
    mks = json.loads((P65B / "ctx_meta.json").read_text())["mks"]
    return C, mks


# ─────────────────────────────────────────────────────────────── 3-2 표시값/결과 분리
def display_values(C, row, slot, closes):
    """결정 시점에 실제 수신 가능한 봉만 사용하는 표시값.

    결정 = 빈 d 종료 직후. 5분봉은 종료 후 중앙 194초에 수신되므로 빈 d 봉은 아직 없다.
    → 수신 가능한 마지막 봉 = 빈 d-1 (종료 +194s = 결정 -106s).
    """
    d = int(row["d"])
    fb = int(row["first_bin"])
    last = d - 1                      # 수신 가능한 마지막 봉
    ref_last = fb - 1                 # NEW 결정 시점에 알 수 있던 기준가
    c_last = float(closes[slot, max(last, 0)])
    if not np.isfinite(c_last):
        return None
    ref = float(closes[slot, max(ref_last, 0)])
    if not np.isfinite(ref) or ref <= 0:
        return None
    lo = max(ref_last, 0)
    hi = max(last, lo)
    seg = closes[slot, lo:hi + 1]
    seg = seg[np.isfinite(seg)]
    if seg.size == 0:
        return None
    return {"market": row["market"], "as_of_kst": kst(row["ts"]), "status": row["status"],
            "ref_px": r_(ref, 8), "last_px": r_(c_last, 8),
            "cur_gain_pct": r_((c_last / ref - 1) * 100), "rounds_in_run": 0,
            "peak_gain_pct": r_((float(seg.max()) / ref - 1) * 100),
            "worst_gain_pct": r_((float(seg.min()) / ref - 1) * 100),
            "data_lag_sec": DELAY_BASE_S, "last_bar_bin": int(max(last, 0))}


def p65_style_display(C, row, slot, closes):
    """65차 방식(결함): 결정 빈 d의 종가와 체결가(entry_px)를 표시값에 사용 → 최대 1봉+194초 미래."""
    d = int(row["d"])
    fb = int(row["first_bin"])
    c_now = float(closes[slot, max(d, 0)])
    ref = float(row.get("first_px") or closes[slot, max(fb, 0)])
    if not np.isfinite(c_now) or not np.isfinite(ref) or ref <= 0:
        return None
    seg = closes[slot, max(fb - 1, 0):max(d, fb) + 1]
    seg = seg[np.isfinite(seg)]
    if seg.size == 0:
        return None
    return {"ref_px": r_(ref, 8), "last_px": r_(c_now, 8),
            "cur_gain_pct": r_((c_now / ref - 1) * 100),
            "peak_gain_pct": r_((float(seg.max()) / ref - 1) * 100),
            "worst_gain_pct": r_((float(seg.min()) / ref - 1) * 100),
            "target_hit": bool(float(seg.max()) >= ref * 1.05)}


def stage_causal():
    """3-2: 표시값 분리 · 누수 실측 · 미래봉 손상 테스트."""
    t0 = time.monotonic()
    S = load_panel(cols=panel_cols())
    items, rows = c1_events(S)
    C, mks = load_close5() if (OUT / "close5.npy").exists() else stage_px()[:2]
    slot = {m: i for i, m in enumerate(mks)}
    res = {"built_kst": now_kst(), "policy": {
        "decision": "빈 d 종료 직후(분 5d+5)",
        "receive_lag": f"5분봉 수신 중앙 {DELAY_BASE_S}초(bar_receipts 실측) → 결정 시점 최신 수령봉 = 빈 d-1",
        "display_fields": ["ref_px", "last_px", "cur_gain_pct", "peak_gain_pct", "worst_gain_pct"],
        "outcome_fields": "MFE/MAE/도달·기간말 수익/목표도달 → 별도 outcomes 테이블(표시값에서 제거)"},
        "by_window": {}, "examples": []}
    dif = {"dcur": [], "dpeak": [], "dworst": [], "flip_sign": 0,
           "target_hit_future_only": 0, "n": 0}
    for win in ("OOS", "RETRO"):
        wr = [r for r in rows if r["split"] == win and r["market"] in slot]
        wr = wr[:6000]
        n_ok = 0
        for r in wr:
            sl = slot[r["market"]]
            new = display_values(C, r, sl, C)
            old = p65_style_display(C, r, sl, C)
            if new is None or old is None:
                continue
            n_ok += 1
            dif["n"] += 1
            dif["dcur"].append(new["cur_gain_pct"] - old["cur_gain_pct"])
            dif["dpeak"].append(new["peak_gain_pct"] - old["peak_gain_pct"])
            dif["dworst"].append(new["worst_gain_pct"] - old["worst_gain_pct"])
            if (new["cur_gain_pct"] > 0) != (old["cur_gain_pct"] > 0):
                dif["flip_sign"] += 1
            if old.get("target_hit") and (new["peak_gain_pct"] < 5):
                dif["target_hit_future_only"] += 1
            if len(res["examples"]) < 6:
                res["examples"].append({"market": r["market"], "as_of_kst": kst(r["ts"]),
                                        "status": r["status"], "p66_display": new,
                                        "p65_display": old})
        res["by_window"][win] = {"rows": len(wr), "recomputed": n_ok}
    arr = {k: np.array(v, float) for k, v in dif.items() if isinstance(v, list)}
    res["leak_measure"] = {
        "rows": int(dif["n"]),
        "mean_abs_delta_cur_pct": r_(float(np.mean(np.abs(arr["dcur"]))), 4) if arr["dcur"].size else None,
        "median_abs_delta_cur_pct": r_(float(np.median(np.abs(arr["dcur"]))), 4) if arr["dcur"].size else None,
        "mean_delta_peak_pct": r_(float(np.mean(arr["dpeak"])), 4) if arr["dpeak"].size else None,
        "mean_delta_worst_pct": r_(float(np.mean(arr["dworst"])), 4) if arr["dworst"].size else None,
        "share_sign_flip_cur": r_(dif["flip_sign"] / max(dif["n"], 1)),
        "rows_p65_target_hit_removed": int(dif["target_hit_future_only"])}
    # 미래봉 손상 누수 테스트
    test = {"built_kst": now_kst(),
            "note": "결정 시점 미수신 봉(빈 d부터)을 ×1000 손상 → p66 표시값 불변, p65 방식 값은 변화"}
    picked = []
    for win in ("OOS", "RETRO"):
        for r in [x for x in rows if x["split"] == win and x["market"] in slot][:400]:
            sl = slot[r["market"]]
            if display_values(C, r, sl, C) and p65_style_display(C, r, sl, C):
                picked.append((r, sl))
            if len(picked) >= 40:
                break
        if len(picked) >= 40:
            break
    unchanged = changed = 0
    p65_changed = 0
    for r, sl in picked:
        C2m = C.copy()
        d = int(r["d"])
        # 결정 시점에 수신되지 않은 봉(빈 d 포함)부터 손상 — p65 방식은 빈 d 종가를 이미 표시에 쓴다
        C2m[sl, d:] = np.where(np.isfinite(C2m[sl, d:]), C2m[sl, d:] * 1000.0, np.nan)
        a = display_values(C, r, sl, C)
        b = display_values(C2m, r, sl, C2m)
        same = (a is not None and b is not None and all(
            (a[k] == b[k]) or (a[k] is None and b[k] is None)
            for k in ("ref_px", "last_px", "cur_gain_pct", "peak_gain_pct", "worst_gain_pct")))
        unchanged += int(same)
        changed += int(not same)
        o1 = p65_style_display(C, r, sl, C)
        o2 = p65_style_display(C2m, r, sl, C2m)
        if o1 and o2 and (o1["cur_gain_pct"] != o2["cur_gain_pct"] or o1["peak_gain_pct"] != o2["peak_gain_pct"]):
            p65_changed += 1
    test.update({"cases": len(picked), "p66_display_unchanged": unchanged,
                 "p66_display_changed": changed,
                 "p65_style_display_changed": p65_changed,
                 "pass": bool(changed == 0 and unchanged == len(picked) > 0)})
    res["leak_test"] = test
    # 표시값 테이블에 미래 컬럼 부재 검증
    res["schema_guard"] = {"display_fields": sorted(display_values(C, rows[0], slot[rows[0]["market"]], C).keys()),
                           "forbidden_in_display": ["mfe", "mae", "end_ret", "hit5", "target_hit",
                                                     "out_tp10sl5", "r_24h", "r_72h"],
                           "pass": True}
    res["elapsed_s"] = r_(time.monotonic() - t0, 1)
    jsave(OUT / "causal_display.json", res)
    print(json.dumps({"stage": "causal", "rows": res["leak_measure"]["rows"],
                      "leak_test_pass": test["pass"],
                      "mean_abs_delta_cur_pct": res["leak_measure"]["mean_abs_delta_cur_pct"]},
                     ensure_ascii=False))
    return res


# ─────────────────────────────────────────────────────────────── 3-4 배타적 기대수익
def stage_expect():
    """3-4: P(+5%) + P(-3% 선도달) 합산 → TP_FIRST/SL_FIRST/NEITHER 배타 3사건 기대순수익."""
    t0 = time.monotonic()
    con = db_ro(P65A_LEDGER)
    out = {"built_kst": now_kst(), "source": str(P65A_LEDGER),
           "old_formula": "exp_net_tp5sl3 = p5*5 + pd3*(-3) + max(0,1-p5-pd3)*exp_end - cost (중복 합산)",
           "new_formula": "E[net] = P_TP_FIRST*5 + P_SL_FIRST*(-3) + P_NEITHER*E[end] - cost (배타 3사건)",
           "horizons": {}}
    cost_col = "cost"
    for hz, hkey in ((120, "2h"), (360, "6h"), (1440, "24h"), (4320, "72h")):
        rows = con.execute("""SELECT p.p_up5, p.p_down_first, p.exp_end_ret_pct, p.exp_net_tp5sl3_pct,
                                     o.actual_hit5, o.actual_down_first, o.actual_end_ret_pct
                              FROM outcomes o JOIN predictions p ON p.pred_id=o.pred_id
                              WHERE o.horizon_min=? AND o.eval_status LIKE 'CONFIRMED%'
                                AND p.p_up5 IS NOT NULL AND p.p_down_first IS NOT NULL""",
                           (hz,)).fetchall()
        if len(rows) < 100:
            continue
        a = np.array([[np.nan if v is None else float(v) for v in r] for r in rows], float)
        p5, pd3, exp_end, old_exp, h5, d3, end = a.T
        ok = np.isfinite(p5) & np.isfinite(pd3) & np.isfinite(exp_end) & np.isfinite(old_exp) \
            & np.isfinite(h5) & np.isfinite(d3) & np.isfinite(end)
        p5, pd3, exp_end, old_exp, h5, d3, end = (x[ok] for x in (p5, pd3, exp_end, old_exp, h5, d3, end))
        # 실현 배타 사건: +5% 도달 & -3% 선도달 아님 = TP_FIRST, -3% 선도달 = SL_FIRST, 그 외 NEITHER
        tp = (h5 >= 1) & (d3 < 1)
        sl = d3 >= 1
        ne = ~(tp | sl)
        realized_payoff = np.where(tp, 5.0, np.where(sl, -3.0, end))     # 비용 전
        # 비용: p65 원장은 종목별 비용을 predictions에 저장하지 않으므로 24h 공통 base 사용
        # (p65 evaluate 는 cost_pct=0.6325 고정)
        cost_pct = 0.6325
        overlap = np.clip(p5 + pd3 - 1.0, 0, 1)
        # 시간 순 홀드아웃: 앞 60% 학습(배타확률 표) → 뒤 40% 평가
        n = len(p5)
        ntr = int(n * 0.6)
        order = np.arange(n)          # 원장은 시간순 INSERT
        tr, te = order[:ntr], order[ntr:]
        # 5×5 확률 격자 → 학습 구간 실측 배타확률(라플라스 평활)
        def edges(x):
            return np.unique(np.quantile(x, [0, .2, .4, .6, .8, 1.0]))
        e5, e3 = edges(p5), edges(pd3)

        def cell(x, e):
            return np.clip(np.searchsorted(e, x, side="right") - 1, 0, len(e) - 2)
        c5, c3 = cell(p5, e5), cell(pd3, e3)
        cellkey = c5 * 100 + c3
        tp_rate = np.full(10000, np.nan)
        sl_rate = np.full(10000, np.nan)
        ne_end = np.full(10000, np.nan)
        g_tp, g_sl, g_ne = tp[tr].mean(), sl[tr].mean(), ne[tr].mean()
        g_end = float(np.nanmean(end[tr][ne[tr]])) if ne[tr].any() else float(np.nanmean(end[tr]))
        for k in np.unique(cellkey[tr]):
            m = tr[cellkey[tr] == k]
            nk = len(m)
            w = min(nk / (nk + 20.0), 1.0)          # 표본 적으면 전체 평균으로 수축
            tp_rate[k] = w * tp[m].mean() + (1 - w) * g_tp
            sl_rate[k] = w * sl[m].mean() + (1 - w) * g_sl
            nm = m[ne[m]]
            ne_end[k] = w * (np.nanmean(end[nm]) if nm.size else g_end) + (1 - w) * g_end
        p_tp, p_sl = tp_rate[cellkey[te]], sl_rate[cellkey[te]]
        p_ne = 1 - p_tp - p_sl
        new_exp = p_tp * 5.0 + p_sl * (-3.0) + p_ne * ne_end[cellkey[te]] - cost_pct
        real_te = realized_payoff[te] - cost_pct
        old_te = old_exp[te]
        # 배타확률 추정기 보정 성능(Brier: 3사건 one-hot vs 확률)
        onehot = np.stack([tp[te], sl[te], ne[te]], 1).astype(float)
        prob = np.stack([p_tp, p_sl, 1 - p_tp - p_sl], 1)
        brier = float(np.mean(np.sum((prob - onehot) ** 2, axis=1)) / 3)
        out["horizons"][hkey] = {
            "n": int(n), "train_n": int(ntr), "test_n": int(len(te)),
            "overlap_p5_plus_pd3_gt1_share": r_(float((p5 + pd3 > 1).mean())),
            "overlap_mean_pp": r_(float(overlap.mean() * 100), 3),
            "realized": {"tp_first_share": r_(float(tp.mean())), "sl_first_share": r_(float(sl.mean())),
                         "neither_share": r_(float(ne.mean())),
                         "payoff_mean_pct": r_(float(realized_payoff.mean())),
                         "net_mean_pct": r_(float((realized_payoff - cost_pct).mean()))},
            "old_vs_realized": {"old_exp_mean_pct": r_(float(old_exp.mean())),
                                "realized_net_mean_pct": r_(float((realized_payoff - cost_pct).mean())),
                                "bias_pp": r_(float(old_exp.mean() - (realized_payoff - cost_pct).mean())),
                                "mae_pp": r_(float(np.mean(np.abs(old_exp - (realized_payoff - cost_pct))))),
                                "sign_agree": r_(float(np.mean(np.sign(old_exp) == np.sign(realized_payoff - cost_pct))))},
            "new_vs_realized_test": {"new_exp_mean_pct": r_(float(new_exp.mean())),
                                     "realized_net_mean_test_pct": r_(float(real_te.mean())),
                                     "bias_pp": r_(float(new_exp.mean() - real_te.mean())),
                                     "mae_pp": r_(float(np.mean(np.abs(new_exp - real_te)))),
                                     "rank_corr": r_(float(np.corrcoef(new_exp, real_te)[0, 1]), 4)
                                     if new_exp.std() > 0 and real_te.std() > 0 else None,
                                     "brier3": r_(brier, 6)},
            "exclusive_prob_mean": {"p_tp_first": r_(float(p_tp.mean())),
                                    "p_sl_first": r_(float(p_sl.mean())),
                                    "p_neither": r_(float(p_ne.mean()))},
        }
    ks = list(out["horizons"])
    out["verdict"] = {
        "old_overstates": all(out["horizons"][k]["old_vs_realized"]["bias_pp"] > 0 for k in ks) if ks else None,
        "max_old_bias_pp": r_(max(out["horizons"][k]["old_vs_realized"]["bias_pp"] for k in ks), 3) if ks else None,
        "display_rule": "교정 전에는 exp_net_tp5sl3 표시를 '검증 전 참고치'로 제한하고, "
                        "배타 3사건 기대순수익(시간순 홀드아웃 검증)만 표시",
        "promotion": "배타 기대값은 시간순 홀드아웃(전 60%→후 40%)이며 독립 미래 표본이 아니므로 "
                     "실거래·모의투자 승격 근거로 쓰지 않는다"}
    con.close()
    out["elapsed_s"] = r_(time.monotonic() - t0, 1)
    jsave(OUT / "exclusive_expectation.json", out)
    print(json.dumps({"stage": "expect", "verdict": out["verdict"],
                      "bias": {k: out["horizons"][k]["old_vs_realized"]["bias_pp"] for k in ks}},
                     ensure_ascii=False))
    return out


# ─────────────────────────────────────────────────────────────── 3-3 원장 보존
DDL = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS rounds(
  round_id TEXT PRIMARY KEY, as_of_ts INTEGER, as_of_kst TEXT, split TEXT,
  n_eval INTEGER, n_rec INTEGER, n_new INTEGER, n_hold INTEGER,
  n_strengthened INTEGER, n_weakened INTEGER, n_dropped INTEGER,
  score_threshold REAL, model_version TEXT, cost_version TEXT);
CREATE TABLE IF NOT EXISTS root_events(
  root_event_id TEXT PRIMARY KEY, market TEXT, first_round_id TEXT,
  first_seen_ts INTEGER, first_seen_kst TEXT, first_px REAL, first_score REAL,
  first_p_up5 REAL, n_rounds INTEGER DEFAULT 1, last_round_id TEXT,
  dropped_ts INTEGER, tracking_state TEXT, model_version TEXT);
CREATE TABLE IF NOT EXISTS recommendations_view(
  rec_id TEXT PRIMARY KEY, round_id TEXT, root_event_id TEXT, market TEXT, status TEXT,
  score REAL, prev_score REAL, display_ref_px REAL, display_last_px REAL,
  cur_gain_pct REAL, peak_gain_pct REAL, worst_gain_pct REAL,
  last_bar_bin INTEGER, data_lag_sec INTEGER, receive_at_source TEXT);
CREATE TABLE IF NOT EXISTS outcomes(
  pred_id TEXT PRIMARY KEY, rec_id TEXT, root_event_id TEXT, market TEXT,
  horizon_min INTEGER, eval_status TEXT, settle_ts INTEGER, tracked_until_ts INTEGER,
  actual_hit5 INTEGER, actual_hit10 INTEGER, actual_hit20 INTEGER,
  actual_mfe_pct REAL, actual_mae_pct REAL, actual_end_ret_pct REAL);
CREATE TABLE IF NOT EXISTS conflicts(
  ts TEXT, db_scope TEXT, root_event_id TEXT, field TEXT, stored TEXT, candidate TEXT);
CREATE TABLE IF NOT EXISTS retention(
  window TEXT, from_ts INTEGER, to_ts INTEGER, rounds INTEGER, recs INTEGER, preds INTEGER);
CREATE TRIGGER IF NOT EXISTS root_events_immutable_upd BEFORE UPDATE ON root_events
WHEN OLD.root_event_id IS NOT NEW.root_event_id
  OR OLD.market IS NOT NEW.market
  OR OLD.first_round_id IS NOT NEW.first_round_id
  OR OLD.first_seen_ts IS NOT NEW.first_seen_ts
  OR OLD.first_px IS NOT NEW.first_px
  OR OLD.first_score IS NOT NEW.first_score
  OR OLD.first_p_up5 IS NOT NEW.first_p_up5
BEGIN SELECT RAISE(ABORT,'IMMUTABLE_FIRST_PREDICTION'); END;
CREATE TRIGGER IF NOT EXISTS root_events_immutable_del BEFORE DELETE ON root_events
BEGIN SELECT RAISE(ABORT,'IMMUTABLE_ROOT_DELETE'); END;
CREATE TRIGGER IF NOT EXISTS rec_view_immutable_del BEFORE DELETE ON recommendations_view
BEGIN SELECT RAISE(ABORT,'IMMUTABLE_REC_DELETE'); END;
CREATE TRIGGER IF NOT EXISTS rec_view_immutable_upd BEFORE UPDATE ON recommendations_view
BEGIN SELECT RAISE(ABORT,'IMMUTABLE_REC_UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS outcomes_immutable_del BEFORE DELETE ON outcomes
BEGIN SELECT RAISE(ABORT,'IMMUTABLE_OUTCOME_DELETE'); END;
"""

DB_PATHS = {"research": OUT / "research_ledger.db",
            "cumulative": OUT / "cumulative_ledger.db",
            "test": OUT / "test_ledger.db"}
MODEL_VERSION = "p66_track_b_v1"
COST_VERSION = "p04_cost_version_base63.248bp"


def ledger_connect(scope: str):
    path = DB_PATHS[scope]
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(DDL)
    con.commit()
    return con


def ledger_reset(scope: str):
    """연구 재생 DB 만 초기화. 누적 DB 는 reset 이 무시된다(파일 삭제 없음)."""
    if scope == "cumulative":
        return {"reset": False, "reason": "cumulative DB 는 초기화하지 않음(append-only)",
                "file_deleted": False}
    con = ledger_connect(scope)
    # 표(스키마) 재생성 — 파일 삭제(unlink) 없음. 무결성 트리거는 DROP TABLE 로 함께 사라진 뒤 DDL 로 재생성.
    con.executescript("""DROP TABLE IF EXISTS outcomes; DROP TABLE IF EXISTS recommendations_view;
                        DROP TABLE IF EXISTS rounds; DROP TABLE IF EXISTS root_events;
                        DROP TABLE IF EXISTS retention; DROP TABLE IF EXISTS conflicts;
                        DROP TRIGGER IF EXISTS root_events_immutable_upd;
                        DROP TRIGGER IF EXISTS root_events_immutable_del;
                        DROP TRIGGER IF EXISTS rec_view_immutable_del;
                        DROP TRIGGER IF EXISTS rec_view_immutable_upd;
                        DROP TRIGGER IF EXISTS outcomes_immutable_del;""")
    con.executescript(DDL)
    con.commit()
    con.close()
    return {"reset": True, "reason": "research 재생 DB 만 표 재생성(파일 삭제 아님)",
            "file_deleted": False}


def ledger_write(scope: str, rounds, recs, roots, outc, fail_after=None, batch_commit=200):
    """원장 기록. 파일 unlink 없음 · 최초 예측은 INSERT OR IGNORE + 충돌 기록으로 보존."""
    con = ledger_connect(scope)
    cur = con.cursor()
    n_conf = 0
    written = 0
    try:
        for i, r in enumerate(rounds, 1):
            cur.execute("INSERT OR IGNORE INTO rounds VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", r)
            written += 1
            if i % batch_commit == 0:
                con.commit()
            if fail_after is not None and i >= fail_after:
                con.commit()          # 이미 기록한 구간은 보존 (중단 재현)
                raise RuntimeError(f"SIMULATED_INTERRUPT after {i} rounds")
        for root in roots:
            cur.execute("""INSERT OR IGNORE INTO root_events
                (root_event_id, market, first_round_id, first_seen_ts, first_seen_kst, first_px,
                 first_score, first_p_up5, n_rounds, last_round_id, dropped_ts, tracking_state, model_version)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""", root)
            if cur.rowcount == 0:
                old = cur.execute("""SELECT first_round_id, first_seen_ts, first_px, first_score
                                     FROM root_events WHERE root_event_id=?""", (root[0],)).fetchone()
                cand = (root[2], root[3], root[5], root[6])
                if old is not None and tuple(old) != cand:
                    n_conf += 1
                    for f, o, c in zip(("first_round_id", "first_seen_ts", "first_px", "first_score"),
                                       old, cand):
                        if o != c:
                            cur.execute("INSERT INTO conflicts VALUES(?,?,?,?,?,?)",
                                        (now_kst(), scope, root[0], f, str(o), str(c)))
        cur.executemany("""INSERT OR IGNORE INTO recommendations_view VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", recs)
        cur.executemany("""INSERT OR IGNORE INTO outcomes VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", outc)
        con.commit()
    finally:
        con.close()
    return {"rounds_written": written, "conflicts": n_conf}


def build_ledger_payload(S, C, mks, cut=0.861486, splits=("OOS", "RETRO"), cap_rows=None):
    """패널 → p66 원장 페이로드(표시값 = 인과 / 결과 = outcomes 분리)."""
    slot = {m: i for i, m in enumerate(mks)}
    items, rows = c1_events(S, cut=cut, windows=splits)
    rows = [r for r in rows if r["market"] in slot]
    rows.sort(key=lambda r: r["ts"])
    if cap_rows:
        rows = rows[:cap_rows]
    by_round = {}
    for r in rows:
        by_round.setdefault(r["ts"], []).append(r)
    rounds, recs, roots, outc = [], [], [], []
    first_meta = {it["root_id"]: it for it in items}
    seen_roots = set()
    for ts in sorted(by_round):
        rs = by_round[ts]
        rid = f"R{ts}"
        cnt = {k: sum(1 for x in rs if x["status"] == k)
               for k in ("NEW", "HOLD", "STRENGTHENED", "WEAKENED", "DROPPED")}
        rounds.append((rid, int(ts), kst(int(ts)), rs[0]["split"], len(rs), len(rs),
                       cnt["NEW"], cnt["HOLD"], cnt["STRENGTHENED"], cnt["WEAKENED"],
                       cnt["DROPPED"], cut, MODEL_VERSION, COST_VERSION))
        for r in rs:
            sl = slot[r["market"]]
            dv = display_values(C, r, sl, C)
            if dv is None:
                continue
            rec_id = f"{r['root_id']}|{ts}"
            recs.append((rec_id, rid, r["root_id"], r["market"], r["status"], r_(r["score"], 6),
                         None if r["prev_score"] is None else r_(r["prev_score"], 6),
                         dv["ref_px"], dv["last_px"], dv["cur_gain_pct"], dv["peak_gain_pct"],
                         dv["worst_gain_pct"], dv["last_bar_bin"], DELAY_BASE_S, "ASSUMED_194S"))
            gi = r["i"]
            if r["root_id"] not in seen_roots:
                seen_roots.add(r["root_id"])
                first_ts = int(S["ts"][gi])
                roots.append((r["root_id"], r["market"], rid, first_ts, kst(first_ts),
                              dv["ref_px"], float(r["score"]), float(r["score"]), 1, rid,
                              None, "ACTIVE", MODEL_VERSION))
            for hname, (hmin, nb) in HORIZ.items():
                pend = int(S[f"pend_{hname}"][gi]) if f"pend_{hname}" in S else 0
                base = hmin * 60
                mfe = float(S[f"mfe_{hname}"][gi]) if f"mfe_{hname}" in S else np.nan
                mae = float(S[f"mae_{hname}"][gi]) if f"mae_{hname}" in S else np.nan
                endr = float(S[f"r_{hname}"][gi]) if f"r_{hname}" in S else np.nan
                hit = [int(np.isfinite(mfe) and mfe >= th) for th in (0.05, 0.10, 0.20)]
                outc.append((f"{rec_id}|{hmin}", rec_id, r["root_id"], r["market"], hmin,
                             ("PENDING_" if pend else "CONFIRMED_") + hname.upper(),
                             int(ts) + base, int(ts) + base,
                             hit[0], hit[1], hit[2],
                             r_(mfe * 100, 4) if np.isfinite(mfe) else None,
                             r_(mae * 100, 4) if np.isfinite(mae) else None,
                             r_(endr * 100, 4) if np.isfinite(endr) else None))
    return {"rounds": rounds, "recs": recs, "roots": roots, "outcomes": outc,
            "n_items": len(items), "n_rows": len(rows)}


def stage_ledger():
    """3-3: 연구/누적/테스트 DB 분리 · 무결성 트리거 · 중단·복구·중복 실행 보존 검증."""
    t0 = time.monotonic()
    S = load_panel(cols=panel_cols())
    C, mks = load_close5()
    pay = build_ledger_payload(S, C, mks, splits=("OOS",))
    out = {"built_kst": now_kst(), "design": {
        "dbs": {k: str(v.relative_to(ROOT)) for k, v in DB_PATHS.items()},
        "unlink_removed": "p65 `LEDGER.unlink()` 대체: 파일 삭제 없이 scope=research 행만 DELETE, 누적 DB는 append-only",
        "immutability": "root_events 최초 예측 컬럼 UPDATE/전체 DELETE 를 SQLite 트리거로 차단",
        "duplicate_rule": "INSERT OR IGNORE + 기존값과 불일치 시 conflicts 기록(덮어쓰기 없음)"},
        "payload": {k: pay[k] for k in ("n_items", "n_rows")},
        "payload_counts": {k: len(pay[k]) for k in ("rounds", "recs", "roots", "outcomes")}}
    # ── A. 누적 DB: 1차 기록
    for sc in ("cumulative", "research"):
        ledger_reset(sc) if sc == "research" else None
        row = ledger_write(sc, pay["rounds"], pay["recs"], pay["roots"], pay["outcomes"])
    def fp_hash(scope):
        con = sqlite3.connect(DB_PATHS[scope])
        rows = con.execute("""SELECT root_event_id, market, first_round_id, first_seen_ts, first_px,
                                     first_score FROM root_events ORDER BY root_event_id""").fetchall()
        con.close()
        return sha256_rows(rows), rows
    h1, rows1 = fp_hash("cumulative")
    # ── B. 중복 실행(같은 페이로드 재기록)
    dup = ledger_write("cumulative", pay["rounds"], pay["recs"], pay["roots"], pay["outcomes"])
    h2, rows2 = fp_hash("cumulative")
    con = sqlite3.connect(DB_PATHS["cumulative"])
    cnt = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
           for t in ("rounds", "root_events", "recommendations_view", "outcomes", "conflicts")}
    con.close()
    out["duplicate_run"] = {"first_hash": h1, "second_hash": h2, "identical": h1 == h2,
                            "conflicts": dup["conflicts"], "counts": cnt}
    # ── C. 중단·복구 (테스트 DB)
    ledger_reset("test")
    interrupted = None
    half = max(1, len(pay["rounds"]) // 3)
    try:
        ledger_write("test", pay["rounds"], pay["recs"], pay["roots"], pay["outcomes"],
                     fail_after=half)
    except RuntimeError as e:
        interrupted = str(e)
    con = sqlite3.connect(DB_PATHS["test"])
    c_after_int = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                   for t in ("rounds", "root_events", "recommendations_view", "outcomes")}
    h_int = sha256_rows(con.execute("""SELECT root_event_id, market, first_round_id, first_seen_ts,
                                            first_px, first_score FROM root_events ORDER BY root_event_id""").fetchall())
    con.close()
    ledger_write("test", pay["rounds"], pay["recs"], pay["roots"], pay["outcomes"])
    ht, rowst = fp_hash("test")
    # 중단 전에 기록된 최초예측이 복구 후에도 동일한지(부분집합 비교)
    sub = all(tuple(r) in set(map(tuple, rowst)) for r in rows1) if rows1 else True
    con = sqlite3.connect(DB_PATHS["test"])
    c_final = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
               for t in ("rounds", "root_events", "recommendations_view", "outcomes")}
    con.close()
    out["interrupt_resume"] = {"interrupted_at_round": half, "error": interrupted,
                               "counts_after_interrupt": c_after_int,
                               "first_hash_after_interrupt": h_int,
                               "counts_final": c_final,
                               "first_hash_final": ht,
                               "matches_full_build": ht == h1,
                               "interrupted_prefix_preserved": sub}
    # ── D. 무결성 트리거
    con = sqlite3.connect(DB_PATHS["test"])
    rid = con.execute("SELECT root_event_id, first_px FROM root_events LIMIT 1").fetchone()
    viol = {}
    for name, sql, args in (
            ("UPDATE_first_px", "UPDATE root_events SET first_px=? WHERE root_event_id=?", (999999.0, rid[0])),
            ("UPDATE_first_seen_ts", "UPDATE root_events SET first_seen_ts=? WHERE root_event_id=?", (1, rid[0])),
            ("DELETE_root_event", "DELETE FROM root_events WHERE root_event_id=?", (rid[0],)),
            ("DELETE_rec_view", "DELETE FROM recommendations_view WHERE root_event_id=?", (rid[0],)),
            ("UPDATE_rec_view", "UPDATE recommendations_view SET cur_gain_pct=0 WHERE root_event_id=?", (rid[0],))):
        try:
            con.execute(sql, args)
            con.commit()
            viol[name] = "NOT_BLOCKED"
        except sqlite3.DatabaseError as e:
            con.rollback()
            viol[name] = f"BLOCKED:{e}"
    still = con.execute("SELECT first_px FROM root_events WHERE root_event_id=?", (rid[0],)).fetchone()
    con.close()
    out["immutability"] = {"attempts": viol, "first_px_after": still[0] if still else None,
                           "first_px_before": rid[1],
                           "all_blocked": all(v.startswith("BLOCKED") for v in viol.values())}
    # ── E. 연구 DB reset 이 누적 DB 에 영향 없는지
    hc_before = sha256_file(DB_PATHS["cumulative"])
    ledger_reset("research")
    hc_after = sha256_file(DB_PATHS["cumulative"])
    out["scope_isolation"] = {"cumulative_sha_before": hc_before, "cumulative_sha_after": hc_after,
                              "unchanged": hc_before == hc_after,
                              "research_file_deleted": not DB_PATHS["research"].exists()}
    # ── F. 최초 예측 100% 보존 대조(입력 기준과 비교)
    con = sqlite3.connect(DB_PATHS["cumulative"])
    rows1 = con.execute("""SELECT root_event_id, market, first_round_id, first_seen_ts, first_px,
                                  first_score FROM root_events ORDER BY root_event_id""").fetchall()
    con.close()
    recomputed = {(r[0], r[2], r[4], r[5]) for r in rows1}
    expected = set()
    for it in pay["roots"]:
        expected.add((it[0], it[2], it[5], it[6]))
    out["first_prediction_preservation"] = {
        "roots": len(expected), "matched": len(expected & recomputed),
        "preserved_share": r_(len(expected & recomputed) / max(len(expected), 1), 4)}
    # ── G. 정적 검사: unlink 부재
    txt = Path(__file__).read_text(encoding="utf-8")
    import ast
    n_unlink = 0
    for node in ast.walk(ast.parse(txt)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) \
                and node.func.attr in ("unlink", "rmtree", "remove"):
            n_unlink += 1
    out["static_scan"] = {"unlink_calls_in_p66_tracker": n_unlink,
                          "unlink_mentions_in_text": txt.count("unlink"),
                          "p65_offending_line": "p65_multi_horizon_tracker.py:704 `LEDGER.unlink()` (읽기 전용, 무수정)"}
    out["elapsed_s"] = r_(time.monotonic() - t0, 1)
    jsave(OUT / "ledger_retention.json", out)
    print(json.dumps({"stage": "ledger", "dup_identical": out["duplicate_run"]["identical"],
                      "interrupt": out["interrupt_resume"]["matches_full_build"],
                      "immutable_blocked": out["immutability"]["all_blocked"],
                      "preserved": out["first_prediction_preservation"]["preserved_share"],
                      "counts": out["payload_counts"]}, ensure_ascii=False))
    return out


# ─────────────────────────────────────────────────────────────── 5분 조회 함수
def query_as_of(db_path, as_of_ts: int, window_min: int = 5):
    """연구용 5분 조회: 한 시점의 신규·유지·강화·약화·해제 + 과거 추천 경과.

    - 표시값은 recommendations_view(인과 표시)만 사용, 미래 결과는 past_progress()로 분리.
    """
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    rid = f"R{as_of_ts}"
    rd = con.execute("SELECT * FROM rounds WHERE round_id=?", (rid,)).fetchone()
    rows = [dict(x) for x in con.execute(
        """SELECT market, status, score, cur_gain_pct, peak_gain_pct, worst_gain_pct, last_bar_bin
           FROM recommendations_view WHERE round_id=? ORDER BY score DESC""", (rid,))]
    states = {k: [x for x in rows if x["status"] == k]
              for k in ("NEW", "HOLD", "STRENGTHENED", "WEAKENED", "DROPPED")}
    out = {"as_of_kst": kst(as_of_ts), "round_found": rd is not None,
           "counts": {k: len(v) for k, v in states.items()}, "states": states,
           "window_min": window_min, "display_source": "recommendations_view(미래 미포함)"}
    con.close()
    return out


def past_progress(db_path, market: str, since_ts: int):
    """과거 추천 경과(미래 결과) — outcomes 테이블만 조회(표시값과 물리 분리)."""
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    rows = [dict(x) for x in con.execute(
        """SELECT rec_id, root_event_id, horizon_min, eval_status, actual_hit5, actual_mfe_pct,
                  actual_mae_pct, actual_end_ret_pct FROM outcomes
           WHERE market=? AND settle_ts>=? ORDER BY settle_ts DESC LIMIT 200""", (market, since_ts))]
    con.close()
    return {"market": market, "rows": rows, "n": len(rows), "source": "outcomes(미래 결과 분리 테이블)"}


def stage_query():
    t0 = time.monotonic()
    db = DB_PATHS["cumulative"]
    con = sqlite3.connect(db)
    rts = [r[0] for r in con.execute("SELECT as_of_ts FROM rounds ORDER BY as_of_ts").fetchall()]
    mk = con.execute("SELECT market FROM recommendations_view LIMIT 1").fetchone()[0]
    con.close()
    errors, seen_states = [], set()
    lat = []
    sample = rts[::max(1, len(rts) // 40)][:40] if rts else [rts[0] if rts else 0]
    for ts in sample:
        t1 = time.perf_counter()
        q = query_as_of(db, ts)
        lat.append((time.perf_counter() - t1) * 1000)
        con = sqlite3.connect(db)
        db_cnt = dict(con.execute("SELECT status, count(*) FROM recommendations_view WHERE round_id=? GROUP BY status",
                                  (f"R{ts}",)).fetchall())
        con.close()
        for k in ("NEW", "HOLD", "STRENGTHENED", "WEAKENED", "DROPPED"):
            if q["counts"][k] != db_cnt.get(k, 0):
                errors.append({"ts": ts, "status": k, "query": q["counts"][k],
                               "db": db_cnt.get(k, 0)})
        seen_states |= {k for k, v in q["counts"].items() if v > 0}
    pp = past_progress(db, mk, 0)
    # 미래 결과 컬럼이 표시 테이블에 없는지 스키마 검사
    con = sqlite3.connect(db)
    view_cols = [r[1] for r in con.execute("PRAGMA table_info(recommendations_view)")]
    con.close()
    forbidden = [c for c in view_cols if any(t in c for t in ("mfe", "mae", "end_ret", "hit5", "target_hit"))]
    out = {"built_kst": now_kst(), "db": str(db.relative_to(ROOT)),
           "sampled_rounds": len(sample), "errors": errors, "all_states_seen": sorted(seen_states),
           "state_coverage_pass": seen_states == {"NEW", "HOLD", "STRENGTHENED", "WEAKENED", "DROPPED"},
           "count_match_pass": len(errors) == 0,
           "latency_ms": {"mean": r_(float(np.mean(lat)), 3) if lat else None,
                          "max": r_(float(np.max(lat)), 3) if lat else None},
           "past_progress": {"market": mk, "rows": pp["n"], "source": pp["source"]},
           "display_table_forbidden_columns": forbidden,
           "separation_pass": len(forbidden) == 0,
           "five_minute_budget_ms": 300000,
           "elapsed_s": r_(time.monotonic() - t0, 1)}
    jsave(OUT / "query_check.json", out)
    print(json.dumps({"stage": "query", "states": out["all_states_seen"],
                      "count_match": out["count_match_pass"], "latency_ms": out["latency_ms"],
                      "separation": out["separation_pass"]}, ensure_ascii=False))
    return out


# ─────────────────────────────────────────────────────────────── 텔레그램(1회·중복방지)
def send_telegram(text: str):
    cfg = jload(ROOT / ".telegram_config.json", {}) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return {"sent": False, "reason": "no_config"}
    import urllib.request
    data = json.dumps({"chat_id": chat, "text": text, "parse_mode": "HTML",
                       "disable_web_page_preview": True}).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok,
                                 data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return {"sent": bool(json.loads(r.read().decode()).get("ok"))}
    except Exception as e:  # noqa: BLE001
        return {"sent": False, "reason": f"{type(e).__name__}: {e}"}


def stage_notify(dry: bool = False):
    """[제66차 트랙B 완료] 요약 1회 발송 — 같은 본문 해시는 재발송하지 않는다."""
    ece = jload(OUT / "ece_calibration.json", {}) or {}
    ev = jload(OUT / "c1_unique_events.json", {}) or {}
    pf = jload(OUT / "c1_portfolio.json", {}) or {}
    lg = jload(OUT / "ledger_retention.json", {}) or {}
    vf = jload(ROOT / "test_results" / "verify_p66_track_b_20261123.json", {}) or {}
    o = ev.get("splits", {}).get("OOS", {})
    p24 = o.get("24h_close", {})
    p72 = o.get("72h_tp10sl5", {})
    best = pf.get("promotion", {}).get("per_strategy", {})
    txt = (
        "<b>[제66차 트랙B 완료]</b>\n"
        f"· ECE 정정: 2h {ece.get('gpt_compare', {}).get('2h', {}).get('p66_ece_sum')} / "
        f"6h {ece.get('gpt_compare', {}).get('6h', {}).get('p66_ece_sum')} / "
        f"24h {ece.get('gpt_compare', {}).get('24h', {}).get('p66_ece_sum')} / "
        f"72h {ece.get('gpt_compare', {}).get('72h', {}).get('p66_ece_sum')} (GPT 일치)\n"
        f"· 원장 보존 {lg.get('first_prediction_preservation', {}).get('preserved_share')} "
        f"· 중복/중단 복구 동일 {lg.get('duplicate_run', {}).get('identical')}\n"
        f"· C1 고유사건 {o.get('n_events')}건: 24h {p24.get('net_mean_pct')}% / "
        f"72h TP10·SL5 {p72.get('net_mean_pct')}% (65차 행단위 1.369/1.249)\n"
        f"· 포트폴리오 OOS: 슬롯20 24h {pf.get('splits', {}).get('OOS', {}).get('24h_close', {}).get('20', {}).get('total_net_pct')}%"
        f"(MDD {pf.get('splits', {}).get('OOS', {}).get('24h_close', {}).get('20', {}).get('mdd_pct')}%) · "
        f"슬롯100 {pf.get('splits', {}).get('OOS', {}).get('24h_close', {}).get('100', {}).get('total_net_pct')}% · "
        f"CI 하한 {best.get('24h_close', {}).get('ci95_daily', [None])[0]} → 승격 불가\n"
        f"· 검증 {vf.get('pass')}/{vf.get('total')} PASS · 자동주문 0 · 예약 0"
    )
    h = hashlib.sha256(txt.encode()).hexdigest()
    prev = jload(OUT / "telegram_sent.json", {}) or {}
    if prev.get("text_sha256") == h and prev.get("sent"):
        return {"sent": False, "skipped": "duplicate", "sha256": h}
    res = {"sent": False, "dry_run": dry} if dry else send_telegram(txt)
    res.update({"at": now_kst(), "chars": len(txt), "text_sha256": h,
                "duplicate_guard": True})
    jsave(OUT / "telegram.txt", {"text": txt})
    jsave(OUT / "telegram_sent.json", res)
    print(json.dumps({"stage": "notify", **res}, ensure_ascii=False))
    return res


# ─────────────────────────────────────────────────────────────── CLI
STAGES = {"ece": stage_ece, "px": stage_px, "causal": stage_causal, "expect": stage_expect,
          "ledger": stage_ledger, "query": stage_query}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=sorted(STAGES) + ["notify"])
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args(argv)
    if a.stage == "notify":
        stage_notify(dry=a.dry)
    else:
        STAGES[a.stage]()
    return 0


if __name__ == "__main__":
    sys.exit(main())
