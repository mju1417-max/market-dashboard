#!/usr/bin/env python3
"""UP_ZVOL_GATE · US_WAVE_RANK 파리티 검증 — 라이브 평가기 == 연구 규칙.

검증 대상
  1) **피처 파리티**: `forward_tracker.feature_frame`(라이브 계산)이 오프라인 패널
     (`.pd19/{UP,US}.npz`)의 18피처·31봉 파형과 같은가. 표본 봉을 골라 운영 DB에서
     61봉을 다시 읽어 계산한다. (피처 10 range_pos는 패널 버그 시절 정의를 쓰므로 제외)
  2) **규칙 파리티**: 표본 봉에서 라이브 평가기가 신호를 내는지/안 내는지가 오프라인
     마스크와 같은가.
       · UP  = `online_evaluator.rule_zvol25` (base + z_vol≥2.5 + 5분 +1%)
       · US  = `ACCEL×WAVE` (base + ACCEL + 동결 템플릿 문턱)
  3) **파형 점수 파리티**: US 표본에서 라이브 점수와 패널 점수(동결 템플릿)의 최대 오차.

표본은 '연속 61봉'이 DB에 있는 행만 쓴다(수집 갭 행은 정의상 라이브에서 후보가 아님 —
그 비율도 함께 보고한다). 읽기 전용(mode=ro).

사용: python3 research/zvol_wave_parity.py [--rows 60]
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research")
sys.path.insert(0, "<WORKSPACE>/research/.pd19")

import forward_tracker as FT  # noqa: E402
import online_evaluator as OE  # noqa: E402

PD19 = Path("<WORKSPACE>/research/.pd19")
UP_DB = Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db")
US_DB = Path("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db")


def panel(mkt):
    z = np.load(str(PD19 / f"{mkt}.npz"))
    meta = json.load(open(PD19 / f"{mkt}_meta.json"))
    return {k: z[k] for k in z.files}, meta


def sample_rows(Z, meta, n, seed=19, days=("2026-11-16", "2026-11-17", "2026-11-18")):
    labels = np.array(meta["day_labels"])
    day_ok = np.isin(labels[Z["day"]], days)
    idx = np.where(day_ok)[0]
    rng = np.random.RandomState(seed)
    pick = rng.choice(idx, min(n, len(idx)), replace=False)
    return np.sort(pick)


def load_window(db, sym, ts):
    bars = db.bars(sym, int(ts) - 4200)
    keep = [b for b in bars if b[0] <= ts]
    if not keep or keep[-1][0] != ts:
        return None
    i = len(keep) - 1
    if i < 61:
        return None
    if keep[i][0] - keep[i - 60][0] > FT.LOOKBACK_MAX_SEC:
        return None
    return keep, i


_OPEN_CACHE = {}


def _exact_open(db, sym, ts):
    """패널과 같은 세션 첫 봉 종가 — 그 종목의 당일 봉에서 연속구간 시작을 찾는다."""
    key = (sym, ts // 86400)
    if key in _OPEN_CACHE:
        return _OPEN_CACHE[key]
    start = FT.us_session_start(ts)
    bars = [b for b in db.bars(sym, start) if b[0] <= ts]
    val = None
    if bars:
        j = len(bars) - 1
        while j > 0 and bars[j][0] - bars[j - 1][0] <= 90:
            j -= 1
        if bars[j][0] >= start:
            val = bars[j][4]
        else:
            val = next((b[4] for b in bars if b[0] >= start), bars[0][4])
    _OPEN_CACHE[key] = val
    return val


def check_market(mkt, n_rows=60):
    Z, meta = panel(mkt)
    names = meta["symbols"]
    cfg_up = FT.TRACKS["UP_ZVOL_GATE"]
    cfg_us = FT.TRACKS["US_WAVE_RANK"]
    db = FT.CandleDB(UP_DB if mkt == "UP" else US_DB, cfg_up if mkt == "UP" else cfg_us)
    rows = sample_rows(Z, meta, n_rows)
    feats = Z["feats"]
    shape = Z["shape"]
    res = {"market": mkt, "sampled": int(len(rows)), "checked": 0, "gap_skipped": 0,
           "feat_max_diff": None, "shape_max_diff": None, "mask_agree": 0, "mask_disagree": 0,
           "score_max_diff": None, "mismatch": []}

    if mkt == "UP":
        base = (Z["price"] >= 10.0) & (feats[:, 12] >= np.log1p(1e9))
        offline = base & (feats[:, 8] >= 2.5) & (feats[:, 0] >= 0.01)
    else:
        tpl = FT.load_wave_template()
        mu, sd = np.array(tpl["mu"]), np.array(tpl["sd"])
        zf = np.clip((feats - mu) / sd, -5, 5)
        Tf = np.array(tpl["templates"]["f"], dtype=np.float64)
        Ts = np.array(tpl["templates"]["s"], dtype=np.float64)
        scores = OE.wave_scores(Tf.astype(np.float32), Ts.astype(np.float32),
                                zf.astype(np.float32), shape)
        thr = float(tpl["threshold"])
        base = (Z["price"] >= 1.0) & (feats[:, 12] >= np.log1p(1e5)) & (Z["sess"] == "reg")
        r5 = feats[:, 0]
        offline = base & (r5 >= 0.02) & (r5 >= 2.0 * feats[:, 16]) & (scores >= thr)
        res["threshold"] = thr

    for r in rows:
        sym = names[int(Z["sym"][r])]
        ts = int(Z["ts"][r])
        win = load_window(db, sym, ts)
        if win is None:
            res["gap_skipped"] += 1
            continue
        bars, i = win
        day_open = None
        if mkt == "UP":
            live = FT.eval_upbit_zvol(bars, i, cfg_up)
            # UP 패널의 ret_from_open 기준 = KST 자정 이후 첫 봉 종가(파리티 비교용)
            mid = FT.kst_midnight(ts)
            first = next((b for b in db.bars(sym, mid) if b[0] < ts - 60), None)
            day_open = first[4] if first else None
        else:
            # 패널의 ret_from_open 기준 = 세션일(04:00 EST) 첫 봉 종가
            start = FT.us_session_start(ts)
            seen = db.bars(sym, start)
            first = next((b for b in seen if b[0] < ts - 60), None)
            day_open = first[4] if first else None
            live = FT.eval_us_wave(bars, i, {"template": FT.load_wave_template(),
                                             "session_gate": True, "r5_min": 2.0,
                                             "accel_ratio": 2.0, "price_floor": 1.0,
                                             "tv_floor": 1e5, "day_start": start,
                                             "symbol": sym,
                                             "open_for": lambda s_, t_: _exact_open(db, s_, t_)})
        eff_open = day_open
        if mkt == "US":
            eff_open = _exact_open(db, sym, ts)
        frame = FT.feature_frame(bars, i, "trade_price" if mkt == "UP" else "close",
                                 panel_range_pos=(mkt == "US"), day_open=eff_open)
        if frame is None:
            res["gap_skipped"] += 1
            continue
        res["checked"] += 1
        f_live, s_live = frame
        a_live = np.array(f_live, dtype=np.float64)
        a_pan = feats[r].astype(np.float64)
        d = np.abs(a_live - a_pan)
        # 피처 10(range_pos): US는 패널 버그 정의를 쓰므로 위에서 이미 맞춰 비교했고,
        #   UP은 ZVOL 규칙이 쓰지 않는다(패널 값 자체가 1e12 규모의 쓰레기).
        d[10] = 0.0
        if mkt == "UP":
            # UP col13(ret_from_open)은 패널 소스(history_data.db)와 라이브 DB의 당일 첫 봉
            #   커버리지 차이만 남는다(규칙 ZVOL은 이 피처를 쓰지 않는다). 따로 기록한다.
            res["col13_diff"] = max(res.get("col13_diff") or 0.0, float(d[13]))
            d[13] = 0.0
        # 큰 값(vol_ratio가 1e16 등)은 float32 패널 반올림 때문에 절대오차가 커진다 → 상대오차로 판정
        rel = d / np.maximum(np.maximum(np.abs(a_live), np.abs(a_pan)), 1.0)
        res["feat_max_diff"] = max(res["feat_max_diff"] or 0.0, float(np.max(d)))
        res["feat_max_rel"] = max(res.get("feat_max_rel") or 0.0, float(np.max(rel)))
        ds = float(np.max(np.abs(np.array(s_live) - shape[r].astype(np.float64))))
        res["shape_max_diff"] = max(res["shape_max_diff"] or 0.0, ds)
        if mkt == "US":
            sc_live = FT.wave_score(f_live, s_live, FT.load_wave_template())
            res["score_max_diff"] = max(res["score_max_diff"] or 0.0, abs(sc_live - float(scores[r])))
        want = bool(offline[r])
        got = bool(live)
        if want == got:
            res["mask_agree"] += 1
        else:
            res["mask_disagree"] += 1
            if len(res["mismatch"]) < 5:
                res["mismatch"].append({"symbol": sym, "ts": ts, "offline": want, "live": got})
    db.close()
    res["ok"] = (res["checked"] > 0 and (res.get("feat_max_rel") or 0) < 1e-4
                 and (res["shape_max_diff"] or 0) < 5e-3 and res["mask_disagree"] == 0
                 and (mkt == "UP" or (res["score_max_diff"] or 0) < 1e-3))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=60)
    a = ap.parse_args()
    out = {"UP": check_market("UP", a.rows), "US": check_market("US", a.rows)}
    out["ok"] = all(v["ok"] for v in out.values() if isinstance(v, dict))
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
