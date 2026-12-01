#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B — 3항: 국면 비교 · GEN3 보유지평/MFE·MAE · 전략 공통 지표 (읽기 전용).

- 국면: 2026-11-26 UP 시장을 15분 버킷으로 잘라 시장방향·거래대금·변동성·상대강도·가격가속도를 계산하고
  "오전 반등 구간"과 "이후 손실 구간"을 같은 정의로 비교한다.
- 보유지평: GEN3 1,275 청산 거래의 진입 후 5/15/30/60/120분 수익률과 MFE/MAE를 1분봉으로 재계산한다.
- 전략: GEN2/GEN3/ZVOL/P1/P2/US를 같은 지표(비용차감 손익, PF, 상위 1/3/5건 제외, 블록 부트스트랩 95% CI,
  24h/72h 성숙)로 평가한다.
산출: research/.p88_track_b/analysis.json
"""
from __future__ import annotations

import json
import math
import os
import random
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
FORWARD_STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
P1P2_DB = os.path.join(WS, "scheduled-actions", "🔬-p1-p2-독립-shadow-전진", "state", "prospective_shadow.db")
UP_DB = os.path.join(UP_STATE, "upbit_1m.db")
OUT = os.path.join(WS, "research", ".p88_track_b", "analysis.json")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
ROUND_TRIP = 1 - (1 - FEE) * (1 - SLIP) * (1 - FEE) * (1 - SLIP)  # 0.1999%


def parse(ts):
    if not ts:
        return None
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=KST)


def conn(path, ro=True):
    c = sqlite3.connect(f"file:{path}?mode=ro" if ro else path, uri=True)
    c.row_factory = sqlite3.Row
    return c


def load_json(p):
    return json.load(open(p))


def load_gen3():
    d = load_json(os.path.join(FORWARD_STATE, "forward_trades_gen3.json"))
    arch = {}
    for line in open(os.path.join(FORWARD_STATE, "forward_trades_closed_archive.jsonl")):
        line = line.strip()
        if line:
            o = json.loads(line)
            arch.setdefault(o["id"], o)
    allt = dict(arch)
    allt.update({t["id"]: t for t in d["closed"]})
    closed = [t for t in allt.values() if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    closed.sort(key=lambda t: t.get("settled_at") or t.get("exit_ts") or "")
    return d, closed


# ── 공통 지표 ────────────────────────────────────────────────────────
def pf(pnls):
    g = sum(p for p in pnls if p > 0)
    l = -sum(p for p in pnls if p <= 0)
    if l == 0:
        return None
    return round(g / l, 4)


def boot_ci(pnls, block=10, iters=2000, seed=88):
    """블록 부트스트랩(연속 block건 단위) 95% CI — 자기상관·군집 보존."""
    n = len(pnls)
    if n < 5:
        return None
    rng = random.Random(seed)
    nb = max(1, n // block)
    starts = [i for i in range(0, max(1, n - block + 1))]
    means = []
    for _ in range(iters):
        s = 0.0
        cnt = 0
        for _ in range(nb):
            i = rng.choice(starts)
            seg = pnls[i:i + block]
            s += sum(seg)
            cnt += len(seg)
        if cnt:
            means.append(s / cnt)
    means.sort()
    lo = means[int(0.025 * len(means))]
    hi = means[int(0.975 * len(means)) - 1]
    return [round(lo, 4), round(hi, 4)]


def metrics(pnls, block=10):
    n = len(pnls)
    if n == 0:
        return {"n": 0}
    s = sorted(pnls, reverse=True)
    out = {
        "n": n,
        "wins": sum(1 for p in pnls if p > 0),
        "win_rate_pct": round(100 * sum(1 for p in pnls if p > 0) / n, 2),
        "sum_pnl_pct": round(sum(pnls), 3),
        "mean_pnl_pct": round(sum(pnls) / n, 4),
        "median_pnl_pct": round(statistics.median(pnls), 4),
        "stdev_pct": round(statistics.pstdev(pnls), 4) if n > 1 else None,
        "profit_factor": pf(pnls),
        "gross_win_pct": round(sum(p for p in pnls if p > 0), 3),
        "gross_loss_pct": round(sum(p for p in pnls if p <= 0), 3),
        "ci95_block_bootstrap": boot_ci(pnls, block=block),
    }
    for k in (1, 3, 5):
        if n > k:
            out[f"mean_excl_top{k}"] = round(sum(s[k:]) / (n - k), 4)
        else:
            out[f"mean_excl_top{k}"] = None
    return out


def window_metrics(rows, key, lo, hi):
    sel = [r for r in rows if r.get(key) and lo <= parse(r[key]) <= hi]
    return metrics([r["pnl_pct"] for r in sel]), sel


# ── GEN3 보유지평 · MFE/MAE ──────────────────────────────────────────
def gen3_horizons(closed):
    """진입 봉(open=체결가) 이후 시간 기준 5/15/30/60/120분 수익률 + 120분 내 MFE/MAE.

    봉 결손이 있어도 위치(i+n)가 아니라 **시각(entry+h분)** 으로 찾는다.
    """
    import bisect
    c = conn(UP_DB)
    lo = "2026-11-18T00:00:00"
    hi = "2026-11-27T23:59:00"
    bars = {}
    q = ("select market, ts_kst, open, high, low, close, volume, trade_price from candles_1m "
         "where ts_kst between ? and ?")
    for r in c.execute(q, (lo, hi)):
        bars.setdefault(r["market"], []).append(
            (r["ts_kst"], r["open"], r["high"], r["low"], r["close"], r["volume"], r["trade_price"]))
    times = {}
    for k in bars:
        bars[k].sort()
        times[k] = [b[0] for b in bars[k]]

    horizons = [5, 15, 30, 60, 120]
    rows = []
    miss = 0
    for t in closed:
        e = (t.get("entry_ts") or "").replace("+09:00", "")
        if not e or t["symbol"] not in times:
            miss += 1
            continue
        arr, tsx = bars[t["symbol"]], times[t["symbol"]]
        i0 = bisect.bisect_left(tsx, e)
        if i0 >= len(arr) or tsx[i0] != e:
            miss += 1
            continue
        ent = t["entry_price"]
        e_dt = parse(e)
        rec = {"id": t["id"], "entry_ts": e, "pnl_pct": t["pnl_pct"], "symbol": t["symbol"],
               "entry_epoch": int(e_dt.timestamp())}
        # (entry, entry+120m] 구간 봉
        j = i0 + 1
        path = []
        while j < len(arr) and (parse(arr[j][0]) - e_dt) <= timedelta(minutes=120):
            path.append(arr[j])
            j += 1
        mfe = mae = 0.0
        for b in path:
            mfe = max(mfe, (b[2] / ent - 1) * 100)
            mae = min(mae, (b[3] / ent - 1) * 100)
        rec["mfe_pct"] = round(mfe, 3)
        rec["mae_pct"] = round(mae, 3)
        rec["n_bars_after"] = len(path)
        for h in horizons:
            target = e_dt + timedelta(minutes=h)
            k = bisect.bisect_right(tsx, target.strftime("%Y-%m-%dT%H:%M:%S")) - 1
            if k <= i0:
                # 목표 시각 봉이 없으면 h+3분 안의 첫 봉으로 대체(결손 허용, 늦으면 버린다)
                k2 = bisect.bisect_right(tsx, (target + timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M:%S")) - 1
                k = k2
            if k > i0:
                px = arr[k][4]
                rec[f"ret_{h}m_raw"] = round((px / ent - 1) * 100, 4)
                rec[f"ret_{h}m_net"] = round(((px * (1 - FEE) * (1 - SLIP)) /
                                              (ent * (1 + FEE) * (1 + SLIP)) - 1) * 100, 4)
            else:
                rec[f"ret_{h}m_raw"] = None
                rec[f"ret_{h}m_net"] = None
        rows.append(rec)
    hz = {}
    for h in horizons:
        pn = [r[f"ret_{h}m_net"] for r in rows if r.get(f"ret_{h}m_net") is not None]
        hz[f"{h}m"] = metrics(pn)
        for name, lo_t, hi_t in (("morning_1126_0900_1235", "2026-11-26T09:00:00+09:00", "2026-11-26T12:35:34+09:00"),
                                 ("later_1126_1235_1430", "2026-11-26T12:35:35+09:00", "2026-11-26T14:30:00+09:00")):
            sel = [r[f"ret_{h}m_net"] for r in rows
                   if r.get(f"ret_{h}m_net") is not None and lo_t <= r["entry_ts"] <= hi_t]
            if sel:
                hz.setdefault(f"{h}m_by_regime", {})[name] = metrics(sel)
    mfe_mae = {
        "n": len(rows),
        "mean_mfe_pct": round(statistics.mean(r["mfe_pct"] for r in rows), 3) if rows else None,
        "mean_mae_pct": round(statistics.mean(r["mae_pct"] for r in rows), 3) if rows else None,
        "median_mfe_pct": round(statistics.median(r["mfe_pct"] for r in rows), 3) if rows else None,
        "median_mae_pct": round(statistics.median(r["mae_pct"] for r in rows), 3) if rows else None,
        "mfe_ge_1pct_pct": round(100 * sum(1 for r in rows if r["mfe_pct"] >= 1) / len(rows), 2) if rows else None,
        "mfe_ge_2pct_pct": round(100 * sum(1 for r in rows if r["mfe_pct"] >= 2) / len(rows), 2) if rows else None,
        "mae_le_m1pct_pct": round(100 * sum(1 for r in rows if r["mae_pct"] <= -1) / len(rows), 2) if rows else None,
        "mae_le_m3pct_pct": round(100 * sum(1 for r in rows if r["mae_pct"] <= -3) / len(rows), 2) if rows else None,
        "path_le_100bars": sum(1 for r in rows if r["n_bars_after"] < 100),
        "missing_entry_bar": miss,
    }
    return rows, hz, mfe_mae


# ── 국면 ─────────────────────────────────────────────────────────────
def regime_15m(day="2026-11-26"):
    c = conn(UP_DB)
    q = ("select market, ts_kst, open, high, low, close, volume, trade_price from candles_1m "
         f"where ts_kst >= '{day}T00:00:00' and ts_kst <= '{day}T23:59:00'")
    per = {}
    for r in c.execute(q):
        per.setdefault(r["market"], []).append(
            (r["ts_kst"], r["open"], r["high"], r["low"], r["close"], r["volume"], r["trade_price"]))
    for k in per:
        per[k].sort()
    minutes = sorted({b[0] for arr in per.values() for b in arr})
    lo = minutes[0]
    hi = minutes[-1]
    start = parse(f"{day}T09:00:00+09:00")
    to = parse(f"{day}T14:30:00+09:00")

    def bucket(ts):
        dt = parse(ts.replace(" ", "T") + "+09:00" if "+" not in ts else ts)
        m = int((dt - start).total_seconds() // 900)
        return m

    # 종목별 15분 버킷 수익률·거래대금
    bk = {}
    for mkt, arr in per.items():
        for b in arr:
            ts, o, h, l, cl, v, tp = b
            dt = parse(ts if "+" in ts else ts + "+09:00")
            if dt < start or dt >= to:
                continue
            m = int((dt - start).total_seconds() // 900)
            d = bk.setdefault(m, {})
            rec = d.setdefault(mkt, {"first_open": o, "last_close": cl, "high": h, "low": l,
                                     "tv": 0.0, "cls": []})
            rec["last_close"] = cl
            rec["high"] = max(rec["high"], h)
            rec["low"] = min(rec["low"], l)
            # Upbit candles_1m.trade_price = 그 분 누적 거래대금(KRW). volume는 수량이라 곱하면 안 된다.
            rec["tv"] += (tp or 0)
            rec["cls"].append(cl)

    # 60분 전 종가(상대강도·가속도 기준)
    close_by = {mkt: {b[0]: b[4] for b in arr} for mkt, arr in per.items()}

    buckets = []
    prev_index = None
    for m in sorted(bk):
        syms = bk[m]
        rets = []
        wsum = 0.0
        wret = 0.0
        tv_sum = 0.0
        above60 = 0
        pos_sum = 0.0
        pos_n = 0
        for mkt, r in syms.items():
            if r["first_open"]:
                rr = (r["last_close"] / r["first_open"] - 1) * 100
                rets.append(rr)
                wsum += r["tv"]
                wret += rr * r["tv"]
            tv_sum += r["tv"]
            ts_start = (start + timedelta(minutes=15 * m)).strftime("%Y-%m-%dT%H:%M:%S")
            ts60 = (start + timedelta(minutes=15 * m - 60)).strftime("%Y-%m-%dT%H:%M:%S")
            c60 = close_by[mkt].get(ts60)
            if c60 and r["last_close"]:
                above60 += 1 if r["last_close"] > c60 else 0
            if r["high"] > r["low"]:
                pos_sum += (r["last_close"] - r["low"]) / (r["high"] - r["low"])
                pos_n += 1
        mean_ret = statistics.mean(rets) if rets else None
        disp = statistics.pstdev(rets) if len(rets) > 1 else None
        buckets.append({
            "bucket": m,
            "from": (start + timedelta(minutes=15 * m)).strftime("%H:%M"),
            "to": (start + timedelta(minutes=15 * m + 15)).strftime("%H:%M"),
            "n_symbols": len(syms),
            "mkt_mean_ret_pct": None if mean_ret is None else round(mean_ret, 4),
            "mkt_median_ret_pct": None if not rets else round(statistics.median(rets), 4),
            "xsec_dispersion_pct": None if disp is None else round(disp, 4),
            "turnover_krw": round(tv_sum, 0),
            "tv_weighted_ret_pct": round(wret / wsum, 4) if wsum else None,
            "share_above_60m_close_pct": round(100 * above60 / len(syms), 1) if syms else None,
            "mean_intrabar_pos": round(pos_sum / pos_n, 3) if pos_n else None,
        })
    # 가격 가속도: 15분 수익률의 차분(시장 평균)
    for i, b in enumerate(buckets):
        if i == 0:
            b["accel_pp"] = None
        else:
            p = buckets[i - 1]["mkt_mean_ret_pct"]
            b["accel_pp"] = None if (p is None or b["mkt_mean_ret_pct"] is None) else round(
                b["mkt_mean_ret_pct"] - p, 4)
    return buckets


def regime_summary(buckets, lo, hi):
    sel = [b for b in buckets if lo <= b["from"] < hi]
    def avg(k, w=None):
        vals = [b[k] for b in sel if b.get(k) is not None]
        return round(statistics.mean(vals), 4) if vals else None
    return {
        "buckets": f"{lo}~{hi}", "n_buckets": len(sel),
        "mean_bucket_ret_pct": avg("mkt_mean_ret_pct"),
        "mean_tv_weighted_ret_pct": avg("tv_weighted_ret_pct"),
        "sum_ret_pct": round(sum(b["mkt_mean_ret_pct"] for b in sel if b["mkt_mean_ret_pct"] is not None), 3),
        "mean_dispersion_pct": avg("xsec_dispersion_pct"),
        "turnover_krw_sum": round(sum(b["turnover_krw"] for b in sel), 0),
        "turnover_krw_per_15m": round(statistics.mean([b["turnover_krw"] for b in sel]), 0) if sel else None,
        "share_above_60m_close_pct": avg("share_above_60m_close_pct"),
        "mean_intrabar_pos": avg("mean_intrabar_pos"),
        "mean_accel_pp": avg("accel_pp"),
        "positive_buckets_pct": round(100 * sum(1 for b in sel if (b["mkt_mean_ret_pct"] or 0) > 0) / len(sel), 1) if sel else None,
    }


# ── 전략 지표 ────────────────────────────────────────────────────────
def strategy_tables(gen3_closed):
    now = datetime.now(KST)
    out = {}
    sets = {}
    sets["UP_GEN3"] = [{"pnl_pct": t["pnl_pct"], "settled_at": t.get("settled_at")} for t in gen3_closed]

    z = load_json(os.path.join(FORWARD_STATE, "forward_trades_zvol.json"))
    sets["UP_ZVOL"] = [{"pnl_pct": t["pnl_pct"], "settled_at": t.get("settled_at")}
                       for t in z["closed"] if t.get("pnl_pct") is not None]

    g16 = os.path.join(WS, "scheduled-actions", "🇺🇸-미국주식-패턴-분석", "state", "forward_trades_gen16.json")
    wave = os.path.join(WS, "scheduled-actions", "🇺🇸-미국주식-패턴-분석", "state", "forward_trades_wave.json")
    for name, p in (("US_GEN16", g16), ("US_WAVE", wave)):
        d = load_json(p)
        sets[name] = [{"pnl_pct": t["pnl_pct"], "settled_at": t.get("settled_at")}
                      for t in d["closed"] if t.get("pnl_pct") is not None]

    c = conn(P1P2_DB)
    p1, p2 = [], []
    for r in c.execute("select strategy_id, net_return, decision_at, maturity_status from ledger"):
        row = {"pnl_pct": r["net_return"], "settled_at": r["decision_at"],
               "maturity": r["maturity_status"]}
        (p1 if r["strategy_id"].startswith("P1") else p2).append(row)
    sets["UP_P1"] = p1
    sets["UP_P2"] = p2

    for name, rows in sets.items():
        pn = [r["pnl_pct"] for r in rows]
        m = metrics(pn, block=10 if len(pn) > 40 else max(2, len(pn) // 3 or 2))
        m["by_maturity"] = {
            "24h": metrics([r["pnl_pct"] for r in rows
                            if r.get("settled_at") and parse(r["settled_at"]) >= now - timedelta(hours=24)]),
            "72h": metrics([r["pnl_pct"] for r in rows
                            if r.get("settled_at") and parse(r["settled_at"]) >= now - timedelta(hours=72)]),
        }
        out[name] = m
    return out


def main():
    d, gen3 = load_gen3()
    horizon_rows, hz, mfe_mae = gen3_horizons(gen3)
    buckets = regime_15m()
    regime = {
        "buckets": buckets,
        "morning_0900_1235": regime_summary(buckets, "09:00", "12:35"),
        "later_1235_1430": regime_summary(buckets, "12:35", "14:30"),
        "morning_audit_1045_1235": regime_summary(buckets, "10:45", "12:35"),
        "all_0900_1430": regime_summary(buckets, "09:00", "14:30"),
    }
    strategies = strategy_tables(gen3)
    # GEN3 국면별 실제 손익
    g3rows = [{"pnl_pct": t["pnl_pct"], "settled_at": t.get("settled_at"),
               "entry_ts": t.get("entry_ts"), "symbol": t["symbol"], "id": t["id"],
               "exit_reason": t.get("exit_reason"), "mfe_pct": t.get("mfe_pct"),
               "mae_pct": t.get("mae_pct"), "recv_lag_sec": t.get("recv_lag_sec"),
               "entry_delay_sec": t.get("entry_delay_sec"), "ledger_label": t.get("ledger_label")}
              for t in gen3]
    today = [r for r in g3rows if r["entry_ts"] and r["entry_ts"].startswith("2026-11-26")]
    by_regime_today = {
        "morning_0900_1235": metrics([r["pnl_pct"] for r in today
                                      if "09:00" <= r["entry_ts"][11:16] < "12:35"]),
        "later_1235_1430": metrics([r["pnl_pct"] for r in today
                                    if "12:35" <= r["entry_ts"][11:16] < "14:30"]),
        "all_today": metrics([r["pnl_pct"] for r in today]),
    }
    # 날짜별 GEN3
    by_day = {}
    for r in g3rows:
        if r["entry_ts"]:
            by_day.setdefault(r["entry_ts"][:10], []).append(r["pnl_pct"])
    by_day = {k: metrics(v, block=10) for k, v in sorted(by_day.items())}
    # 지연·라벨별
    lag_groups = {}
    for r in g3rows:
        if r.get("recv_lag_sec") is None:
            continue
        k = "lag<=180" if r["recv_lag_sec"] <= 180 else ("lag181-600" if r["recv_lag_sec"] <= 600 else "lag>600")
        lag_groups.setdefault(k, []).append(r["pnl_pct"])
    lag_groups = {k: metrics(v, block=10) for k, v in sorted(lag_groups.items())}
    label_groups = {}
    for r in g3rows:
        label_groups.setdefault(str(r.get("ledger_label")), []).append(r["pnl_pct"])
    label_groups = {k: metrics(v, block=10) for k, v in label_groups.items()}

    out = {
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "cost_model": {"fee_per_side": FEE, "slip_per_side": SLIP,
                       "roundtrip_cost_pct": round(ROUND_TRIP * 100, 4)},
        "gen3_horizons": hz,
        "gen3_mfe_mae": mfe_mae,
        "regime": regime,
        "strategies": strategies,
        "gen3_by_regime_today": by_regime_today,
        "gen3_by_day": by_day,
        "gen3_by_recv_lag": lag_groups,
        "gen3_by_ledger_label": label_groups,
    }
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    json.dump(horizon_rows, open(os.path.join(os.path.dirname(OUT), "gen3_horizon_rows.json"), "w"),
              ensure_ascii=False)
    print(json.dumps({k: out[k] for k in ("gen3_horizons", "gen3_mfe_mae", "gen3_by_regime_today",
                                          "gen3_by_recv_lag", "gen3_by_ledger_label")},
                     ensure_ascii=False, indent=1)[:5000])
    print("--- strategies")
    print(json.dumps(out["strategies"], ensure_ascii=False, indent=1)[:4000])
    print("--- regime summary")
    print(json.dumps({k: v for k, v in regime.items() if k != "buckets"}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
