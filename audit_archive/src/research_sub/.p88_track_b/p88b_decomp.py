#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B — 3항 심화: 선정/진입/청산 효과 분리 + 국면 조건별 성과 (읽기 전용).

1) 진입 효과: 신호봉 종가(이상적 진입) 대비 실제 진입가 갭, 그리고 같은 120분 창에서
   "신호봉 종가 진입" 반사실 손익을 실제와 비교한다.
2) 선정 효과: 같은 분에 유동성 게이트(60분 거래대금 ≥ 1,000만원)를 통과한 전 종목의
   120분 순수익률 평균(=동일 후보 기준선)과 GEN3 선정분의 차이.
3) 청산 효과: 같은 진입에서 5/15/30/60/120분 고정청산, +1/+2% 익절, −1/−2% 손절 규칙을
   1분봉 경로로 재생해 비교한다(봉내 순서는 보수적으로 손절 먼저).
4) 국면 조건: 11-18~11-26 15분 버킷 국면지표(등가중 수익률·브레드스·거래대금·가속도)를
   GEN3 진입에 결합해 분위별 성과를 계산한다.
산출: research/.p88_track_b/decomposition.json
"""
from __future__ import annotations

import bisect
import json
import os
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
FORWARD_STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
OUT = os.path.join(WS, "research", ".p88_track_b", "decomposition.json")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
LIQ_MIN = 1e7


def parse(ts):
    if not ts:
        return None
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=KST)


def net(ent, px):
    return ((px * (1 - FEE) * (1 - SLIP)) / (ent * (1 + FEE) * (1 + SLIP)) - 1) * 100


def metrics(pnls):
    n = len(pnls)
    if not n:
        return {"n": 0}
    g = sum(p for p in pnls if p > 0)
    l = -sum(p for p in pnls if p <= 0)
    return {"n": n, "wins": sum(1 for p in pnls if p > 0),
            "win_rate_pct": round(100 * sum(1 for p in pnls if p > 0) / n, 2),
            "mean": round(sum(pnls) / n, 4), "sum": round(sum(pnls), 3),
            "pf": None if l == 0 else round(g / l, 4),
            "median": round(statistics.median(pnls), 4)}


def load_gen3():
    d = json.load(open(os.path.join(FORWARD_STATE, "forward_trades_gen3.json")))
    arch = {}
    for line in open(os.path.join(FORWARD_STATE, "forward_trades_closed_archive.jsonl")):
        line = line.strip()
        if line:
            o = json.loads(line)
            arch.setdefault(o["id"], o)
    allt = dict(arch)
    allt.update({t["id"]: t for t in d["closed"]})
    return [t for t in allt.values() if t.get("status") == "closed" and t.get("pnl_pct") is not None]


def load_bars(lo="2026-11-18T00:00:00", hi="2026-11-27T00:00:00"):
    c = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    c.row_factory = sqlite3.Row
    bars, tv60 = {}, {}
    q = ("select market, ts_kst, open, high, low, close, trade_price from candles_1m "
         "where ts_kst between ? and ? order by market, ts_kst")
    for r in c.execute(q, (lo, hi)):
        bars.setdefault(r["market"], []).append(
            (r["ts_kst"], r["open"], r["high"], r["low"], r["close"], r["trade_price"] or 0.0))
    times = {}
    for k in bars:
        times[k] = [b[0] for b in bars[k]]
    return bars, times


def entry_effects(trades, bars, times):
    rows = []
    for t in trades:
        e = (t.get("entry_ts") or "").replace("+09:00", "")
        sym = t["symbol"]
        if not e or sym not in times:
            continue
        tsx = times[sym]
        i0 = bisect.bisect_left(tsx, e)
        if i0 >= len(tsx) or tsx[i0] != e:
            continue
        arr = bars[sym]
        ent = t["entry_price"]
        sig_close = t.get("signal_bar_close")
        rec = {"id": t["id"], "entry_ts": e, "symbol": sym, "pnl_pct": t["pnl_pct"],
               "entry_price": ent, "signal_bar_close": sig_close}
        if sig_close:
            rec["entry_gap_pct"] = round((ent / sig_close - 1) * 100, 4)
            rec["cf_signal_close_pnl"] = round(net(sig_close, arr[i0][4]) - net(ent, arr[i0][4]) + t["pnl_pct"], 4) if False else None
        # 120분 창: 실제 청산과 같은 규칙(봉 종가)로 재계산
        e_dt = parse(e)
        path = []
        j = i0 + 1
        while j < len(arr) and (parse(arr[j][0]) - e_dt) <= timedelta(minutes=120):
            path.append(arr[j])
            j += 1
        if path:
            rec["close120"] = path[-1][4]
            rec["pnl120_actual_rule"] = round(net(ent, path[-1][4]), 4)
            if sig_close:
                rec["pnl120_signal_close"] = round(net(sig_close, path[-1][4]), 4)
            rec["pnl120_entry_open"] = rec["pnl120_actual_rule"]
        # 청산 규칙 변형
        for tp in (1.0, 2.0, 3.0):
            for sl in (1.0, 2.0):
                exitp, reason = None, None
                for b in path:
                    if (b[3] / ent - 1) * 100 <= -sl:  # 손절 먼저(보수적)
                        exitp, reason = ent * (1 - sl / 100), "SL"
                        break
                    if (b[2] / ent - 1) * 100 >= tp:
                        exitp, reason = ent * (1 + tp / 100), "TP"
                        break
                if exitp is None:
                    exitp = path[-1][4] if path else ent
                    reason = "timeout"
                rec[f"rule_tp{tp:g}_sl{sl:g}"] = round(net(ent, exitp), 4)
            # TP만(손절 없음, 120분 만기)
            exitp = None
            for b in path:
                if (b[2] / ent - 1) * 100 >= tp:
                    exitp = ent * (1 + tp / 100)
                    break
            rec[f"rule_tp{tp:g}_nosl"] = round(net(ent, exitp if exitp else (path[-1][4] if path else ent)), 4)
        # 고정 지평(시간 기준)
        for h in (5, 15, 30, 60):
            target = (e_dt + timedelta(minutes=h)).strftime("%Y-%m-%dT%H:%M:%S")
            k = bisect.bisect_right(tsx, target) - 1
            if k > i0:
                rec[f"rule_h{h}"] = round(net(ent, arr[k][4]), 4)
        rows.append(rec)
    return rows


def selection_baseline(trades, bars, times):
    """같은 분에 유동성 게이트를 통과한 전 종목의 120분 순수익률 평균."""
    # 분 단위 거래대금 60분 합을 위해 각 종목의 분별 누적합 준비
    out = []
    cache = {}
    for t in trades:
        e = t.get("entry_ts")
        if not e:
            continue
        e_dt = parse(e)
        key = e[:16]
        if key in cache:
            base = cache[key]
        else:
            rets = []
            for sym, tsx in times.items():
                i0 = bisect.bisect_left(tsx, e)
                if i0 >= len(tsx) or tsx[i0] != e or i0 < 60:
                    continue
                arr = bars[sym]
                tv = sum(b[5] for b in arr[i0 - 59:i0 + 1])
                if tv < LIQ_MIN:
                    continue
                j = i0
                while j < len(arr) and (parse(arr[j][0]) - e_dt) <= timedelta(minutes=120):
                    j += 1
                if j - 1 <= i0:
                    continue
                rets.append(net(arr[i0][1], arr[j - 1][4]))  # 동일 규칙: 다음 분 시가 진입
            base = {"n_candidates": len(rets),
                    "mean": round(statistics.mean(rets), 4) if rets else None,
                    "median": round(statistics.median(rets), 4) if rets else None,
                    "ret_basis": "entry=bar open at signal minute, exit=close 120m later, 동일 비용"}
            cache[key] = base
        if base.get("mean") is not None:
            out.append({"id": t["id"], "entry_ts": e, "pnl_pct": t["pnl_pct"],
                        "baseline_mean": base["mean"], "n_candidates": base["n_candidates"]})
    return out


def regime_features(bars, times, days):
    """15분 버킷 국면지표(등가중 수익률·브레드스·거래대금·가속도)를 (day, bucket)으로."""
    feats = {}
    for day in days:
        start = parse(f"{day}T00:00:00+09:00")
        end = parse(f"{day}T23:59:59+09:00")
        bucket = {}
        for sym, arr in bars.items():
            close_by = times[sym]
            for i, b in enumerate(arr):
                ts = b[0]
                if not ts.startswith(day):
                    continue
                dt = parse(ts)
                if dt < start or dt >= end:
                    continue
                m = int((dt - start).total_seconds() // 900)
                d = bucket.setdefault(m, {})
                rec = d.setdefault(sym, {"open": b[1], "close": b[4], "high": b[2], "low": b[3], "tv": 0.0})
                rec["close"] = b[4]
                rec["high"] = max(rec["high"], b[2])
                rec["low"] = min(rec["low"], b[3])
                rec["tv"] += b[5]
        prev = None
        for m in sorted(bucket):
            syms = bucket[m]
            rets, tvs, above, pos = [], 0.0, 0, []
            bstart = start + timedelta(minutes=15 * m)
            for sym, r in syms.items():
                if r["open"]:
                    rets.append((r["close"] / r["open"] - 1) * 100)
                tvs += r["tv"]
                if r["high"] > r["low"]:
                    pos.append((r["close"] - r["low"]) / (r["high"] - r["low"]))
                tsx = times[sym]
                t60 = (bstart - timedelta(minutes=60)).strftime("%Y-%m-%dT%H:%M:%S")
                k = bisect.bisect_right(tsx, t60) - 1
                if k >= 0 and r["close"]:
                    above += 1 if r["close"] > bars[sym][k][4] else 0
            mean_ret = statistics.mean(rets) if rets else None
            f = {
                "n": len(syms),
                "ew_ret_pct": None if mean_ret is None else round(mean_ret, 4),
                "median_ret_pct": None if not rets else round(statistics.median(rets), 4),
                "dispersion_pct": None if len(rets) < 2 else round(statistics.pstdev(rets), 4),
                "turnover_krw": round(tvs, 0),
                "breadth_above60_pct": round(100 * above / len(syms), 1) if syms else None,
                "intrabar_pos": round(statistics.mean(pos), 3) if pos else None,
                "accel_pp": None if (prev is None or mean_ret is None) else round(mean_ret - prev, 4),
            }
            feats[f"{day}T{bstart.strftime('%H:%M')}"] = f
            prev = mean_ret
    return feats


def quintile_table(pairs, key, label):
    """(feature, pnl) 쌍을 5분위로 나눠 성과 표."""
    pairs = [(f, p) for f, p in pairs if f is not None]
    if len(pairs) < 25:
        return {"n": len(pairs), "note": "표본 부족"}
    pairs.sort()
    n = len(pairs)
    out = {}
    for q in range(5):
        seg = pairs[q * n // 5:(q + 1) * n // 5]
        pn = [p for _, p in seg]
        out[f"q{q+1}"] = {**metrics(pn), "feature_lo": round(seg[0][0], 4), "feature_hi": round(seg[-1][0], 4)}
    return {"feature": label, "n": n, "quintiles": out}


def main():
    trades = load_gen3()
    bars, times = load_bars()
    rows = entry_effects(trades, bars, times)
    sel = selection_baseline(trades, bars, times)

    # 진입 효과
    gaps = [r["entry_gap_pct"] for r in rows if r.get("entry_gap_pct") is not None]
    entry_effect = {
        "n": len(gaps),
        "mean_entry_gap_pct": round(statistics.mean(gaps), 4),
        "median_entry_gap_pct": round(statistics.median(gaps), 4),
        "share_gap_gt_0_pct": round(100 * sum(1 for g in gaps if g > 0) / len(gaps), 2),
        "share_gap_gt_0.5_pct": round(100 * sum(1 for g in gaps if g > 0.5) / len(gaps), 2),
        "mean_pnl_actual": round(statistics.mean([r["pnl_pct"] for r in rows]), 4),
        "mean_pnl120_signal_close": round(statistics.mean(
            [r["pnl120_signal_close"] for r in rows if r.get("pnl120_signal_close") is not None]), 4),
        "mean_pnl120_entry_open": round(statistics.mean(
            [r["pnl120_actual_rule"] for r in rows if r.get("pnl120_actual_rule") is not None]), 4),
        "lost_by_entry_gap_pct": round(statistics.mean(
            [r["pnl120_actual_rule"] - r["pnl120_signal_close"] for r in rows
             if r.get("pnl120_actual_rule") is not None and r.get("pnl120_signal_close") is not None]), 4),
    }
    # 같은 시간대(11-26 오전/오후) 진입 효과
    for name, lo, hi in (("morning_1126", "2026-11-26T09:00", "2026-11-26T12:35"),
                         ("later_1126", "2026-11-26T12:35", "2026-11-26T14:30")):
        sel_rows = [r for r in rows if r["entry_ts"][:16] >= lo and r["entry_ts"][:16] < hi]
        if sel_rows:
            entry_effect[name] = {
                "n": len(sel_rows),
                "mean_entry_gap_pct": round(statistics.mean(
                    [r["entry_gap_pct"] for r in sel_rows if r.get("entry_gap_pct") is not None]), 4),
                "mean_pnl": round(statistics.mean([r["pnl_pct"] for r in sel_rows]), 4),
            }

    # 선정 효과
    diffs = [o["pnl_pct"] - o["baseline_mean"] for o in sel]
    selection = {
        "n": len(sel),
        "mean_gen3_pnl": round(statistics.mean([o["pnl_pct"] for o in sel]), 4) if sel else None,
        "mean_baseline_pnl": round(statistics.mean([o["baseline_mean"] for o in sel]), 4) if sel else None,
        "selection_effect_pp": round(statistics.mean(diffs), 4) if diffs else None,
        "median_candidates_per_round": statistics.median([o["n_candidates"] for o in sel]) if sel else None,
        "share_gen3_better_pct": round(100 * sum(1 for d in diffs if d > 0) / len(diffs), 2) if diffs else None,
        "rows": sel,
    }

    # 청산 효과
    exit_rules = {}
    keys = [k for k in rows[0].keys() if k.startswith("rule_")] if rows else []
    for k in sorted(keys):
        pn = [r[k] for r in rows if r.get(k) is not None]
        exit_rules[k] = metrics(pn)
    base = metrics([r["pnl_pct"] for r in rows])
    exit_effect = {"n": len(rows), "actual_120min": base, "variants": exit_rules}

    # 국면 특징 + 분위
    days = sorted({t["entry_ts"][:10] for t in trades if t.get("entry_ts")})
    days = [d for d in days if "2026-11-18" <= d <= "2026-11-26"]
    feats = regime_features(bars, times, days)
    pairs = {k: [] for k in ("ew_ret_pct", "breadth_above60_pct", "accel_pp",
                             "dispersion_pct", "turnover_krw", "intrabar_pos")}
    joined = 0
    for t in trades:
        e = t.get("entry_ts")
        if not e:
            continue
        dt = parse(e)
        base_dt = dt.replace(hour=0, minute=0, second=0, microsecond=0)
        m = int((dt - base_dt).total_seconds() // 900)
        key = f"{e[:10]}T{(base_dt+timedelta(minutes=15*m)).strftime('%H:%M')}"
        f = feats.get(key)
        if not f:
            continue
        joined += 1
        for k in pairs:
            pairs[k].append((f.get(k), t["pnl_pct"]))
    quint = {k: quintile_table(v, k, k) for k, v in pairs.items()}
    # 조건 필터 예시(탐색적, 사전등록 아님)
    cond = []
    for key, f in feats.items():
        pass
    cond_rows = []
    for t in trades:
        e = t.get("entry_ts")
        if not e:
            continue
        dt = parse(e)
        base_dt = dt.replace(hour=0, minute=0, second=0, microsecond=0)
        m = int((dt - base_dt).total_seconds() // 900)
        key = f"{e[:10]}T{(base_dt+timedelta(minutes=15*m)).strftime('%H:%M')}"
        f = feats.get(key)
        if f:
            cond_rows.append((f, t["pnl_pct"]))
    json.dump(feats, open(os.path.join(os.path.dirname(OUT), "regime_feats.json"), "w"),
              ensure_ascii=False)
    filters = {}
    for name, fn in {
        "breadth_ge30_and_accel_ge0": lambda f: (f.get("breadth_above60_pct") or 0) >= 30 and (f.get("accel_pp") or 0) >= 0,
        "breadth_ge30": lambda f: (f.get("breadth_above60_pct") or 0) >= 30,
        "breadth_lt20": lambda f: (f.get("breadth_above60_pct") or 100) < 20,
        "accel_lt_m0.05": lambda f: (f.get("accel_pp") if f.get("accel_pp") is not None else 0) < -0.05,
        "ew_ret_lt0": lambda f: (f.get("ew_ret_pct") if f.get("ew_ret_pct") is not None else 0) < 0,
        "intrabar_pos_lt0.35": lambda f: (f.get("intrabar_pos") or 1) < 0.35,
        "P_breadth_lt45": lambda f: (f.get("breadth_above60_pct") or 0) < 45,
        "P_breadth_lt45_and_accel_gt_m0.18": lambda f: ((f.get("breadth_above60_pct") or 0) < 45
                                                       and (f.get("accel_pp") if f.get("accel_pp") is not None else 0) > -0.18),
        "P_breadth_lt45_and_accel_gt_m0.18_and_disp_lt0.85": lambda f: ((f.get("breadth_above60_pct") or 0) < 45
                                                                       and (f.get("accel_pp") if f.get("accel_pp") is not None else 0) > -0.18
                                                                       and (f.get("dispersion_pct") or 0) < 0.85),
    }.items():
        sel_p = [p for f, p in cond_rows if fn(f)]
        filters[name] = metrics(sel_p)
    filters["_all"] = metrics([p for _, p in cond_rows])

    out = {
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "entry_effect": entry_effect,
        "selection_effect": selection,
        "exit_effect": exit_effect,
        "regime_quintiles": quint,
        "regime_condition_filters": filters,
        "joined_trades": joined,
        "days": days,
    }
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    show = {k: out[k] for k in ("entry_effect", "selection_effect", "regime_condition_filters")}
    show["exit_effect_actual"] = base
    show["exit_variants"] = {k: v for k, v in sorted(
        exit_rules.items(), key=lambda kv: -(kv[1].get("mean") or -9))[:10]}
    print(json.dumps(show, ensure_ascii=False, indent=1)[:6000])


if __name__ == "__main__":
    main()
