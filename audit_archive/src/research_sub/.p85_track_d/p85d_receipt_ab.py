#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — Layer2 A/B: 실제 수신 기준 포착률·5분류·손익."""
from __future__ import annotations

import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p85d_core as P  # noqa: E402
import p85d_ab as AB  # noqa: E402
import p85d_receipt as R  # noqa: E402

ART = P.ART
KST = P.KST


def gap_stats():
    """11-24 22:03 ~ 11-25 04:00 전면 공백 구간의 백필 실태."""
    import sqlite3
    import urllib.parse
    t0 = int(datetime(2026, 11, 24, 22, 3, tzinfo=KST).timestamp())
    t1 = int(datetime(2026, 11, 25, 4, 0, tzinfo=KST).timestamp())
    con = sqlite3.connect("file:" + urllib.parse.quote(R.DB) + "?mode=ro", uri=True)
    rows = con.execute(
        "SELECT b.ts_kst, r.received_at FROM candles_1m b LEFT JOIN bar_receipts r "
        "ON r.market=b.market AND r.bar_ts = strftime('%s', b.ts_kst, '-9 hours') "
        "WHERE b.ts_kst>=? AND b.ts_kst<?", ("2026-11-24T22:03:00", "2026-11-25T04:00:00")).fetchall()
    con.close()
    lat = []
    no_recv = 0
    for kst, ra in rows:
        ts = int(datetime.fromisoformat(kst).replace(tzinfo=KST).timestamp())
        if ra is None:
            no_recv += 1
        else:
            lat.append(ra - ts)
    a = np.array(lat) if lat else np.array([0])
    return dict(window_kst=["2026-11-24 22:03", "2026-11-25 04:00"], bars=len(rows),
                no_receipt=no_recv, p50=float(np.median(a)), p90=float(np.percentile(a, 90)),
                within300=float((a <= 300).mean()) if lat else None)


def outage_scan():
    rows = []
    for day in R.DAYS:
        r_, recv, day0 = R.load_sql(day, 1)
        if not r_:
            continue
        m = {}
        for x in r_:
            m.setdefault(x[0], np.zeros(1440, dtype=bool))[(x[1] - day0) // 60] = True
        tot = miss = 0
        act = 0
        cover = np.zeros(1440, dtype=np.int32)
        for sym, arr in m.items():
            cover += arr.astype(np.int32)
            idx = np.nonzero(arr)[0]
            if len(idx) < 10:
                continue
            act += 1
            first, last = idx[0], idx[-1]
            span = last - first + 1
            tot += span
            miss += span - len(idx)
        dead = np.nonzero(cover == 0)[0]
        # 연속 구간 병합
        iv = []
        if len(dead):
            st = dead[0]
            pv = dead[0]
            for x in dead[1:]:
                if x == pv + 1:
                    pv = x
                    continue
                iv.append((int(st), int(pv)))
                st = pv = x
            iv.append((int(st), int(pv)))
        iv = [(a, b) for a, b in iv if b - a + 1 >= 5]
        rows.append(dict(day=day, active_markets=act, span_minutes=int(tot),
                         missing_minutes=int(miss),
                         missing_pct=(miss / tot * 100) if tot else None,
                         illiquid_note="missing은 무거래(봉 없음) 포함 — 수집중단 아님",
                         global_dead_minutes=int(len(dead)),
                         global_dead_intervals=[(day, a, b, b - a + 1) for a, b in iv]))
    return rows


def main():
    t0 = time.time()
    ai = pq.read_table(os.path.join(ART, "l2_alerts.parquet")).to_pydict()
    ev = pq.read_table(os.path.join(ART, "l2_events.parquet")).to_pydict()
    con_markets = sorted(set(ai["market"]))
    r = R.load_sql(20261121, 1)[0]
    all_markets = sorted({x[0] for x in r} | set(con_markets))
    for d in R.DAYS[1:]:
        all_markets = sorted(set(all_markets) | {x[0] for x in R.load_sql(d, 1)[0]})
    mi = P.MarketIndex(all_markets)
    n = len(ai["market"])

    outs = {}
    by_day = defaultdict(list)
    for k in range(n):
        by_day[int(ai["day"][k])].append(k)
    for day, ks in sorted(by_day.items()):
        rows, recv, day0 = R.load_sql(day, 2)
        tab = pa.Table.from_pylist([dict(market=x[0], ts=x[1], open=x[2], high=x[3], low=x[4],
                                         close=x[5], tv=x[6], vol=0.0) for x in rows])
        mats = P.build_matrices(tab, mi, day0, 2880)
        C, H, HAS, O = mats["C"], mats["H"], mats["HAS"], mats["O"]
        RECV = np.zeros((len(mi), 2880), dtype=np.int64)
        for m, ts, ra in recv:
            i = mi.idx.get(m)
            if i is None:
                continue
            off = (ts - day0) // 60
            if 0 <= off < 2880:
                RECV[i, off] = ra if RECV[i, off] == 0 else min(RECV[i, off], ra)
        from numpy.lib.stride_tricks import sliding_window_view
        Hp = np.where(np.isfinite(H), H, -np.inf).astype(np.float64)
        swm = sliding_window_view(Hp, 121, axis=1).max(axis=2)
        for k in ks:
            i = mi.idx[ai["market"][k]]
            D = int(ai["dec_min"][k])
            D_ts = day0 + D * 60
            ent_idx, ent_px, reason = None, None, None
            for j in range(D, min(D + 5, 1440)):
                if HAS[i, j]:
                    ent_idx, ent_px = j, float(O[i, j])
                    break
            if ent_idx is None:
                outs[k] = dict(filled=0, reason="no_bar")
                continue
            recv_ok = int(RECV[i, ent_idx] > 0 and RECV[i, ent_idx] <= D_ts + 300)
            ex = min(ent_idx + 120, 2879)
            j = ex
            while j >= ent_idx and not HAS[i, j]:
                j -= 1
            exit_px = float(C[i, j])
            mfe = float(swm[i, ent_idx]) if np.isfinite(swm[i, ent_idx]) else None
            h60 = None
            outs[k] = dict(filled=1, reason="ok", entry_ts=int(day0 + ent_idx * 60),
                           entry_px=ent_px, exit_ts=int(day0 + j * 60), exit_px=exit_px,
                           net=(exit_px / ent_px - 1.0) * 100.0 - AB.COST,
                           mfe_pct=(mfe / ent_px - 1.0) * 100.0 if mfe else None,
                           recv_ok=recv_ok,
                           recv_delay=int(max(0, RECV[i, ent_idx] - D_ts)) if RECV[i, ent_idx] else None,
                           fp=0 if (mfe and mfe / ent_px - 1 >= 0.05) else 1)
        print(" outcomes", day, len(outs), f"{time.time()-t0:.0f}s", flush=True)

    events = []
    for k in range(len(ev["market"])):
        events.append(dict(market=ev["market"][k], e_ts=int(ev["e_ts"][k]), day=int(ev["day"][k]),
                           outage=int(ev["outage"][k]), delayed=int(ev["delayed"][k])))
    events.sort(key=lambda e: (e["market"], e["e_ts"]))

    rows = []
    for k in range(n):
        o = outs.get(k)
        rows.append(dict(id=k, source=ai["source"][k], market=ai["market"][k], day=int(ai["day"][k]),
                         signal_ts=int(ai["signal_ts"][k]), alert_ts=int(ai["alert_ts"][k]),
                         tv60=float(ai["tv60"][k]), price=float(ai["price"][k]),
                         filled=int((o or {}).get("filled", 0)), reason=(o or {}).get("reason")))
    gen3 = [x for x in rows if x["source"] == "GEN3"]
    merged = []
    seen = set()
    for x in sorted(rows, key=lambda y: (y["market"], y["alert_ts"], y["source"])):
        key = (x["market"], x["alert_ts"])
        if key in seen:
            continue
        seen.add(key)
        merged.append(x)
    arms = {"A_gen3": gen3, "B_gen3_cusum": merged,
            "D_cusum_only": [x for x in rows if x["source"] == "CUSUM"]}

    out = dict(generated_kst=datetime.now(KST).isoformat(), n_alerts=len(rows), n_events=len(events),
               arms={}, capture={}, miss_ladder_B={})
    sent_map = {}
    for name, ar in arms.items():
        sent, fills, gate = AB.simulate(ar, outs)
        sent_map[name] = sent
        nets = np.array([f["net"] for f in fills]) if fills else np.array([])
        pd = defaultdict(list)
        for f in fills:
            pd[int((f["entry_ts"] + 9 * 3600) // 86400)].append(f["net"])
        out["arms"][name] = dict(
            n_candidates=len(ar), n_sent=len(sent), n_fills=len(fills), gate=gate,
            mean_net=float(nets.mean()) if len(nets) else None,
            win_rate=float((nets > 0).mean()) if len(nets) else None,
            ci_day_block=AB.day_block_ci(pd, np.random.default_rng(7)) if pd else None,
            portfolio_return_pct=(AB.portfolio(fills) or {}).get("portfolio_return_pct") if fills else None,
            realized_mdd_pct=(AB.portfolio(fills) or {}).get("realized_mdd_pct") if fills else None,
            fill_rate=(len(fills) / len(sent)) if sent else None,
            per_day={str(k): dict(n=len(v), mean=float(np.mean(v))) for k, v in sorted(pd.items())})

    # 포착 사다리 (수집중단·수신지연 포함)
    for name in ("A_gen3", "B_gen3_cusum"):
        sent, fills, _ = AB.simulate(arms[name], outs)
        sent_ids = {(x["market"], x["alert_ts"]) for x in sent}
        by_sig = defaultdict(list)
        for x in arms[name]:
            by_sig[x["market"]].append(x)
        by_fill = defaultdict(list)
        for f in fills:
            by_fill[f["symbol"]].append(f)
        c = defaultdict(int)
        lead_sig, lead_send = [], []
        for e in events:
            hi = e["e_ts"]
            lo = hi - AB.LEAD_WIN if hasattr(AB, "LEAD_WIN") else hi - 7200
            lo = hi - 7200
            if e["outage"]:
                c["수집중단"] += 1
                continue
            sigs = [x for x in by_sig.get(e["market"], []) if lo <= x["signal_ts"] < hi]
            fl = [f for f in by_fill.get(e["market"], []) if lo <= f["entry_ts"] < hi]
            if e["delayed"] and not sigs:
                c["수신지연"] += 1
                continue
            if not sigs:
                late = [x for x in by_sig.get(e["market"], []) if hi <= x["signal_ts"] < hi + 3600]
                c["발송지연" if late else "탐지실패"] += 1
                continue
            sents = [x for x in sigs if (x["market"], x["alert_ts"]) in sent_ids]
            if not sents:
                c["예산탈락"] += 1
                continue
            if fl:
                c["포착"] += 1
                val = [f for f in fl if (f["mfe"] or -99) >= 5.0]
                if val:
                    f = max(val, key=lambda x: x["alert_ts"])
                    lead_sig.append((hi - f["signal_ts"]) / 60)
                    lead_send.append((hi - f["alert_ts"]) / 60)
            elif not any((outs.get(x["id"]) or {}).get("recv_ok") for x in sents):
                c["수신지연"] += 1
            else:
                c["체결불가"] += 1
        nn = len(events)
        out["capture"][name] = dict(total=nn, counts=c,
                                    rate={k: v / nn for k, v in c.items()},
                                    lead_sig_med=AB._med(lead_sig), lead_sig_p25=AB._pct(lead_sig, 25),
                                    lead_sig_p75=AB._pct(lead_sig, 75),
                                    lead_send_med=AB._med(lead_send),
                                    lead_send_p25=AB._pct(lead_send, 25),
                                    lead_send_p75=AB._pct(lead_send, 75), n_lead=len(lead_sig))
    # 체결 확인률(수신 기준)
    ro = [o for o in outs.values() if o.get("filled")]
    out["recv_confirm"] = dict(fills=len(ro), recv_ok=sum(o.get("recv_ok", 0) for o in ro),
                               rate=(sum(o.get("recv_ok", 0) for o in ro) / len(ro)) if ro else None,
                               recv_delay_med=AB._med([o["recv_delay"] for o in ro if o.get("recv_delay") is not None]))
    # 수집 중단 규모(활성 종목·분 기준)
    out["outage_scan"] = outage_scan()
    out["gap_stats"] = gap_stats()
    # 관측가능 분모
    obs = [e for e in events if not e["outage"]]
    out["observable_events"] = dict(total=len(events), observable=len(obs),
                                    outage=len(events) - len(obs),
                                    delayed=sum(e["delayed"] for e in obs))
    with open(os.path.join(ART, "l2_result.json"), "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=float)
    print("saved", f"{time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
