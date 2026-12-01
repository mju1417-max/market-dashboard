#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — GEN3 vs GEN3+CUSUM A/B 시뮬레이터 (Layer1: 공식 90일, 완전데이터 가정).

산출: artifacts/ab_result.json, artifacts/ab_fills.parquet, artifacts/ab_events_capture.parquet
"""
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
from numpy.lib.stride_tricks import sliding_window_view

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p85d_core as P  # noqa: E402

ROOT = P.ROOT
ART = P.ART
KST = P.KST

BUDGET = 15
SLOTS = 3
COOLDOWN = 1800
HOLD_MIN = 120
VALID_MIN = 5
GAP_MAX = 0.02
COST = 0.20
COST_STRESS = 0.63248
SEND_DELAY = 20
FP_HORIZON = 60


TAG = os.environ.get("P85_TAG", "")


def load_alerts():
    t = pq.read_table(os.path.join(ART, f"up_alerts{TAG}.parquet")).to_pydict()
    return t


def day_matrix(day):
    tab = P.load_range(day, 2)
    if tab is None:
        return None
    day0 = int(datetime.strptime(str(day), "%Y%m%d").replace(tzinfo=KST).timestamp())
    markets = sorted(set(tab.column("market").to_pylist()))
    return tab, day0, markets


def compute_outcomes(alert_ids, ai, day, all_markets):
    """알림별 진입·청산·MFE·오탐 지표. Layer1(완전데이터) 기준."""
    tab = P.load_range(day, 2)
    if tab is None:
        return []
    day0 = int(datetime.strptime(str(day), "%Y%m%d").replace(tzinfo=KST).timestamp())
    mi = P.MarketIndex(all_markets)
    mats = P.build_matrices(tab, mi, day0, 2880)
    C, H, TV, HAS, O = mats["C"], mats["H"], mats["TV"], mats["HAS"], mats["O"]
    Hp = np.where(np.isfinite(H), H, -np.inf).astype(np.float64)
    # MFE(120분) 와 60분 고가 (알림 이후)
    sw120 = sliding_window_view(Hp, HOLD_MIN + 1, axis=1).max(axis=2)   # [D, D+120]
    sw60 = sliding_window_view(Hp[:, 1:], FP_HORIZON, axis=1).max(axis=2)  # (D, D+60]
    out = []
    for k, r in enumerate(alert_ids):
        i = mi.idx[ai["market"][k]]
        D = int(ai["dec_min"][k])
        ref_px = float(ai["price"][k])
        # 진입: D부터 최대 5분 내 첫 관측봉 시가
        ent_idx, ent_px = None, None
        for j in range(D, min(D + VALID_MIN, 1440)):
            if HAS[i, j]:
                ent_idx = j
                ent_px = float(O[i, j])
                break
        if ent_idx is None:
            out.append(dict(id=alert_ids[k], filled=0, reason="no_bar"))
            continue
        gap = ent_px / ref_px - 1.0 if ref_px > 0 else 9.9
        if abs(gap) > GAP_MAX:
            out.append(dict(id=alert_ids[k], filled=0, reason="gap", entry_px=ent_px, gap=gap))
            continue
        ex_idx = min(ent_idx + HOLD_MIN, 2879)
        # 청산: ex_idx 이하 마지막 관측봉 종가
        j = ex_idx
        while j >= ent_idx and not HAS[i, j]:
            j -= 1
        if j < ent_idx:
            out.append(dict(id=alert_ids[k], filled=0, reason="no_exit"))
            continue
        exit_px = float(C[i, j])
        mfe = float(sw120[i, ent_idx]) if np.isfinite(sw120[i, ent_idx]) else None
        h60 = float(sw60[i, D]) if D < sw60.shape[1] else np.nan
        fp = 0
        if np.isfinite(h60) and ref_px > 0:
            fp = 0 if (h60 / ref_px - 1.0) >= 0.05 else 1
        t5 = None
        if mfe is not None and ent_px > 0:
            win = Hp[i, ent_idx:ent_idx + HOLD_MIN + 1]
            hit = np.nonzero(win >= ent_px * 1.05)[0]
            t5 = int(hit[0]) if len(hit) else None
        net = (exit_px / ent_px - 1.0) * 100.0 - COST
        out.append(dict(id=alert_ids[k], filled=1, reason="ok", entry_idx=int(ent_idx),
                        entry_ts=int(day0 + ent_idx * 60), entry_px=ent_px,
                        exit_ts=int(day0 + j * 60), exit_px=exit_px, net=net,
                        mfe_pct=(mfe / ent_px - 1.0) * 100.0 if mfe and ent_px > 0 else None,
                        t5_min=t5, fp=fp, gap=gap))
    return out


def day_block_ci(vals_by_day, rng, n=2000):
    days = [d for d, v in vals_by_day.items() if len(v)]
    if len(days) < 2:
        return None
    means = []
    for _ in range(n):
        pick = rng.choice(days, size=len(days), replace=True)
        allv = np.concatenate([np.asarray(vals_by_day[d]) for d in pick])
        if len(allv):
            means.append(allv.mean())
    if not means:
        return None
    return [float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))]


def simulate(arm_rows, out_by_id, slot=SLOTS, cooldown=COOLDOWN, budget=BUDGET, cost_shift=0.0,
             per_source=None):
    """순차 선정 → 발송 게이트(일일 예산·3슬롯·30분 쿨다운) → 체결(갭/봉 없음).

    발송 시점 게이트: 실제 운영에서 "지금 못 잡을 알림은 보내지 않는다"를 모형화한다
    (두 팔에 목같이 적용). 비용은 체결 후 순손익에 포함된다.
    """
    by_day = defaultdict(list)
    for r in arm_rows:
        by_day[r["day"]].append(r)
    sent, fills = [], []
    gate = dict(slot=0, cooldown=0, budget=0, unfilled=0)
    open_until = []
    last_sym = {}
    for day in sorted(by_day):
        rows = sorted(by_day[day], key=lambda r: (r["alert_ts"], -r["tv60"], r["market"]))
        n_sent = defaultdict(int)
        for r in rows:
            skey = r["source"] if per_source else "_all"
            cap = budget if per_source is None else per_source.get(r["source"], 0)
            if n_sent[skey] >= cap:
                gate["budget"] += 1
                continue
            o = out_by_id.get(r["id"])
            ent = o.get("entry_ts") if o and o.get("filled") else (r["alert_ts"] + 60)
            open_until = [x for x in open_until if x > ent]
            if r["market"] in last_sym and ent - last_sym[r["market"]] < cooldown:
                gate["cooldown"] += 1
                continue
            if len(open_until) >= slot:
                gate["slot"] += 1
                continue
            n_sent[skey] += 1
            sent.append(r)
            if not (o and o.get("filled")):
                gate["unfilled"] += 1
                continue
            ext = o["exit_ts"]
            open_until.append(ext)
            last_sym[r["market"]] = ent
            fills.append(dict(symbol=r["market"], entry_ts=ent, exit_ts=ext,
                              net=o["net"] + cost_shift, score=r["tv60"],
                              entry_px=o["entry_px"], mfe=o["mfe_pct"], fp=o["fp"],
                              alert_ts=r["alert_ts"], signal_ts=r["signal_ts"],
                              source=r["source"], day=day))
    return sent, fills, gate


def portfolio(fills):
    sys.path.insert(0, os.path.join(ROOT, ".p79_track_c"))
    from p79c_portfolio import portfolio_fixed
    tr = [dict(symbol=f["symbol"], entry_ts=f["entry_ts"], exit_ts=f["exit_ts"],
               net=f["net"], score=f["score"], entry_px=f["entry_px"]) for f in fills]
    return portfolio_fixed(tr, "net", slots=SLOTS, cooldown=0, daily_cap=None)


def main():
    t0 = time.time()
    rng = np.random.default_rng(20261125)
    ai = load_alerts()
    n = len(ai["market"])
    print("alerts", n, flush=True)
    all_markets = sorted({m for p in os.listdir(P.UP_KST) if p.startswith("kst_day=") for m in
                          pq.read_table(os.path.join(P.UP_KST, p), columns=["market"]).column("market").to_pylist()})
    ai["markets"] = all_markets
    for k in ("source", "market"):
        pass
    # id 부여 + 일자별 그룹
    ai["id"] = list(range(n))
    by_day = defaultdict(list)
    for k in range(n):
        by_day[int(ai["day"][k])].append(k)

    outs = {}
    for di, (day, ks) in enumerate(sorted(by_day.items())):
        res = compute_outcomes(ks, dict(market=[ai["market"][k] for k in ks],
                                        dec_min=[ai["dec_min"][k] for k in ks],
                                        price=[ai["price"][k] for k in ks],
                                        markets=ai["markets"]), day, all_markets)
        for r in res:
            outs[r["id"]] = r
        if di % 20 == 0:
            print(" outcomes", day, len(outs), f"{time.time()-t0:.0f}s", flush=True)

    # 이벤트
    ev = pq.read_table(os.path.join(ART, f"up_events{TAG}.parquet")).to_pydict()
    events = [dict(market=ev["market"][k], e_ts=int(ev["e_ts"][k]), day=int(ev["day"][k]),
                   rise=float(ev["rise"][k]), ret60=float(ev["ret60"][k]), tv60=float(ev["tv60"][k]))
              for k in range(len(ev["market"]))]
    events.sort(key=lambda e: (e["market"], e["e_ts"]))
    print("events", len(events), flush=True)

    # 팔 구성
    rows = []
    for k in range(n):
        o = outs.get(k)
        if o is None:
            continue
        rows.append(dict(id=k, source=ai["source"][k], market=ai["market"][k], day=int(ai["day"][k]),
                         signal_ts=int(ai["signal_ts"][k]), alert_ts=int(ai["alert_ts"][k]),
                         tv60=float(ai["tv60"][k]), price=float(ai["price"][k]),
                         filled=int(o.get("filled", 0)), reason=o.get("reason")))
    gen3 = [r for r in rows if r["source"] == "GEN3"]
    cusum = [r for r in rows if r["source"] == "CUSUM"]
    # B: 같은 결정에 두 소스가 겹치면 하나로
    seen = {}
    merged = []
    for r in sorted(rows, key=lambda x: (x["market"], x["alert_ts"], x["source"])):
        key = (r["market"], r["alert_ts"])
        if key in seen:
            continue
        seen[key] = 1
        merged.append(r)

    arms = {
        "A_gen3": gen3,
        "B_gen3_cusum": merged,
        "D_cusum_only": cusum,
    }
    ARM_KW = {"A_gen3": {}, "B_gen3_cusum": {}, "D_cusum_only": {}}
    ARMS_ADD = {"B_add_gen3+cusum": rows}

    # 폴드: 사용가능 일자(사전 5일 워밍업 제외)를 3등분
    days = sorted({r["day"] for r in rows})
    fdays = days[5:]
    f1 = fdays[: len(fdays) // 3]
    f2 = fdays[len(fdays) // 3: 2 * len(fdays) // 3]
    f3 = fdays[2 * len(fdays) // 3:]
    folds = {"F1": set(f1), "F2": set(f2), "F3": set(f3), "ALL": set(fdays)}

    result = dict(generated_kst=datetime.now(KST).isoformat(), n_alerts_total=n,
                  n_events=len(events), folds={k: [min(v), max(v), len(v)] if v else None for k, v in folds.items()},
                  arms={})

    def eval_arm(name, arm_rows_all, kw):
        arm_rows = [r for r in arm_rows_all if r["day"] in folds["ALL"]]
        sent, fills, skipped = simulate(arm_rows, outs, **kw)
        nets = np.array([f["net"] for f in fills]) if fills else np.array([])
        pf = portfolio(fills) if fills else {}
        per_day = defaultdict(list)
        for f in fills:
            d = int((f["entry_ts"] + 9 * 3600) // 86400)
            per_day[d].append(f["net"])
        ci = day_block_ci(per_day, rng) if per_day else None
        fpc = sum(f["fp"] for f in fills)
        arm_res = dict(
            n_candidates=len(arm_rows), n_sent=len(sent), n_fills=len(fills),
            gate=skipped,
            mean_net=float(nets.mean()) if len(nets) else None,
            median_net=float(np.median(nets)) if len(nets) else None,
            sum_net=float(nets.sum()) if len(nets) else None,
            win_rate=float((nets > 0).mean()) if len(nets) else None,
            ci_day_block=ci,
            ci_trade=[float(nets.mean() - 1.96 * nets.std(ddof=1) / np.sqrt(len(nets))),
                      float(nets.mean() + 1.96 * nets.std(ddof=1) / np.sqrt(len(nets)))] if len(nets) > 2 else None,
            portfolio_return_pct=pf.get("portfolio_return_pct"),
            realized_mdd_pct=pf.get("realized_mdd_pct"),
            per_day={str(k): dict(n=len(v), mean=float(np.mean(v)), sum=float(np.sum(v))) for k, v in sorted(per_day.items())},
            fp_fills=fpc, fp_rate=(fpc / len(fills)) if fills else None,
            n_days=len(per_day),
        )
        # 폴드별
        arm_res["by_fold"] = {}
        for fk in ("F1", "F2", "F3"):
            sub = [r for r in arm_rows_all if r["day"] in folds[fk]]
            s2, fl2, sk2 = simulate(sub, outs, **kw)
            nn = np.array([x["net"] for x in fl2]) if fl2 else np.array([])
            pd2 = defaultdict(list)
            for x in fl2:
                pd2[int((x["entry_ts"] + 9 * 3600) // 86400)].append(x["net"])
            arm_res["by_fold"][fk] = dict(
                n_sent=len(s2), n_fills=len(fl2),
                mean_net=float(nn.mean()) if len(nn) else None,
                ci_day_block=day_block_ci(pd2, rng) if pd2 else None,
                win_rate=float((nn > 0).mean()) if len(nn) else None,
                portfolio_return_pct=(portfolio(fl2) or {}).get("portfolio_return_pct") if fl2 else None,
                realized_mdd_pct=(portfolio(fl2) or {}).get("realized_mdd_pct") if fl2 else None)
        result["arms"][name] = arm_res
        print(name, "sent", len(sent), "fills", len(fills), "mean", arm_res["mean_net"], flush=True)

    for name, arm_rows_all in arms.items():
        eval_arm(name, arm_rows_all, ARM_KW.get(name, {}))
    for name, arm_rows_all in ARMS_ADD.items():
        eval_arm(name, arm_rows_all, {"per_source": {"GEN3": BUDGET, "CUSUM": BUDGET}})
    # 비용 스트레스(0.63248%) — A/B 비교
    for name in ("A_gen3", "B_gen3_cusum"):
        s0, f0, _ = simulate([r for r in arms[name] if r["day"] in folds["ALL"]], outs,
                             cost_shift=-(COST_STRESS - COST))
        nn = np.array([x["net"] for x in f0])
        result["arms"].setdefault("_cost_stress", {})[name] = dict(
            n_fills=len(f0), mean_net=float(nn.mean()) if len(nn) else None,
            portfolio_return_pct=(portfolio(f0) or {}).get("portfolio_return_pct") if f0 else None)

    # ── 사건 포착 사다리 (팔별 단계 분리) ───────────────────────────
    LEAD_WIN = 120 * 60

    def capture_funnel(name, arm_rows_all):
        arm_rows = [r for r in arm_rows_all if r["day"] in folds["ALL"]]
        sent, fills, _ = simulate(arm_rows, outs)
        sent_ids = {(r["market"], r["alert_ts"]) for r in sent}
        by_sig = defaultdict(list)
        for r in arm_rows:
            by_sig[r["market"]].append(r)
        by_fill = defaultdict(list)
        for f in fills:
            by_fill[f["symbol"]].append(f)
        cnt = defaultdict(int)
        lead_sig, lead_send = [], []
        for e in events:
            if e["day"] not in folds["ALL"]:
                continue
            lo, hi = e["e_ts"] - LEAD_WIN, e["e_ts"]
            sigs = [r for r in by_sig.get(e["market"], []) if lo <= r["signal_ts"] < hi]
            sents = [r for r in sigs if (r["market"], r["alert_ts"]) in sent_ids]
            fl = [f for f in by_fill.get(e["market"], []) if lo <= f["entry_ts"] < hi]
            val = [f for f in fl if (f["mfe"] or -99) >= 5.0]
            hold = [f for f in fl if f["entry_ts"] < hi <= f["exit_ts"]]
            cnt["signal"] += bool(sigs)
            cnt["sent"] += bool(sents)
            cnt["filled"] += bool(fl)
            cnt["valid"] += bool(val)
            cnt["hold"] += bool(hold)
            if val:
                f = max(val, key=lambda x: x["alert_ts"])
                lead_sig.append((hi - f["signal_ts"]) / 60.0)
                lead_send.append((hi - f["alert_ts"]) / 60.0)
        nn = sum(1 for e in events if e["day"] in folds["ALL"])
        return dict(n_events=nn, signal=cnt["signal"], sent=cnt["sent"], filled=cnt["filled"],
                    valid=cnt["valid"], hold=cnt["hold"],
                    signal_rate=cnt["signal"] / nn, sent_rate=cnt["sent"] / nn,
                    fill_rate_ev=cnt["filled"] / nn, valid_rate=cnt["valid"] / nn,
                    hold_rate=cnt["hold"] / nn,
                    lead_sig_med=_med(lead_sig), lead_sig_p25=_pct(lead_sig, 25),
                    lead_sig_p75=_pct(lead_sig, 75),
                    lead_send_med=_med(lead_send), lead_send_p25=_pct(lead_send, 25),
                    lead_send_p75=_pct(lead_send, 75), n_lead=len(lead_sig)), \
            sorted(f"{e['market']}@{e['e_ts']}" for e in events if e["day"] in folds["ALL"]
                   and any((f["mfe"] or -99) >= 5.0 and f["entry_ts"] < e["e_ts"] <= f["entry_ts"] + LEAD_WIN
                           for f in by_fill.get(e["market"], [])))

    result["capture"] = {}
    cap_sets = {}
    for name in ("A_gen3", "B_gen3_cusum", "D_cusum_only"):
        r, st = capture_funnel(name, arms[name])
        result["capture"][name] = r
        cap_sets[name] = set(st)
    sa, sb = cap_sets["A_gen3"], cap_sets["B_gen3_cusum"]
    result["additional_capture"] = dict(b_only=len(sb - sa), a_only=len(sa - sb),
                                        b_only_ids=sorted(sb - sa)[:300],
                                        a_only_ids=sorted(sa - sb)[:300])

    # ── 미포착 사다리 (팔 B 기준, 5분류 + 예산/슬롯) ─────────────────
    armB = [r for r in arms["B_gen3_cusum"] if r["day"] in folds["ALL"]]
    sentB, fillsB, _ = simulate(armB, outs)
    sent_ids = {(r["market"], r["alert_ts"]) for r in sentB}
    fill_keys = {(f["symbol"], f["alert_ts"]) for f in fillsB}
    by_sigB = defaultdict(list)
    for r in armB:
        by_sigB[r["market"]].append(r)
    ladder = dict(수집중단=0, 수신지연=0, 탐지실패=0, 발송지연=0, 예산탈락=0, 슬롯탈락=0,
                  체결불가=0, 포착=0)
    for e in events:
        if e["day"] not in folds["ALL"]:
            continue
        hi = e["e_ts"]
        lo = hi - LEAD_WIN
        fl = [f for f in fillsB if f["symbol"] == e["market"] and lo <= f["entry_ts"] < hi]
        if fl:
            ladder["포착"] += 1
            continue
        sigs = [r for r in by_sigB.get(e["market"], []) if lo <= r["signal_ts"] < hi]
        if not sigs:
            late = [r for r in by_sigB.get(e["market"], []) if hi <= r["signal_ts"] < hi + 3600]
            ladder["발송지연" if late else "탐지실패"] += 1
            continue
        sents = [r for r in sigs if (r["market"], r["alert_ts"]) in sent_ids]
        if not sents:
            ladder["예산탈락"] += 1
            continue
        if any((r["market"], r["alert_ts"]) in fill_keys for r in sents):
            ladder["발송지연"] += 1
        elif any(r["filled"] == 0 for r in sents):
            ladder["체결불가"] += 1
        else:
            ladder["슬롯탈락"] += 1
    n_all = sum(1 for e in events if e["day"] in folds["ALL"])
    result["miss_ladder_B"] = dict(total=n_all, counts=ladder,
                                   rate={k: v / n_all for k, v in ladder.items()},
                                   note="수집중단·수신지연은 Layer1(완전데이터 가정)에서 0 — Layer2에서 실측")

    # 체결률
    for name in arms:
        r = result["arms"][name]
        r["fill_rate"] = r["n_fills"] / r["n_sent"] if r["n_sent"] else None

    with open(os.path.join(ART, f"ab_result{TAG}.json"), "w") as f:
        json.dump(result, f, ensure_ascii=False, indent=1, default=float)

    # 체결 원장 저장
    allf = []
    for name in arms:
        s, fl, _ = simulate([r for r in arms[name] if r["day"] in folds["ALL"]], outs)
        for x in fl:
            allf.append(dict(arm=name, **{k: (float(v) if isinstance(v, (int, float, np.floating)) else v)
                                          for k, v in x.items()}))
    if allf:
        pq.write_table(pa.Table.from_pylist(allf), os.path.join(ART, "ab_fills.parquet"))
    print("saved", f"{time.time()-t0:.0f}s", flush=True)


def _med(v):
    return float(np.median(v)) if len(v) else None


def _pct(v, q):
    return float(np.percentile(v, q)) if len(v) else None


if __name__ == "__main__":
    main()
