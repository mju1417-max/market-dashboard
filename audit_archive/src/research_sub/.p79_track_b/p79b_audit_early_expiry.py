#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙B 1항 — P78 과거 분석의 '조기 만기' 집계 전수 감사(메모리 안전판).

정의
  · `p78_common.exits()`는 (entry_ts, entry_ts+H*60] 창이 관측 완결이 아니어도
    (CENSORED=세션 종료 전 / NOT_MATURED=자료 말단) 마지막 완결봉 종가로 유한 손익을 낸다.
    reason이 'SESSION_END'(CENSORED) 또는 'TIME'(NOT_MATURED 포함)인 유한 손익 행 =
    만기가 도래하지 않은 거래를 관측 마지막 가격으로 조기 청산한 것.
  · 저장된 `{rule}_reason`, `{rule}_net`, `h{H}_status`로 그 행을 식별한다
    (labels/exits가 같은 `_win_bounds(...)`를 쓰므로 h{H}_status == 해당 규칙 창 상태).
  · 읽기 전용: P78 산출물만 읽고 `research/.p79_track_b/`에만 쓴다.
"""
from __future__ import annotations

import json
import sys

import numpy as np
import polars as pl

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C
import p78_strategy as ST

OUT = "<WORKSPACE>/research/.p78_work/out"
DST = "<WORKSPACE>/research/.p79_track_b"
RULE_H = {"FIX30": 30, "FIX60": 60, "FIX120": 120,
          "TP2_SL1.5_120": 120, "TP3_SL2_120": 120, "VOL_TPSL_60": 60}
TRUNC = ("CENSORED", "NOT_MATURED")


SLOTS, COOLDOWN = 3, 3600


def filled_ids(trades, rule, off):
    """`p78_strategy.portfolio`의 슬롯·쿨다운 선택 로직 재현(충실도 검증용)."""
    tr = [t for t in trades if t.get(rule) is not None]
    tr.sort(key=lambda t: (t["entry_ts"], -t["score"]))
    open_until, last, keep = [], {}, []
    for t in tr:
        if t.get("exit_ts") is None:
            continue
        ent = t["entry_ts"]
        open_until = [x for x in open_until if x > ent]
        if t["symbol"] in last and ent - last[t["symbol"]] < COOLDOWN:
            continue
        if len(open_until) >= SLOTS:
            continue
        open_until.append(t["exit_ts"])
        last[t["symbol"]] = ent
        keep.append(t["_i"])
    return keep


def mstats(vals):
    v = np.asarray([x for x in vals if x is not None and np.isfinite(x)], float)
    if v.size == 0:
        return dict(n=0)
    lo, hi, _ = C.boot_ci(v)
    wins = v[v > 0]
    losses = v[v <= 0]
    return dict(n=int(v.size), mean=round(float(v.mean()), 4), win_rate=round(float((v > 0).mean()), 4),
                avg_win=round(float(wins.mean()), 4) if wins.size else None,
                avg_loss=round(float(losses.mean()), 4) if losses.size else None,
                sd=round(float(v.std(ddof=1)), 4) if v.size > 1 else None, ci=[lo, hi])


def cols_for(rule):
    H = RULE_H[rule]
    return [f"{rule}_net", f"{rule}_reason", f"h{H}_status"]


def main():
    res = dict(generated_kst=C.datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S"),
               rule_horizon=RULE_H, truncated_status=list(TRUNC),
               definition=("exits()가 CENSORED/NOT_MATURED 창에서도 유한 손익을 산출하는 경로 "
                           "(reason=TIME/SESSION_END). TP/SL 실제 도달(reason=TP/SL/AMBIGUOUS_ORDER)은 정상 청산."),
               markets={})
    for mk, tag in {"UP": "UP_full", "KR": "KR_full", "US": "US_regular"}.items():
        base = json.load(open(f"{OUT}/baseline_{tag}.json"))
        cost = base["cost_pct"]
        off = C.MARKETS[mk]["offset"]
        df = C.read_signals(tag, OUT)
        m = dict(tag=tag, cost_pct=cost, split_date=base["split_date"], cutoff_kst=base["cutoff_kst"],
                 total_rows=df.height, rules={})
        # ── 규칙별 영향 행 수(시장 전체, 신호 원장 기준)
        for rule in C.RULE_NAMES:
            H = RULE_H[rule]
            netc, reac, stc = cols_for(rule)
            sub = df.select([netc, reac, stc])
            net = sub[netc].to_numpy()
            reas = sub[reac].to_list()
            stat = sub[stc].to_list()
            fin = np.isfinite(net.astype(float))
            aff = np.array([fin[i] and reas[i] in ("TIME", "SESSION_END") and stat[i] in TRUNC
                            for i in range(sub.height)])
            aff_c = np.array([aff[i] and stat[i] == "CENSORED" for i in range(sub.height)])
            aff_n = np.array([aff[i] and stat[i] == "NOT_MATURED" for i in range(sub.height)])
            nul_tr = sum(1 for i in range(sub.height)
                         if not fin[i] and stat[i] in TRUNC)
            nv = net[aff].astype(float)
            r = dict(H=H, rows_total=sub.height, rows_finite_net=int(fin.sum()),
                     rows_early_expiry=int(aff.sum()),
                     rows_early_expiry_CENSORED_sessionend=int(aff_c.sum()),
                     rows_early_expiry_NOT_MATURED_dataend=int(aff_n.sum()),
                     early_expiry_share_of_finite=round(float(aff.sum()) / max(int(fin.sum()), 1), 4),
                     rows_null_truncated=int(nul_tr),
                     reason_counts=(sub.select(pl.col(reac).value_counts()).unnest(reac)
                                    .sort("count", descending=True).rows()))
            if nv.size:
                r["early_expiry_raw"] = dict(mean=round(float(nv.mean()), 4),
                                             share_loss=round(float((nv < 0).mean()), 4),
                                             median=round(float(np.median(nv)), 4),
                                             min=round(float(nv.min()), 4), max=round(float(nv.max()), 4))
            r["finite_raw_all"] = dict(mean=round(float(net[fin].astype(float).mean()), 4), n=int(fin.sum()))
            m["rules"][rule] = r
            print(f"[{mk}/{rule}] finite={int(fin.sum())} early={int(aff.sum())}", flush=True)

        # ── 풀별 전/후 성과(포트폴리오 포함, 학습/검증 분리)
        rule = C.PRIMARY_RULE
        H = RULE_H[rule]
        need = (["symbol", "entry_ts", "is_train", "pattern", "family"]
                + [c for c in C.FEATURE_COLS if c in df.columns]
                + [f"{rule}_net", f"{rule}_exit_ts", f"{rule}_hold", f"{rule}_reason",
                   f"{rule}_ambig", f"{rule}_net_alt", f"h{H}_status"])
        d = df.select([c for c in need if c in df.columns])
        del df
        sc, med, m60, m120, cols, linfo, meta, _ = ST.fit_lr(tag)
        X = np.column_stack([d[c].to_numpy().astype(float) for c in cols])
        Xi = np.where(np.isfinite(X), X, med)
        score = m60.predict_proba(sc.transform(Xi))[:, 1]
        del X, Xi
        syms = d["symbol"].to_list()
        pats = d["pattern"].to_list()
        fams = d["family"].to_list()
        ets = d["entry_ts"].to_numpy().astype(np.int64)
        xts = d[f"{rule}_exit_ts"].to_numpy()
        hold = d[f"{rule}_hold"].to_numpy()
        net = d[f"{rule}_net"].to_numpy()
        reas = d[f"{rule}_reason"].to_list()
        stat = d[f"h{H}_status"].to_list()
        # US 신호 원장에는 `_ambig`/`_net_alt` 열이 없다(스캔 시점 스키마 차이) → False/NaN 로 처리하고 보고서에 명시
        amb = (d[f"{rule}_ambig"].to_numpy() if f"{rule}_ambig" in d.columns
               else np.zeros(d.height, np.int8))
        alt = (d[f"{rule}_net_alt"].to_numpy() if f"{rule}_net_alt" in d.columns
               else np.full(d.height, np.nan))
        istr = d["is_train"].to_numpy().astype(bool)
        n = d.height
        del d
        fin = np.isfinite(net.astype(float))
        aff = np.array([fin[i] and reas[i] in ("TIME", "SESSION_END") and stat[i] in TRUNC
                        for i in range(n)], bool)

        pools = {"pattern": np.array([f == "pattern" for f in fams]),
                 "B_GEN3": np.array([p == "B_GEN3" for p in pats]),
                 "P1": np.array([p == "P1_QUIET_BOTTOM" for p in pats]),
                 "P2": np.array([p == "P2_PULLBACK" for p in pats]),
                 "new": np.array([f == "new" for f in fams])}
        m["pools"] = {}
        for pname, mask in pools.items():
            idx = np.flatnonzero(mask)
            if idx.size == 0:
                continue
            oos_idx = idx[~istr[idx]]

            def trs(sel_idx, drop):
                out = []
                for i in sel_idx:
                    if not fin[i] or (drop and aff[i]):
                        continue
                    out.append(dict(_i=int(i), symbol=syms[i], entry_ts=int(ets[i]),
                                    exit_ts=(int(xts[i]) if np.isfinite(xts[i]) else None),
                                    hold=(float(hold[i]) if np.isfinite(hold[i]) else None),
                                    score=float(score[i]), is_train=bool(istr[i]),
                                    pattern=pats[i], _ambig=bool(amb[i]),
                                    _net_alt=(None if not np.isfinite(alt[i]) else float(alt[i]) - cost),
                                    **{rule: float(net[i]) - cost}))
                return out

            def pack(sel_idx, drop):
                sel_len = int(sel_idx.size)
                t = trs(sel_idx, drop)
                if not t:
                    return dict(trade=dict(n=0), portfolio=None)
                pf = ST.portfolio([dict(x) for x in t], rule, off=off)
                fid = set(filled_ids(t, rule, off))
                ftr = [x for x in t if x["_i"] in fid]
                fx = np.array([x[rule] for x in ftr], float)
                faff = [x for x in ftr if aff[x["_i"]]]
                ok_sel = (len(ftr) == pf.get("n_filled")
                          and abs(float(fx.mean()) - float(pf.get("mean_net"))) < 5e-4)
                fx2 = np.array([x[rule] for x in ftr if not aff[x["_i"]]], float)
                return dict(trade=mstats([x[rule] for x in t]),
                            filled=dict(n=len(ftr), n_early=int(len(faff)),
                                        share_early=round(len(faff) / max(len(ftr), 1), 4),
                                        mean_net=round(float(fx.mean()), 4) if fx.size else None,
                                        mean_net_excl_early=round(float(fx2.mean()), 4) if fx2.size else None,
                                        early_mean=round(float(np.mean([x[rule] for x in faff])), 4) if faff else None,
                                        selection_logic_reproduced=bool(ok_sel)),
                            net_per_sent_incl_unresolved=round(float(fx.sum()) / max(sel_len, 1), 4)
                            if fx.size else None,
                            portfolio={k: pf.get(k) for k in
                                       ("n_filled", "mean_net", "win_rate", "ci", "portfolio_return_pct",
                                        "mdd_pct", "net_per_sent", "win_rate_sent", "n_symbols",
                                        "hold_median_min")})

            e = dict(pool=pname, n_candidates=int(idx.size), n_oos=int(oos_idx.size),
                     oos_early_expiry_rows=int(aff[oos_idx].sum()),
                     oos_early_expiry_share=round(float(aff[oos_idx].sum()) / max(oos_idx.size, 1), 4),
                     all_before=pack(idx, False), all_after=pack(idx, True),
                     oos_before=pack(oos_idx, False), oos_after=pack(oos_idx, True))
            eb = (e["oos_before"]["trade"] or {}).get("mean")
            ea = (e["oos_after"]["trade"] or {}).get("mean")
            e["oos_trade_mean_delta"] = None if eb is None or ea is None else round(ea - eb, 4)
            pb = (e["oos_before"]["portfolio"] or {}).get("portfolio_return_pct")
            pa = (e["oos_after"]["portfolio"] or {}).get("portfolio_return_pct")
            e["oos_portfolio_delta"] = None if pb is None or pa is None else round(pa - pb, 4)
            m["pools"][pname] = e
            print(f"[{mk}/{pname}] cand={idx.size} oos={oos_idx.size} early={int(aff[oos_idx].sum())} "
                  f"trade {eb}->{ea} port {pb}->{pa} filled "
                  f"{(e['oos_before']['portfolio'] or {}).get('n_filled')}->"
                  f"{(e['oos_after']['portfolio'] or {}).get('n_filled')}", flush=True)
        res["markets"][mk] = m
        del syms, pats, fams, ets, xts, hold, net, reas, stat, amb, alt, istr, fin, aff, score

    json.dump(res, open(f"{DST}/early_expiry_audit.json", "w"), ensure_ascii=False, indent=1)
    print("[audit] written")


if __name__ == "__main__":
    main()
