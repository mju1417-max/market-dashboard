#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙B 2·3항 — UP A/B/C/D 재산출(확인 후 첫 관측가 진입) + 동일 후보 ID 이질성 분해.

경계
  · 읽기 전용: P78 신호 원장(`out/signals_UP_full_part*.parquet`)과 원천 1분봉 DB(`mode=ro`)만 읽는다.
  · 산출물은 `research/.p79_track_b/` 아래에만 쓴다. P78 스크립트·산출물은 수정하지 않는다.

수정 요지(2항)
  · 기존 C/D: 반등 확인봉의 **종가로 즉시 체결**(같은 봉 종가를 보고 그 가격에 산다) — 인과적으로 불가.
  · 수정 C/D: 확인봉 다음 봉의 **시가(확인 직후 처음 관측 가능한 가격)**에 진입하고,
    신호봉 종가 대비 +0.5% 상한가와 신호 가용 후 5분 유효시간을 그 가격에 적용한다.
  · 부가 변형: 상한 없는 즉시 시가 진입(C_nocap), 상한 초과 시 재확인 대기(C_carry) — 민감도.
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C
import p78_strategy as ST

OUT = "<WORKSPACE>/research/.p78_work/out"
DST = "<WORKSPACE>/research/.p79_track_b"
SETS = ["B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"]
RULE = C.PRIMARY_RULE
LIMIT_PCT = 0.5
VALID_SEC = 300
COST = 0.2
OFF = 9 * 3600
SLOTS, COOLDOWN = 3, 3600


# ─────────────────────────────────────────── 진입 규칙
def confirm_old(ts, c, i):
    """P78 원형: 확인봉 종가 즉시 체결(상한가·유효시간)."""
    i0 = int(ts[i]); avail = i0 + 60
    cap = c[i] * (1.0 + LIMIT_PCT / 100.0)
    for j in range(i + 1, min(len(ts), i + 12)):
        if ts[j] + 60 - avail > VALID_SEC:
            break
        if c[j] > c[i] and c[j] <= cap:
            return dict(filled=True, j=int(j), entry_ts=int(ts[j] + 60), entry_px=float(c[j]),
                        wait_sec=int(ts[j] + 60 - avail), reason="CLOSE_CONFIRM")
    return dict(filled=False, j=None, entry_ts=None, entry_px=None, wait_sec=None, reason="NO_CONFIRM")


def confirm_new(ts, o, c, i, honor_cap=True, carry=False):
    """수정: 확인봉 다음 봉 시가(처음 관측 가능한 가격) + 상한가 + 유효시간."""
    i0 = int(ts[i]); avail = i0 + 60
    cap = c[i] * (1.0 + LIMIT_PCT / 100.0)
    n = len(ts)
    reason = "NO_CONFIRM"
    rejected_cap = []
    for j in range(i + 1, n):
        avail_j = int(ts[j] + 60)
        if avail_j - avail > VALID_SEC:
            break
        if not (c[j] > c[i]):
            continue
        m = j + 1
        if m >= n:
            reason = "NO_NEXT_BAR"
            break
        if int(ts[m] + 60) - avail > VALID_SEC:
            reason = "NO_TIME_LEFT_AFTER_CONFIRM"
            break
        px = float(o[m])
        if not (np.isfinite(px) and px > 0):
            reason = "BAD_PRICE"
            continue
        if honor_cap and px > cap:
            rejected_cap.append((int(m), avail_j, px))
            reason = "CAP_EXCEEDED"
            if carry:
                continue
            break
        return dict(filled=True, j=int(j), m=int(m), entry_ts=int(ts[m] + 60), entry_px=px,
                    wait_sec=int(ts[m] + 60 - avail), reason="OPEN_AFTER_CONFIRM",
                    confirm_close=float(c[j]), cap=cap)
    return dict(filled=False, j=None, m=None, entry_ts=None, entry_px=None, wait_sec=None,
                reason=reason, confirm_close=None, cap=cap, cap_rejects=rejected_cap)


def exit_info(d, entry_ts, entry_px, atr=np.nan):
    """규칙 손익 + 창 상태(OK/CENSORED/NOT_MATURED) 기록."""
    j0 = int(np.searchsorted(d["ts"], entry_ts, side="left"))
    ex = C.exits(d["ts"], d["h"], d["l"], d["c"], j0 - 1, entry_ts, entry_px, None,
                 int(d["ts"][-1] + 60), float(atr))
    r = ex[RULE]
    net = float(r["net"]) if np.isfinite(r["net"]) else None
    return dict(net=net, exit_ts=(int(r["exit_ts"]) if np.isfinite(r["exit_ts"]) else None),
                hold=(float(r["hold_min"]) if np.isfinite(r["hold_min"]) else None),
                reason=r["reason"], ambiguous=bool(r.get("ambiguous")),
                net_alt=(float(r["net_alt"]) if r.get("net_alt") is not None and np.isfinite(r["net_alt"]) else None))


def filled_ids(trades, rule=RULE, off=OFF):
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


def pf(trades, off=OFF):
    return ST.portfolio([dict(t) for t in trades], RULE, off=off)


def mstats(v):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)], float)
    if v.size == 0:
        return dict(n=0)
    lo, hi, _ = C.boot_ci(v)
    w, l = v[v > 0], v[v <= 0]
    return dict(n=int(v.size), mean=round(float(v.mean()), 4), median=round(float(np.median(v)), 4),
                win_rate=round(float((v > 0).mean()), 4),
                avg_win=round(float(w.mean()), 4) if w.size else None,
                avg_loss=round(float(l.mean()), 4) if l.size else None,
                sum=round(float(v.sum()), 3), ci=[lo, hi])


def diff_ci(a, b, reps=4000, seed=7917):
    """두 그룹 평균차의 부트스트랩 CI(독립 리샘플)."""
    a = np.asarray([x for x in a if x is not None and np.isfinite(x)], float)
    b = np.asarray([x for x in b if x is not None and np.isfinite(x)], float)
    if a.size < 3 or b.size < 3:
        return None, None, a.size, b.size
    rng = np.random.default_rng(seed)
    d = np.empty(reps)
    for r in range(reps):
        d[r] = a[rng.integers(0, a.size, a.size)].mean() - b[rng.integers(0, b.size, b.size)].mean()
    return round(float(np.percentile(d, 2.5)), 4), round(float(np.percentile(d, 97.5)), 4), a.size, b.size


def main():
    base = json.load(open(f"{OUT}/baseline_UP_full.json"))
    df = C.read_signals("UP_full", OUT)
    cols = (["symbol", "ts", "entry_ts", "entry", "close", "is_train", "pattern", "race",
             "h60_fmax", "h60_status", "h120_status", "t2", f"{RULE}_net", f"{RULE}_exit_ts",
             f"{RULE}_hold", f"{RULE}_reason", f"{RULE}_net_alt", f"{RULE}_ambig"]
            + [c for c in C.FEATURE_COLS if c in df.columns])
    rows = df.filter(pl.col("pattern").is_in(SETS)).select([c for c in cols if c in df.columns]).to_dicts()
    del df
    print(f"[abcd2] candidates={len(rows)}", flush=True)

    store = C.load_store("UP", "full", cutoff=C.CUTOFF_TS)
    bars = {}
    for s, d in store.items():
        bars[s] = d
    del store
    print(f"[abcd2] bars symbols={len(bars)}", flush=True)

    thr_by_set = {}
    out = dict(market="UP", cutoff_kst=base["cutoff_kst"], cost_pct=COST,
               setup=dict(limit_pct=LIMIT_PCT, valid_sec=VALID_SEC, rule=RULE, slots=SLOTS,
                          cooldown=COOLDOWN, capital=100.0),
               definition=dict(
                   A="기존 공식 + 기존 진입(신호봉 다음봉 시가)",
                   B="P(TP먼저|진입가) 학습구간 q70 이상 선별 + 기존 진입",
                   C_old="P78 원형: 반등 확인봉 종가 즉시 체결(상한가/유효시간)",
                   C_new="수정: 확认봉 다음봉 시가 + 상한가 +0.5% + 유효시간 5분",
                   C_nocap="민감도: 다음봉 시가, 상한 없음, 유효시간 5분",
                   C_carry="민감도: 상한 초과 시 재확인 대기(유효시간 내)",
                   D_new="B 선별 + C_new 진입"),
               sets={})
    trades_all = []

    for name in SETS:
        sub = [r for r in rows if r["pattern"] == name]
        if not sub:
            continue
        X = np.column_stack([np.array([np.nan if r.get(c) is None else float(r[c]) for r in sub], float)
                             for c in C.FEATURE_COLS])
        y = np.array([1 if r.get("race") in ("TP_FIRST", "TP_ONLY") else 0 for r in sub])
        tr = np.array([bool(r["is_train"]) for r in sub])
        med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
        med = np.where(np.isfinite(med), med, 0.0)
        Xi = np.where(np.isfinite(X), X, med)
        sc = StandardScaler().fit(Xi[tr])
        m = LogisticRegression(max_iter=3000, C=0.5).fit(sc.transform(Xi[tr]), y[tr])
        p = m.predict_proba(sc.transform(Xi))[:, 1]
        thr = float(np.quantile(p[tr], 0.70)) if tr.sum() >= 50 else float(np.median(p))
        thr_by_set[name] = round(float(thr), 5)
        print(f"[abcd2/{name}] n={len(sub)} thr={thr:.5f} sel={int((p>=thr).sum())}", flush=True)

        for k, r in enumerate(sub):
            r["_i"] = len(trades_all) + k
            r["p_tp"] = float(p[k])
            r["selected_B"] = bool(p[k] >= thr)
        for r in sub:
            d = bars.get(r["symbol"])
            rec = dict(symbol=r["symbol"], ts=int(r["ts"]), pattern=name, entry_ts_A=int(r["entry_ts"]),
                       exit_ts_A=(int(r[f"{RULE}_exit_ts"]) if r.get(f"{RULE}_exit_ts") is not None else None),
                       hold_A=r.get(f"{RULE}_hold"),
                       is_train=bool(r["is_train"]), p_tp=r["p_tp"], selected_B=r["selected_B"],
                       net_A=(None if r.get(f"{RULE}_net") is None else float(r[f"{RULE}_net"]) - COST),
                       h60_fmax=r.get("h60_fmax"), h60_status=r.get("h60_status"),
                       h120_status=r.get("h120_status"), a_reason=r.get(f"{RULE}_reason"),
                       a_ambiguous=bool(r.get(f"{RULE}_ambig")))
            if d is None:
                rec.update(c_old=dict(filled=False, reason="NO_SYMBOL"),
                           c_new=dict(filled=False, reason="NO_SYMBOL"),
                           c_nocap=dict(filled=False, reason="NO_SYMBOL"),
                           c_carry=dict(filled=False, reason="NO_SYMBOL"))
                trades_all.append(rec); continue
            idx = {int(t): i for i, t in enumerate(d["ts"])}
            i = idx.get(int(r["ts"]))
            if i is None or i + 1 >= len(d["ts"]):
                rec.update(c_old=dict(filled=False, reason="NO_SIGNAL_BAR"),
                           c_new=dict(filled=False, reason="NO_SIGNAL_BAR"),
                           c_nocap=dict(filled=False, reason="NO_SIGNAL_BAR"),
                           c_carry=dict(filled=False, reason="NO_SIGNAL_BAR"))
                trades_all.append(rec); continue
            ts, o, h, l, c = d["ts"], d["o"], d["h"], d["l"], d["c"]

            # C_old (P78 원형 재현)
            co = confirm_old(ts, c, i)
            if co["filled"]:
                kk = int(np.searchsorted(ts, co["entry_ts"]))
                ex = C.exits(ts, h, l, c, kk - 1, co["entry_ts"], co["entry_px"], None,
                             int(ts[-1] + 60), float(r.get("atr_pct_60") or np.nan))
                rr = ex[RULE]
                co.update(net=(float(rr["net"]) if np.isfinite(rr["net"]) else None),
                          exit_ts=(int(rr["exit_ts"]) if np.isfinite(rr["exit_ts"]) else None),
                          hold=(float(rr["hold_min"]) if np.isfinite(rr["hold_min"]) else None),
                          reason_exit=rr["reason"], ambiguous=bool(rr.get("ambiguous")))
            rec["c_old"] = co

            # C_new / C_nocap / C_carry
            for tag, kw in (("c_new", dict(honor_cap=True, carry=False)),
                            ("c_nocap", dict(honor_cap=False, carry=False)),
                            ("c_carry", dict(honor_cap=True, carry=True))):
                cn = confirm_new(ts, o, c, i, **kw)
                if cn["filled"]:
                    ei = exit_info(d, cn["entry_ts"], cn["entry_px"], r.get("atr_pct_60") or np.nan)
                    cn.update(net=ei["net"], exit_ts=ei["exit_ts"], hold=ei["hold"],
                              reason_exit=ei["reason"], ambiguous=ei["ambiguous"])
                cn.pop("cap_rejects", None)
                rec[tag] = cn
            trades_all.append(rec)
        print(f"[abcd2/{name}] entries built", flush=True)

    # ───────────────────── 성과표: 변형별
    def variant_trades(sub, kind):
        t = []
        for r in sub:
            if kind == "A":
                v, ex, hold, amb = r.get("net_A"), r.get("exit_ts_A"), r.get("hold_A"), r.get("a_ambiguous")
                ets = r["entry_ts_A"]
            elif kind == "C_old":
                x = r.get("c_old") or {}
                v = (None if x.get("net") is None else x["net"] - COST)
                ets = x.get("entry_ts"); ex = x.get("exit_ts"); hold = x.get("hold"); amb = x.get("ambiguous")
            else:
                x = r.get(kind.lower()) or {}
                v = (None if x.get("net") is None else x["net"] - COST)
                ets = x.get("entry_ts"); ex = x.get("exit_ts"); hold = x.get("hold"); amb = x.get("ambiguous")
            if v is None or ex is None:
                continue
            t.append(dict(_i=r["_i"], symbol=r["symbol"], entry_ts=int(ets), exit_ts=int(ex), hold=hold,
                          score=r["p_tp"], is_train=r["is_train"], _ambig=bool(amb), _net_alt=None,
                          **{RULE: float(v)}))
        return t

    for _i, _rec in enumerate(trades_all):
        _rec["_i"] = _i
    for name in SETS:
        sub = [r for r in trades_all if r["pattern"] == name]
        if not sub:
            continue
        oos = [r for r in sub if not r["is_train"]]
        sel = [r for r in sub if r["selected_B"]]
        sel_oos = [r for r in oos if r["selected_B"]]
        res = {}
        oos_tr, oos_fill = {}, {}
        for key, lst, kind in (("A", sub, "A"), ("B", sel, "A"), ("C_old", sub, "C_old"),
                               ("C_new", sub, "c_new"), ("C_nocap", sub, "c_nocap"),
                               ("C_carry", sub, "c_carry"), ("D_old", sel, "C_old"),
                               ("D_new", sel, "c_new"), ("D_carry", sel, "c_carry")):
            tt = variant_trades(lst, kind)
            oo_ids = {r["_i"] for r in (oos if key in ("A", "C_old", "C_new", "C_nocap", "C_carry")
                                        else sel_oos)}
            tt_oos = [x for x in tt if x["_i"] in oo_ids]
            p1 = pf(tt)
            p2 = pf(tt_oos) if tt_oos else None
            fid = set(filled_ids(tt))
            fid_o = set(filled_ids(tt_oos)) if tt_oos else set()
            oos_tr[key] = {x["_i"]: x[RULE] for x in tt_oos}
            oos_fill[key] = fid_o
            res[key] = dict(
                n_candidates=len(lst), n_filled_with_net=len(tt), fill_rate=round(len(tt) / max(len(lst), 1), 4),
                oos_n_candidates=len(oos if key in ("A", "C_old", "C_new", "C_nocap", "C_carry") else sel_oos),
                all_=dict(trade=mstats([x[RULE] for x in tt]),
                          filled_n=len(fid),
                          portfolio=(None if not tt else {k: p1.get(k) for k in
                                                          ("mean_net", "win_rate", "ci", "portfolio_return_pct",
                                                           "mdd_pct", "net_per_sent", "n_symbols",
                                                           "hold_median_min")})),
                oos=dict(trade=mstats([x[RULE] for x in tt_oos]),
                         filled_n=len(fid_o),
                         portfolio=(None if not tt_oos else {k: p2.get(k) for k in
                                                             ("mean_net", "win_rate", "ci", "portfolio_return_pct",
                                                              "mdd_pct", "net_per_sent", "n_symbols",
                                                              "hold_median_min")}),
                         net_per_sent=round(float(sum(x[RULE] for x in tt_oos))
                                            / max(len(oos if key in ("A", "C_old", "C_new", "C_nocap", "C_carry")
                                                      else sel_oos), 1), 4) if tt_oos else None))
        # 변형 간 효과
        def g(k, path):
            cur = res.get(k) or {}
            for pth in path:
                cur = (cur or {}).get(pth)
            return cur
        eff = dict(
            B_minus_A_trade=(None if g("B", ("oos", "trade", "mean")) is None or g("A", ("oos", "trade", "mean")) is None
                             else round(g("B", ("oos", "trade", "mean")) - g("A", ("oos", "trade", "mean")), 4)),
            Cnew_minus_A_trade=(None if g("C_new", ("oos", "trade", "mean")) is None or g("A", ("oos", "trade", "mean")) is None
                                else round(g("C_new", ("oos", "trade", "mean")) - g("A", ("oos", "trade", "mean")), 4)),
            Cold_minus_A_trade=(None if g("C_old", ("oos", "trade", "mean")) is None or g("A", ("oos", "trade", "mean")) is None
                                else round(g("C_old", ("oos", "trade", "mean")) - g("A", ("oos", "trade", "mean")), 4)),
            Cnew_minus_Cold_trade=(None if g("C_new", ("oos", "trade", "mean")) is None or g("C_old", ("oos", "trade", "mean")) is None
                                   else round(g("C_new", ("oos", "trade", "mean")) - g("C_old", ("oos", "trade", "mean")), 4)),
            B_minus_A_portfolio=(None if g("B", ("oos", "portfolio", "portfolio_return_pct")) is None
                                 or g("A", ("oos", "portfolio", "portfolio_return_pct")) is None
                                 else round(g("B", ("oos", "portfolio", "portfolio_return_pct"))
                                            - g("A", ("oos", "portfolio", "portfolio_return_pct")), 4)),
            Cnew_minus_A_portfolio=(None if g("C_new", ("oos", "portfolio", "portfolio_return_pct")) is None
                                    or g("A", ("oos", "portfolio", "portfolio_return_pct")) is None
                                    else round(g("C_new", ("oos", "portfolio", "portfolio_return_pct"))
                                               - g("A", ("oos", "portfolio", "portfolio_return_pct")), 4)),
            Dnew_minus_B_trade=(None if g("D_new", ("oos", "trade", "mean")) is None or g("B", ("oos", "trade", "mean")) is None
                                else round(g("D_new", ("oos", "trade", "mean")) - g("B", ("oos", "trade", "mean")), 4)),
            Dnew_minus_Cnew_trade=(None if g("D_new", ("oos", "trade", "mean")) is None or g("C_new", ("oos", "trade", "mean")) is None
                                   else round(g("D_new", ("oos", "trade", "mean")) - g("C_new", ("oos", "trade", "mean")), 4)))

        # 동일 후보 쌍대 비교(체결된 후보에서만) + A 체결집합과의 중복
        paired = {}
        for key in ("C_old", "C_new", "C_nocap", "C_carry"):
            ids = set(oos_tr.get(key, {})) & set(oos_tr.get("A", {}))
            d = [oos_tr[key][i] - oos_tr["A"][i] for i in ids]
            lo, hi, _ = C.boot_ci(d) if len(d) >= 5 else (None, None, len(d))
            paired[key] = dict(n_paired=len(ids), mean_delta=round(float(np.mean(d)), 4) if d else None,
                               ci=[lo, hi], share_better=round(float(np.mean([x > 0 for x in d])), 4) if d else None)
        dup = {}
        for key in ("B", "C_old", "C_new", "C_nocap", "C_carry", "D_old", "D_new"):
            fk = oos_fill.get(key) or set()
            fa = oos_fill.get("A") or set()
            inter = fk & fa
            only = fk - fa
            dup[key] = dict(filled=len(fk), overlap_with_A_filled=len(inter),
                            share_overlap=round(len(inter) / max(len(fk), 1), 4),
                            n_only_this_variant=len(only),
                            mean_net_only_this=round(float(np.mean([oos_tr[key][i] for i in only])), 4) if only else None,
                            mean_net_overlap=round(float(np.mean([oos_tr[key][i] for i in inter])), 4) if inter else None)
        eff["paired_same_candidate_vs_A"] = paired
        eff["fill_overlap_with_A"] = dup

        # ─────────── 이질성 분해(동일 후보 ID)
        def grp(rs):
            v = [r["net_A"] for r in rs if r.get("net_A") is not None]
            st = mstats(v)
            st["symbols"] = len({r["symbol"] for r in rs})
            st["days"] = len({(r["ts"] + OFF) // 86400 for r in rs})
            return st

        def net_per_sent(rs, denom):
            s = sum(r["net_A"] for r in rs if r.get("net_A") is not None)
            return round(s / max(denom, 1), 4)

        dec = {}
        for scope, lst in (("all", sub), ("oos", oos)):
            A_ = [r for r in lst if r.get("net_A") is not None]
            Bsel = [r for r in A_ if r["selected_B"]]
            Aexcl = [r for r in A_ if not r["selected_B"]]
            cnew_f = [r for r in lst if (r.get("c_new") or {}).get("net") is not None]
            cnew_u = [r for r in lst if (r.get("c_new") or {}).get("net") is None]
            both = [r for r in cnew_f if r["selected_B"]]
            b_not_c = [r for r in Bsel if (r.get("c_new") or {}).get("net") is None]
            c_not_b = [r for r in cnew_f if not r["selected_B"]]
            dec[scope] = dict(
                n_pool=len(lst),
                A=dict(**grp(A_), net_per_pool_sent=net_per_sent(A_, len(lst))),
                B_selected=dict(**grp(Bsel), net_per_pool_sent=net_per_sent(Bsel, len(lst))),
                A_excluded_by_B=dict(**grp(Aexcl), net_per_pool_sent=net_per_sent(Aexcl, len(lst)),
                                     share_of_pool=round(len(Aexcl) / max(len(lst), 1), 4)),
                C_new_filled=dict(**grp(cnew_f), net_per_pool_sent=net_per_sent(cnew_f, len(lst))),
                C_new_unfilled=dict(**grp(cnew_u), share_of_pool=round(len(cnew_u) / max(len(lst), 1), 4),
                                    unfill_reasons={k: sum(1 for r in cnew_u if (r.get("c_new") or {}).get("reason") == k)
                                                    for k in {((r.get("c_new") or {}).get("reason")) for r in cnew_u}},
                                    missed_2pct_60m=sum(1 for r in cnew_u
                                                        if (r.get("h60_fmax") or 0) >= 2.0)),
                both_B_and_C_filled=dict(**grp(both), net_per_pool_sent=net_per_sent(both, len(lst))),
                B_selected_but_C_unfilled=dict(**grp(b_not_c)),
                C_filled_but_not_B=dict(**grp(c_not_b)),
            )
            # 항등식: mean_A = w*mean_B + (1-w)*mean_excl
            mb = np.mean([r["net_A"] for r in Bsel]) if Bsel else np.nan
            me = np.mean([r["net_A"] for r in Aexcl]) if Aexcl else np.nan
            ma = np.mean([r["net_A"] for r in A_]) if A_ else np.nan
            w = len(Bsel) / max(len(A_), 1)
            dec[scope]["identity_check"] = dict(
                mean_A=round(float(ma), 4), mean_B=round(float(mb), 4), mean_excluded=round(float(me), 4),
                weight_B=round(float(w), 4),
                w_mean_B_plus_1mw_mean_excl=round(float(w * mb + (1 - w) * me), 4),
                diff_ok=bool(abs(w * mb + (1 - w) * me - ma) < 1e-6))
            lo, hi, na, nb = diff_ci([r["net_A"] for r in Bsel], [r["net_A"] for r in Aexcl])
            dec[scope]["B_vs_excluded"] = dict(diff=round(float(mb - me), 4), ci=[lo, hi], n_B=na, n_excl=nb)

            # p_tp 순위가 실현 손익을 구분하는가(OOS)
            if scope == "oos" and A_:
                pv = np.array([r["p_tp"] for r in A_], float)
                nv = np.array([r["net_A"] for r in A_], float)
                q = np.quantile(pv, [0.2, 0.4, 0.6, 0.8])
                bins = np.digitize(pv, q)
                dec[scope]["p_tp_quintiles"] = [
                    dict(bucket=int(b), n=int((bins == b).sum()),
                         p_range=[round(float(pv[bins == b].min()), 4), round(float(pv[bins == b].max()), 4)],
                         mean_net=round(float(nv[bins == b].mean()), 4),
                         win_rate=round(float((nv[bins == b] > 0).mean()), 4))
                    for b in range(5) if (bins == b).sum() > 0]
                from scipy.stats import spearmanr
                rho = spearmanr(pv, nv)
                dec[scope]["p_tp_spearman_vs_net"] = dict(rho=round(float(rho.correlation), 4),
                                                          p=float(rho.pvalue))
                # 같은 종목 안에서의 비교(구성 효과 통제)
                pair = {}
                for r in A_:
                    pair.setdefault(r["symbol"], [[], []])
                    pair[r["symbol"]][0 if r["selected_B"] else 1].append(r["net_A"])
                both_syms = {s: v for s, v in pair.items() if len(v[0]) >= 3 and len(v[1]) >= 3}
                if both_syms:
                    d_in = [np.mean(v[0]) - np.mean(v[1]) for v in both_syms.values()]
                    wts = [len(v[0]) + len(v[1]) for v in both_syms.values()]
                    dec[scope]["within_symbol"] = dict(
                        n_symbols=len(both_syms), weighted_mean_diff=round(float(np.average(d_in, weights=wts)), 4),
                        share_improved=round(float(np.mean([d > 0 for d in d_in])), 4))
                # 일자 고정 효과
                dayg = {}
                for r in A_:
                    dayg.setdefault((r["ts"] + OFF) // 86400, [[], []])[0 if r["selected_B"] else 1].append(r["net_A"])
                dd = [(np.mean(v[0]) - np.mean(v[1]), len(v[0]) + len(v[1])) for v in dayg.values()
                      if len(v[0]) >= 3 and len(v[1]) >= 3]
                if dd:
                    dec[scope]["within_day"] = dict(n_days=len(dd),
                                                    weighted_mean_diff=round(float(np.average([x[0] for x in dd],
                                                                                             weights=[x[1] for x in dd])), 4),
                                                    share_improved=round(float(np.mean([x[0] > 0 for x in dd])), 4))
                # 제외 그룹의 손실 집중도
                ex_net = np.array([r["net_A"] for r in Aexcl], float)
                if ex_net.size:
                    sy = {}
                    for r in Aexcl:
                        sy[r["symbol"]] = sy.get(r["symbol"], 0.0) + (r["net_A"] or 0.0)
                    neg = sorted([v for v in sy.values() if v < 0])
                    dec[scope]["excluded_loss_concentration"] = dict(
                        worst5_symbols_share_of_negative_sum=round(float(sum(neg[:5]) / sum(neg)), 4) if neg else None,
                        symbols_with_trades=len(sy))

        # C_new 미체결 사유별 원래(A) 손익
        cnew_u_all = [r for r in sub if (r.get("c_new") or {}).get("net") is None]
        by_reason = {}
        for r in cnew_u_all:
            k = (r.get("c_new") or {}).get("reason")
            by_reason.setdefault(k, []).append(r)
        res["C_new_unfilled_breakdown"] = {
            k: dict(n=len(v), mean_net_A=mstats([x["net_A"] for x in v]).get("mean"),
                    win_rate_A=mstats([x["net_A"] for x in v]).get("win_rate"),
                    reached_2pct_60m=sum(1 for x in v if (x.get("h60_fmax") or 0) >= 2.0),
                    share_reached_2pct_60m=round(sum(1 for x in v if (x.get("h60_fmax") or 0) >= 2.0) / max(len(v), 1), 4))
            for k, v in by_reason.items()}

        out["sets"][name] = dict(n=len(sub), threshold_q70=thr_by_set[name],
                                 n_selected=int(sum(1 for r in sub if r["selected_B"])),
                                 results=res, effects=eff, decomposition=dec)
        print(f"  {name}: A {g('A',('oos','trade','mean'))} B {g('B',('oos','trade','mean'))} "
              f"C_old {g('C_old',('oos','trade','mean'))} C_new {g('C_new',('oos','trade','mean'))} "
              f"D_new {g('D_new',('oos','trade','mean'))} | B-A {eff['B_minus_A_trade']} "
              f"Cnew-Cold {eff['Cnew_minus_Cold_trade']}", flush=True)

    json.dump(out, open(f"{DST}/abcd_v2_UP.json", "w"), ensure_ascii=False, indent=1)
    tr = []
    for r in trades_all:
        row = dict(symbol=r["symbol"], ts=r["ts"], pattern=r["pattern"], is_train=r["is_train"],
                   p_tp=round(r["p_tp"], 6), selected_B=r["selected_B"], net_A=r.get("net_A"),
                   h60_fmax=r.get("h60_fmax"), a_reason=r.get("a_reason"))
        for tag in ("c_old", "c_new", "c_nocap", "c_carry"):
            x = r.get(tag) or {}
            row[f"{tag}_filled"] = bool(x.get("filled"))
            row[f"{tag}_reason"] = x.get("reason")
            row[f"{tag}_net"] = (None if x.get("net") is None else round(float(x["net"]) - COST, 6))
            row[f"{tag}_net_raw"] = x.get("net")
            row[f"{tag}_entry_ts"] = x.get("entry_ts")
            row[f"{tag}_wait"] = x.get("wait_sec")
            row[f"{tag}_exit_reason"] = x.get("reason_exit")
            row[f"{tag}_hold"] = x.get("hold")
        tr.append(row)
    pl.DataFrame(tr).write_parquet(f"{DST}/trades_UP.parquet")
    print("[abcd2] written", flush=True)


if __name__ == "__main__":
    main()
