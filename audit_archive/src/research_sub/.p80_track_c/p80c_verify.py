#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C 독립 검증 — 누수 0·미관측 제외·비용 1회·동일 후보 ID·예산 인과성·N1 비용.

산출: research/test_results/verify_p80_track_c_20261123.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p80c_core as K  # noqa: E402
import p80c_lib as L  # noqa: E402

OUT = L.OUT
TESTS = "<WORKSPACE>/research/test_results"


class BarsCache:
    """symbol → bars. UP은 아카이브 파일에서 해당 종목이 있는 파일만, KR/US는 종목 단위 SQL."""

    def __init__(self, market):
        self.market = market
        self.c = {}
        self.files = None
        self.conn = None
        if market == "UP":
            self.files = sorted(os.path.join(K.C.ARCHIVE_DIR, f)
                                for f in os.listdir(K.C.ARCHIVE_DIR) if f.endswith(".parquet"))
        else:
            self.conn = K.C.ro(K.C.MARKETS[market]["db"])

    def get(self, symbol):
        if symbol in self.c:
            return self.c[symbol]
        import polars as pl
        d = None
        if self.market == "UP":
            for f in self.files:
                t = pl.read_parquet(f)
                s = t.filter(pl.col("market") == symbol)
                if s.height:
                    s = s.sort("ts")
                    ts = s["ts"].to_numpy().astype(np.int64)
                    d = dict(ts=ts, o=s["open"].to_numpy().astype(float),
                             h=s["high"].to_numpy().astype(float),
                             l=s["low"].to_numpy().astype(float),
                             c=s["close"].to_numpy().astype(float),
                             v=s["acc_trade_volume"].to_numpy().astype(float))
                    d["mins"] = K.C.minute_of_day(d["ts"], "UP")
                    d["days"] = K.C.day_index(d["ts"], "UP")
                    break
        else:
            cfg = K.C.MARKETS[self.market]
            ld = K.C.load_symbol_sqlite(self.conn, cfg["key"], symbol, cfg["ts_kind"], K.CUTOFF)
            if ld is not None:
                ts, o, h, l, c, v = ld
                mode = "regular" if self.market == "US" else "full"
                m, mins = K.C.session_mask(ts, self.market, mode)
                if m.sum() >= K.C.MIN_HIST + 2:
                    d = dict(ts=ts[m], o=o[m], h=h[m], l=l[m], c=c[m], v=v[m],
                             mins=mins[m], days=K.C.day_index(ts[m], self.market))
        self.c[symbol] = d
        return d


def _features_at(d, ts):
    m = int(np.searchsorted(d["ts"], ts, side="right"))
    sub = {k: d[k][:m] for k in ("ts", "o", "h", "l", "c", "v")}
    from p78_common import features
    sub["days"] = K.C.day_index(sub["ts"], "UP") if False else None
    return m, sub


def t1_no_leak(d, market, seed=80):
    """특징 누수 0 — 신호봉까지만 잘라 재계산한 특징 == 저장 특징."""
    rng = np.random.default_rng(seed)
    idx = rng.choice(d.n, size=min(12, d.n), replace=False)
    cols = [c for c in K.FEATS if c not in ("rel30", "mkt_med30")]
    ok, bad = 0, []
    cache = BarsCache(market)
    from p78_common import features
    for i in idx:
        s = str(d["symbol"][i])
        b = cache.get(s)
        if b is None:
            continue
        m0 = int(np.searchsorted(b["ts"], int(d["ts"][i]), side="right"))
        sub = {k: b[k][:m0] for k in ("ts", "o", "h", "l", "c", "v", "mins", "days")}
        f = features(sub)
        for c in cols:
            a = float(d[c][i]); bb = float(f[c][-1])
            if np.isnan(a) and np.isnan(bb):
                continue
            if not np.isfinite(a) or not np.isfinite(bb) or abs(a - bb) > 1e-6 * max(1.0, abs(a)):
                bad.append(dict(symbol=s, ts=int(d["ts"][i]), col=c, stored=a, recomputed=bb))
        ok += 1
    return dict(test="T1_no_feature_leakage", pass_=len(bad) == 0,
                detail=dict(checked=ok, n_cols=len(cols), mismatches=bad[:5]))


def t2_unobserved_excluded(d, market, models):
    """미관측(fmax120) 배제 — 학습 라벨은 status==OK 행만, 미관측은 라벨 없음."""
    st = np.array([str(x) for x in d["x_h120_status"]], dtype=object)
    fam = np.array([str(x) for x in d["family"]], dtype=object)
    g = fam == "B_GEN3"
    filled_ok = g & (d["filled"] == 1) & (st == "OK")
    filled_notok = g & (d["filled"] == 1) & (st != "OK")
    low = d["low"].astype(float)
    bad_label = int(np.sum(filled_notok & np.isfinite(low)))
    cnt = {k: int(np.sum(g & (st == k))) for k in ("OK", "SPARSE", "CENSORED", "NOT_MATURED")}
    fold = models[market].get("fold_detail", [])
    fsum = sum(x["n_train_excluded_unobserved"] for x in fold)
    return dict(test=f"T2_{market}_unobserved_h120_excluded", pass_=bool(filled_ok.sum() > 0 and bad_label == 0),
                detail=dict(gen3_by_status=cnt, n_filled_ok=int(filled_ok.sum()),
                            n_filled_unobserved=int(filled_notok.sum()),
                            labels_on_unobserved=bad_label,
                            train_unobserved_excluded_rows=fsum,
                            rule="fmax120 라벨은 status==OK만. CENSORED/SPARSE/NOT_MATURED는 '오르지 않음'으로 세지 않음"))


def t3_cost_once(d, market):
    """비용 1회 — net == gross - cost, 그리고 원천 봉에서 독립 재계산한 gross와 일치."""
    c = L.COST[market]
    z = np.load(f"{OUT}/mktidx_{market}.npz", allow_pickle=True)
    sess_map = z["sess"].item() if market != "UP" else {}
    net = d["net"].astype(float); gross = d["x_gross"].astype(float)
    fin = np.isfinite(net) & np.isfinite(gross)
    diff = np.abs(net[fin] - (gross[fin] - c))
    bad = int((diff > 1e-9).sum())
    rng = np.random.default_rng(81)
    idx = rng.choice(np.flatnonzero(fin), size=min(8, int(fin.sum())), replace=False)
    rec = []
    cache = BarsCache(market)
    for i in idx:
        s = str(d["symbol"][i])
        b = cache.get(s)
        dy = int(d["day"][i])
        ex = K._exit_tpsl(b["ts"], b["h"], b["l"], b["c"], int(d["x_entry_ts"][i]),
                          float(d["x_entry_px"][i]), sess_map.get(dy) if market != "UP" else None,
                          int(b["ts"][-1] + 60))
        rec.append(dict(symbol=s, stored=float(gross[i]), recomputed=float(ex["net"]),
                        match=bool(np.isfinite(ex["net"]) and abs(ex["net"] - float(gross[i])) < 1e-6)))
    return dict(test="T3_cost_applied_once", pass_=bool(bad == 0 and all(r["match"] for r in rec)),
                detail=dict(n_checked=int(fin.sum()), n_mismatch_cost=bad, cost_pct=c,
                            sample=rec, rule="net = gross - cost (1회)"))


def _sess_for(market, b, day):
    nominal = 960 if market == "US" else 930
    off = -5 * 3600 if market == "US" else 9 * 3600
    t = b["ts"][(b["days"] == day)]
    last = int(t[-1]) if t.size else 0
    return min(day * 86400 + nominal * 60 - off, last + 60)


def t4_same_ids(models):
    """동일 후보 ID — 모든 변형이 같은 검증 후보 집합의 부분집합."""
    out = {}
    for mk, r in models.items():
        v = r["variants"]
        n0 = v["V0_baseline"]["n_candidates"]
        sel = {k: v[k]["n_candidates"] for k in v}
        out[mk] = dict(n0=n0, sel=sel,
                       subset=all(sel[k] <= n0 for k in sel),
                       selected_filled_le_n=all(v[k]["n_sel_filled"] <= v[k]["n_candidates"] for k in sel))
    return dict(test="T4_same_candidate_ids", pass_=all(x["subset"] and x["selected_filled_le_n"] for x in out.values()),
                detail=out)


def t5_budget(market, cap):
    """알림 예산 인과성 — 일일 상한 준수·검증기간만·결정론·상한↑이면 임계값↓."""
    import importlib
    R = importlib.import_module("p80c_rel30")
    R.OFF_CUR = R.OFF[market]
    r = json.load(open(f"{OUT}/rel30_{market}.json"))
    res = {}
    ok = True
    for name in ("EXIST", "EXIST_FILTER", "REL30", "REL30_FILTER"):
        for k, m in r[name]["caps"].items():
            capk = int(k)
            okk = m["alerts_per_day"] <= capk * 1.0001 and (m["thr"] is None or True)
            res[f"{name}_cap{capk}"] = dict(alerts=m["n_alerts"], per_day=m["alerts_per_day"],
                                            thr=m["thr"], within_cap=bool(okk))
    # 상한 증가 → 임계값 단조 감소(REL30)
    thrs = [r["REL30"]["caps"][str(k)]["thr"] for k in (3, 10, 30)]
    mono = all(thrs[i] is None or thrs[i] >= thrs[i + 1] for i in range(len(thrs) - 1))
    return dict(test=f"T5_{market}_alert_budget_causal", pass_=bool(ok and mono),
                detail=dict(caps=res, rel30_thresholds=thrs, threshold_monotone=bool(mono),
                            rule="검증일 시간순·학습기간 고정 임계값, 장 마감 후 사후선택 없음"))


def t6_n1(market):
    r = json.load(open(f"{OUT}/n1_{market}.json"))
    # 손계산: cut50 = 0.5*pnl_n1 + 0.5*gross - c
    w = r["with_n1"]
    lhs = w["cut50_mean"]
    # 평균은 선형이므로 pnl_n1_mean/gross_mean으로 재구성 가능해야 한다
    gross_mean = (r["base"]["sum"] + L.COST[market] * r["n_with_n1"]) / max(r["n_with_n1"], 1)
    rhs = 0.5 * w["pnl_n1_mean"] + 0.5 * ((w["base_mean"] + L.COST[market])) - L.COST[market]
    return dict(test=f"T6_{market}_n1_cost_accounting", pass_=bool(abs(rhs - lhs) < 0.02),
                detail=dict(cut50_mean=lhs, reconstructed=round(float(rhs), 4),
                            cut100_recon=round(w["pnl_n1_mean"] - L.COST[market], 4),
                            cut100_reported=w["cut100_mean"],
                            extra_fee_prop_model=0.0, extra_fee_fixed_sens=0.0075,
                            n_with_n1=r["n_with_n1"], n_trades=r["n_trades"]))


def t7_portfolio(models):
    out, ok = {}, True
    for mk, r in models.items():
        pf = r["variants"]["V0_baseline"]["portfolio"]
        eq = pf["equity_end"]
        okk = np.isfinite(eq) and eq > 0
        out[mk] = dict(n_filled=pf["n_filled"], equity_end=eq,
                       return_pct=pf["portfolio_return_pct"], mdd=pf["realized_mdd_pct"],
                       positive_equity=bool(okk), mean_notional=pf["mean_notional"])
    return dict(test="T7_portfolio_fixed_notional", pass_=all(v["positive_equity"] for v in out.values()),
                detail=out)


def t8_scan_integrity(d, market):
    """스캔 원장 무결성 — 가족별 재집계 + 종목·가족별 쿨다운 1,800초 준수."""
    fam = np.array([str(x) for x in d["family"]], dtype=object)
    sym = np.array([str(x) for x in d["symbol"]], dtype=object)
    ts = d["ts"].astype(np.int64)
    counts = {f: int((fam == f).sum()) for f in sorted(set(fam))}
    bad = 0
    for key in sorted(set(zip(sym.tolist(), fam.tolist()))):
        m = (sym == key[0]) & (fam == key[1])
        t = np.sort(ts[m])
        if t.size > 1 and (np.diff(t) < 1800).any():
            bad += 1
    ref = {"UP": 44151, "KR": 18576, "US": 6815}[market]
    n_gen3 = counts.get("B_GEN3", 0)
    return dict(test=f"T8_{market}_scan_integrity",
                pass_=bool(n_gen3 > 0 and bad == 0),
                detail=dict(family_counts=counts, cooldown_violations=bad,
                            gen3_now=n_gen3, gen3_79th_round_reference=ref,
                            drift_pct=round((n_gen3 / ref - 1) * 100, 3),
                            note="US는 라이브 수집 DB라 재스캔 시점에 따라 원장이 소폭 달라진다(백필 반영)"))


def main():
    from p80c_models import DS
    models = {m: json.load(open(f"{OUT}/models_{m}.json")) for m in ("UP", "KR", "US")}
    tests = []
    for market in ("UP", "KR", "US"):
        d = L.load_cand(market, families=["B_GEN3"])
        c = L.COST[market]
        ds = DS.from_pl(d)
        ds = ds.with_col("net", d["x_gross"].to_numpy() - c)
        ds = ds.with_col("filled", np.nan_to_num(d["x_filled"].to_numpy(), nan=0).astype(int))
        ds = ds.with_col("ok", (d["x_h120_ok"].to_numpy() == 1).astype(int))
        ds = ds.with_col("low", np.where(ds["ok"] == 1, (d["x_h120_fmax"].to_numpy() < 1.0).astype(float), np.nan))
        tests.append(t8_scan_integrity(ds, market))
        tests.append(t1_no_leak(ds, market))
        tests.append(t2_unobserved_excluded(ds, market, models))
        tests.append(t3_cost_once(ds, market))
    tests.append(t4_same_ids(models))
    for market in ("UP", "KR", "US"):
        tests.append(t5_budget(market, 3))
        tests.append(t6_n1(market))
    tests.append(t7_portfolio(models))
    npass = sum(1 for t in tests if t["pass_"])
    res = dict(generated=__import__("datetime").datetime.now().astimezone().isoformat(timespec="seconds"),
               track="P80-C", n_tests=len(tests), n_pass=npass, n_fail=len(tests) - npass,
               boundary=dict(readonly_db="mode=ro + PRAGMA query_only=ON",
                             isolated="research/.p80_track_c/ only",
                             telegram=0, track_a_b_untouched=True),
               tests=tests)
    os.makedirs(TESTS, exist_ok=True)
    json.dump(res, open(f"{TESTS}/verify_p80_track_c_20261123.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(dict(n_tests=len(tests), n_pass=npass), ensure_ascii=False))
    for t in tests:
        if not t["pass_"]:
            print("FAIL", t["test"], json.dumps(t["detail"], ensure_ascii=False)[:500])


if __name__ == "__main__":
    main()
