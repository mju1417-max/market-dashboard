#!/usr/bin/env python3
"""P110 — P108 watch 상위 후보 청산 규격 공정 비교.

같은 표본·같은 OOS(day_i 20784~20786, 시간순 마지막 3일)에서 청산 규격만 바꿔 비교한다.
- 표본/조건/FIFO 선택은 p108_engine.py 와 동일 규칙(일 10건, 종목 30분 쿨다운, 판단봉=수신봉, 진입=수신 후 첫 봉 시가)
- 비용은 표본별 cost_pct(실측 스프레드 + 왕복 0.10%) 그대로 차감
- 청산: TP5/SL3/60m(기준선) · 60m 보유 · TP3/60m · TP3/SL2/60m · 트레일 2%/3% × 60m/120m 상한(보수·낙관 2가지 동시 계산)
- 통계: 일 블록 부트스트랩 95% CI, 상위 3건 제외 평균, PF, 승률, 동시 보유/일일 건수, 미래 봉 교란 불변성.
"""
from __future__ import annotations

import json
import math
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("<WORKSPACE>")
ENG = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "p108_engine.db"
BARS = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OUT = WS / "research" / ".p108_exits"

F1M = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct", "vol_ratio",
       "z_vol", "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open",
       "up_frac", "tv5_share", "prior15", "ret1_sum5"]
FCOL = {name: f"f{i}" for i, name in enumerate(F1M)}

COOLDOWN_SEC = 1800
BUDGET_PER_DAY = 10
HOLD = 60


def ro(path: Path):
    for uri in (f"file:{path}?mode=ro", f"file:{path}?mode=ro&immutable=1"):
        try:
            c = sqlite3.connect(uri, uri=True, timeout=15)
            c.execute("select 1 from sqlite_master limit 1")
            return c
        except sqlite3.Error:
            pass
    raise RuntimeError(f"cannot open {path}")


def mask(df, conds):
    m = np.ones(len(df), dtype=bool)
    for cd in conds:
        x = df[FCOL[cd["feature"]]].values.astype(np.float64)
        m &= np.isfinite(x)
        m &= (x >= cd["thr"]) if cd["op"] == ">=" else (x <= cd["thr"])
    return m


def fifo(idx, day, ts, sym, budget=BUDGET_PER_DAY, cd=COOLDOWN_SEC):
    out, hist, cur, used = [], {}, None, 0
    for i in idx:
        d = day[i]
        if d != cur:
            cur, used = d, 0
        if used >= budget:
            continue
        s = sym[i]
        h = hist.get(s)
        if h is not None and ts[i] - h < cd:
            continue
        hist[s] = ts[i]
        out.append(i)
        used += 1
    return np.array(out, dtype=np.int64)


# ── 청산 시뮬레이터 ─────────────────────────────────────────
def sim_tp_sl(o, h, l, c, entry, tp=None, sl=None, hold=HOLD):
    """엔진과 동일 규칙: kt=첫 고가≥TP 봉, ks=첫 저가≤SL 봉. kt<ks→TP, ks<kt→SL,
    동률(같은 봉에서 둘 다)→보유 종료봉 종가(보수적). TP만 있으면 SL=∞."""
    n = min(len(o), hold)
    hh = h[:n]
    ll = l[:n]
    if tp is not None:
        kt_arr = np.flatnonzero(hh >= entry * (1 + tp))
        kt = int(kt_arr[0]) if len(kt_arr) else 10 ** 6
    else:
        kt = 10 ** 6
    if sl is not None:
        ks_arr = np.flatnonzero(ll <= entry * (1 - sl))
        ks = int(ks_arr[0]) if len(ks_arr) else 10 ** 6
    else:
        ks = 10 ** 6
    if kt < ks:
        return kt, tp * 100.0
    if ks < kt:
        return ks, -sl * 100.0
    k = max(n - 1, 0)
    return k, (c[k] / entry - 1.0) * 100.0


def sim_trailing(o, h, l, c, entry, tr, hold, mode="pess"):
    """고점 대비 tr 하락 시 청산(청산가=고점*(1-tr)). mode:
    pess = 봉 안에서 저가를 먼저 본다(이 봉 고가로 갱신된 고점은 이 봉에서 못 쓴다) — 보수적
    opt  = 봉 안에서 고가 갱신 후 저가를 본다(같은 봉 청산 허용) — 낙관적"""
    n = min(len(o), hold)
    peak = entry
    for k in range(n):
        if mode == "pess":
            stop = peak * (1 - tr)
            if l[k] <= stop:
                return k, (stop / entry - 1.0) * 100.0
            if h[k] > peak:
                peak = h[k]
        else:
            if h[k] > peak:
                peak = h[k]
            stop = peak * (1 - tr)
            if l[k] <= stop:
                return k, (stop / entry - 1.0) * 100.0
    k = max(n - 1, 0)
    return k, (c[k] / entry - 1.0) * 100.0


SPECS = [
    ("TP5_SL3_60m", dict(kind="tp_sl", tp=0.05, sl=0.03, hold=60)),
    ("HOLD60m", dict(kind="tp_sl", tp=None, sl=None, hold=60)),
    ("TP3_60m", dict(kind="tp_sl", tp=0.03, sl=None, hold=60)),
    ("TP3_SL2_60m", dict(kind="tp_sl", tp=0.03, sl=0.02, hold=60)),
    ("TP3_SL4_60m", dict(kind="tp_sl", tp=0.03, sl=0.04, hold=60)),
    ("TP3_SL5_60m", dict(kind="tp_sl", tp=0.03, sl=0.05, hold=60)),
    ("TRAIL2_60m_pess", dict(kind="trail", tr=0.02, hold=60, mode="pess")),
    ("TRAIL2_60m_opt", dict(kind="trail", tr=0.02, hold=60, mode="opt")),
    ("TRAIL3_60m_pess", dict(kind="trail", tr=0.03, hold=60, mode="pess")),
    ("TRAIL3_60m_opt", dict(kind="trail", tr=0.03, hold=60, mode="opt")),
    ("TRAIL2_120m_pess", dict(kind="trail", tr=0.02, hold=120, mode="pess")),
    ("TRAIL2_120m_opt", dict(kind="trail", tr=0.02, hold=120, mode="opt")),
    ("TRAIL3_120m_pess", dict(kind="trail", tr=0.03, hold=120, mode="pess")),
    ("TRAIL3_120m_opt", dict(kind="trail", tr=0.03, hold=120, mode="opt")),
]


def run_spec(paths, spec):
    """paths: list of dict(o,h,l,c,entry,cost). 반환: (exit_idx array, gross array)."""
    n = len(paths)
    ei = np.zeros(n, dtype=np.int64)
    gr = np.zeros(n, dtype=np.float64)
    for i, p in enumerate(paths):
        if spec["kind"] == "tp_sl":
            k, g = sim_tp_sl(p["o"], p["h"], p["l"], p["c"], p["entry"],
                             tp=spec.get("tp"), sl=spec.get("sl"), hold=spec["hold"])
        else:
            k, g = sim_trailing(p["o"], p["h"], p["l"], p["c"], p["entry"],
                                spec["tr"], spec["hold"], spec.get("mode", "pess"))
        ei[i] = k
        gr[i] = g
    return ei, gr


def block_ci(day, net, B=4000, seed=110):
    ud, inv = np.unique(day, return_inverse=True)
    if len(ud) < 2 or len(net) < 5:
        return None, None
    sums = np.bincount(inv, weights=net)
    cnts = np.bincount(inv)
    rng = np.random.default_rng(seed)
    k = len(ud)
    means = np.empty(B)
    for b in range(B):
        p = rng.integers(0, k, k)
        cc = cnts[p].sum()
        means[b] = sums[p].sum() / cc if cc else np.nan
    means = means[np.isfinite(means)]
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def trade_boot_ci(net, B=4000, seed=111):
    """거래 단위 부트스트랩(일 상관 무시) — 일 블록 CI 와 대조하기 위한 보조 지표."""
    if len(net) < 5:
        return None, None
    rng = np.random.default_rng(seed)
    m = rng.choice(net, size=(B, len(net)), replace=True).mean(1)
    return float(np.percentile(m, 2.5)), float(np.percentile(m, 97.5))


def daily_t_ci(day, net):
    """일별 평균의 t 95% CI — 블록 부트스트랩이 3개 블록으로 못 담는 불확실성."""
    ud, inv = np.unique(day, return_inverse=True)
    if len(ud) < 2:
        return None, None, None
    dm = np.array([net[inv == k].mean() for k in range(len(ud))])
    m, s = float(dm.mean()), float(dm.std(ddof=1))
    from scipy import stats as _st
    tcrit = float(_st.t.ppf(0.975, len(dm) - 1))
    se = s / math.sqrt(len(dm))
    return round(m - tcrit * se, 4), round(m + tcrit * se, 4), round(float(dm.std(ddof=1)), 4)


def metrics(day, net, entry_ts, exit_ts):
    if len(net) == 0:
        return {}
    pos = net[net > 0].sum()
    neg = -net[net < 0].sum()
    order = np.argsort(net)[::-1]
    top3 = net[order[:3]].mean() if len(net) > 3 else 0.0
    rest = net[order[3:]] if len(net) > 3 else np.array([])
    lo, hi = block_ci(day, net)
    ud, inv = np.unique(day, return_inverse=True)
    daily = [float(net[inv == k].mean()) for k in range(len(ud))]
    tlo, thi, dsd = daily_t_ci(day, net)
    tlo2, thi2 = trade_boot_ci(net)
    # 동시 보유(진입~청산 겹침) 최대/평균
    conc_max = 0
    total_overlap = 0
    for d in ud:
        sel = np.where(inv == np.where(ud == d)[0][0])[0]
        evs = []
        for j in sel:
            evs.append((entry_ts[j], 1))
            evs.append((exit_ts[j], -1))
        evs.sort(key=lambda x: (x[0], x[1]))
        cur = 0
        for _, s in evs:
            cur += s
            conc_max = max(conc_max, cur)
    for j in range(len(net)):
        total_overlap += int(np.sum((entry_ts <= entry_ts[j]) & (exit_ts > entry_ts[j])))
    return dict(
        n=int(len(net)),
        mean_net=round(float(net.mean()), 4),
        median_net=round(float(np.median(net)), 4),
        win=round(float((net > 0).mean()), 4),
        pf=round(float(pos / neg), 3) if neg > 0 else None,
        top3_excl_mean=round(float(rest.mean()), 4) if len(rest) else None,
        ci_lo=(round(lo, 4) if lo is not None else None),
        ci_hi=(round(hi, 4) if hi is not None else None),
        ci_positive=bool(lo is not None and lo > 0),
        n_days=int(len(ud)), daily_mean=[round(x, 4) for x in daily],
        n_pos_days=int(sum(1 for x in daily if x > 0)),
        daily_t_ci_lo=tlo, daily_t_ci_hi=thi, daily_sd=dsd,
        trade_ci_lo=(round(tlo2, 4) if tlo2 is not None else None),
        trade_ci_hi=(round(thi2, 4) if thi2 is not None else None),
        sharpe_like=(round(float(net.mean() / net.std(ddof=1)), 3)
                     if len(net) > 2 and net.std(ddof=1) > 0 else None),
        conc_max_per_day=int(conc_max),
        conc_mean=round(float(total_overlap / max(len(net), 1)), 2),
    )


def invariance(paths, spec, ei, gr):
    """미래 봉 교란 불변성: 각 표본에서 **청산봉 이후** 봉을 극단값으로 바꿔도
    청산봉 인덱스·수익률이 그대로여야 한다(PASS). 또한 보유 상한 이후 구간 교란도 확인."""
    fails = 0
    rng = np.random.default_rng(7788)
    for i, p in enumerate(paths):
        k = int(ei[i])
        o = p["o"].copy(); h = p["h"].copy(); l = p["l"].copy(); c = p["c"].copy()
        m = len(o)
        if k + 1 < m:
            sl = slice(k + 1, m)
            f = 1.0 + rng.uniform(0.5, 1.5, m - k - 1)
            h[sl] = h[sl] * f
            l[sl] = l[sl] / f
            o[sl] = o[sl] * f
            c[sl] = c[sl] * f
        if spec["kind"] == "tp_sl":
            k2, g2 = sim_tp_sl(o, h, l, c, p["entry"], tp=spec.get("tp"), sl=spec.get("sl"), hold=spec["hold"])
        else:
            k2, g2 = sim_trailing(o, h, l, c, p["entry"], spec["tr"], spec["hold"], spec.get("mode", "pess"))
        if k2 != k or abs(g2 - gr[i]) > 1e-9:
            fails += 1
    return dict(pass_=bool(fails == 0), fails=int(fails), n=len(paths))


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    c = ro(ENG)
    ws = c.execute("""select trial_id,cand_id,family,conds_json,n_sig,n_sel,prec5,base5,
                      mean_net,ci_lo,ci_hi,hold_net,hold_ci_lo,hold_ci_hi,lead_med,
                      oos_start,oos_end,n_oos_days,evaluated_at
                      from p108_trials where verdict='watch'
                      order by evaluated_at""").fetchall()
    cols = ["trial_id", "cand_id", "family", "conds_json", "n_sig", "n_sel", "prec5", "base5",
            "mean_net", "ci_lo", "ci_hi", "hold_net", "hold_ci_lo", "hold_ci_hi", "lead_med",
            "oos_start", "oos_end", "n_oos_days", "evaluated_at"]
    watch = [dict(zip(cols, r)) for r in ws]
    c.close()
    # 후보 중복 제거(같은 cand_id 는 최신 평가만)
    uniq = {}
    for w in watch:
        uniq[w["cand_id"]] = w          # evaluated_at 오름차순 → 마지락 최신
    oos_start = min(w["oos_start"] for w in watch)
    oos_end = max(w["oos_end"] for w in watch)

    con = ro(ENG)
    df = pd.read_sql_query("select * from p108_samples where day_i>=?", con,
                           params=(int(oos_start) - 6,))
    con.close()
    df = df.sort_values("bar_ts").reset_index(drop=True)
    sym_ids = np.unique(df.symbol.values, return_inverse=True)[1].astype(np.int64)
    day = df.day_i.values.astype(np.int64)
    ts = df.bar_ts.values.astype(np.int64)
    order = np.lexsort((ts, day))
    df["sym_i"] = sym_ids

    # 봉 경로 로드
    syms = sorted(df.symbol.unique().tolist())
    b = ro(BARS)
    lo_ts = int(df.entry_ts.min()) - 120
    hi_ts = int(df.entry_ts.max()) + 130 * 60
    lo_iso = pd.Timestamp(lo_ts, unit="s").strftime("%Y-%m-%dT%H:%M:%S")
    bars = pd.read_sql_query(
        "select market,ts_utc,open,high,low,close from candles_1m where ts_utc>=? and ts_utc<=?",
        b, params=(lo_iso, pd.Timestamp(hi_ts, unit="s").strftime("%Y-%m-%dT%H:%M:%S")))
    b.close()
    bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
    bars = bars.sort_values(["market", "ts"])
    bar_map = {}
    for mk, g in bars.groupby("market", sort=False):
        bar_map[mk] = (g.ts.values.astype(np.int64), g.open.values.astype(np.float64),
                       g.high.values.astype(np.float64), g.low.values.astype(np.float64),
                       g.close.values.astype(np.float64))

    def paths_for(sel):
        out = []
        short = 0
        for i in sel:
            mk = df.symbol.values[i]
            ets = int(df.entry_ts.values[i])
            arr = bar_map.get(mk)
            if arr is None:
                out.append(None); short += 1; continue
            t, o, h, l, cc = arr
            j = int(np.searchsorted(t, ets, "left"))
            if j >= len(t) or t[j] != ets:
                out.append(None); short += 1; continue
            e = min(j + 130, len(t))
            if e - j < 121:
                short += 1
            oo, hh, ll, ccc = o[j:e], h[j:e], l[j:e], cc[j:e]
            if len(oo) < 121:
                pad = 121 - len(oo)
                oo = np.concatenate([oo, np.repeat(oo[-1], pad)])
                hh = np.concatenate([hh, np.repeat(hh[-1], pad)])
                ll = np.concatenate([ll, np.repeat(ll[-1], pad)])
                ccc = np.concatenate([ccc, np.repeat(ccc[-1], pad)])
            out.append(dict(o=oo, h=hh, l=ll, c=ccc, entry=float(oo[0]), cost=float(df.cost_pct.values[i]),
                            src=str(df.cost_src.values[i])))
        return out, short

    results = {}
    for cid, w in uniq.items():
        conds = json.loads(w["conds_json"])
        m = mask(df, conds)
        idx = order[m[order]]
        sel_all = fifo(idx, day, ts, sym_ids)
        sel = sel_all[np.isin(day[sel_all], np.arange(int(oos_start), int(oos_end) + 1))]
        dev_sel = sel_all[day[sel_all] < int(oos_start)]
        paths, short = paths_for(sel)
        keep = [k for k, p in enumerate(paths) if p is not None]
        paths = [paths[k] for k in keep]
        sel = sel[keep]
        # 기준선 재현 검증
        ci, cg = run_spec(paths, {"kind": "tp_sl", "tp": 0.05, "sl": 0.03, "hold": 60})
        repro = np.abs((cg - df.cost_pct.values[sel]) - df.net_pct.values[sel])
        rec = dict(cand_id=cid, family=w["family"], conds=conds, trial_id=w["trial_id"],
                   oos_start=int(oos_start), oos_end=int(oos_end),
                   n_selected_oos=int(len(sel)), n_short_path=int(short),
                   baseline_repro_max_abs=round(float(repro.max()), 4) if len(repro) else None,
                   engine=dict(n_sel=w["n_sel"], prec5=w["prec5"], base5=w["base5"],
                               mean_net=w["mean_net"], ci_lo=w["ci_lo"], ci_hi=w["ci_hi"],
                               hold_net=w["hold_net"], hold_ci_lo=w["hold_ci_lo"],
                               hold_ci_hi=w["hold_ci_hi"], lead_med=w["lead_med"]),
                   specs={}, trades=[])
        dayv = day[sel]
        etsv = np.array([p and int(df.entry_ts.values[i]) for p, i in zip(paths, sel)])
        for name, spec in SPECS:
            ei, gr = run_spec(paths, spec)
            net = gr - np.array([p["cost"] for p in paths])
            exit_ts = etsv + (ei + 1) * 60
            met = metrics(dayv, net, etsv, exit_ts)
            inv = invariance(paths, spec, ei, gr)
            met["invariance"] = inv
            met["mean_gross"] = round(float(gr.mean()), 4)
            met["mean_cost"] = round(float(np.mean([p["cost"] for p in paths])), 4)
            met["mean_hold_bars"] = round(float(ei.mean()), 1)
            met["worst"] = round(float(net.min()), 3)
            met["best"] = round(float(net.max()), 3)
            met["p05"] = round(float(np.percentile(net, 5)), 3)
            # 일별 상세
            met["daily"] = {}
            for d in np.unique(dayv):
                s = net[dayv == d]
                met["daily"][int(d)] = dict(
                    n=int(len(s)), mean=round(float(s.mean()), 4),
                    win=round(float((s > 0).mean()), 3),
                    med_cost=round(float(np.median([p["cost"] for p, dd in zip(paths, dayv) if dd == d])), 4))
            # LOO(하루 제외) 평균
            ud_all = np.unique(dayv)
            met["loo_mean"] = ({int(d): round(float(net[dayv != d].mean()), 4) for d in ud_all}
                               if len(ud_all) > 2 else None)
            # 비용 출처별 분리(measured 실측 / fallback 보수 0.60%)
            srcs = np.array([p.get("src", "") for p in paths])
            met["by_cost_src"] = {}
            for sname in ("measured", "fallback"):
                msk = srcs == sname
                if msk.sum():
                    met["by_cost_src"][sname] = dict(
                        n=int(msk.sum()), mean=round(float(net[msk].mean()), 4),
                        win=round(float((net[msk] > 0).mean()), 3),
                        mean_cost=round(float(np.mean([p["cost"] for p, m2 in zip(paths, msk) if m2])), 3))
            # 실측 비용으로 통일했다고 가정했을 때의 평균(비용 병목 진단용)
            mc_vals = [p["cost"] for p in paths if p.get("src") == "measured"]
            mc_fill = float(np.median(mc_vals)) if mc_vals else 0.32
            mc = np.array([p["cost"] if p.get("src") == "measured" else mc_fill for p in paths])
            met["mean_net_uniform_measured_cost"] = round(float((gr - mc).mean()), 4)
            rec["specs"][name] = met
        # TP 문턱 스윕(과적합 여부: 3%가 고립된 봉우리인지 평탄한 고원인지)
        sweep = {}
        for tp in (0.015, 0.02, 0.025, 0.03, 0.035, 0.04, 0.05):
            ei2, gr2 = run_spec(paths, {"kind": "tp_sl", "tp": tp, "sl": None, "hold": 60})
            net2 = gr2 - np.array([p["cost"] for p in paths])
            lo2, hi2 = block_ci(dayv, net2)
            sweep[f"TP{round(tp*100,1)}_60m"] = dict(mean=round(float(net2.mean()), 4),
                                                    win=round(float((net2 > 0).mean()), 3),
                                                    ci_lo=(round(lo2, 4) if lo2 is not None else None))
        rec["tp_sweep"] = sweep
        # dev 구간 보조 확인(같은 창의 앞 6일) — 청산 규격이 OOS 에서만 통하는지
        dpaths, dshort = paths_for(dev_sel)
        dkeep = [k for k, p in enumerate(dpaths) if p is not None]
        dpaths = [dpaths[k] for k in dkeep]
        dev_sel2 = dev_sel[dkeep]
        rec["dev_check"] = dict(n=int(len(dev_sel2)), days=int(len(np.unique(day[dev_sel2]))))
        if dpaths:
            dday = day[dev_sel2]
            det = np.array([int(df.entry_ts.values[i]) for i in dev_sel2])
            for nm, sp in (("TP5_SL3_60m", dict(kind="tp_sl", tp=0.05, sl=0.03, hold=60)),
                           ("HOLD60m", dict(kind="tp_sl", tp=None, sl=None, hold=60)),
                           ("TP3_60m", dict(kind="tp_sl", tp=0.03, sl=None, hold=60))):
                ei3, gr3 = run_spec(dpaths, sp)
                net3 = gr3 - np.array([p["cost"] for p in dpaths])
                m3 = metrics(dday, net3, det, det + (ei3 + 1) * 60)
                rec["dev_check"][nm] = dict(mean_net=m3["mean_net"], win=m3["win"],
                                            ci_lo=m3["ci_lo"], ci_hi=m3["ci_hi"],
                                            top3_excl_mean=m3["top3_excl_mean"], pf=m3["pf"])
        # 추가 슬리피지 민감도(체결 미스 0.2%/거래 가정)
        rec["slippage_sens"] = {}
        for name in ("TP5_SL3_60m", "TP3_60m", "HOLD60m", "TRAIL3_60m_pess"):
            base = rec["specs"][name]["mean_net"]
            rec["slippage_sens"][name] = {f"extra_{int(x*1000)}bp": round(base - x * 100, 3)
                                          for x in (0.001, 0.002, 0.005)}
        # 표본별 상세(기준선·최선 후보)
        for k, i in enumerate(sel):
            rec["trades"].append(dict(
                symbol=df.symbol.values[i], bar_ts=int(df.bar_ts.values[i]),
                entry_ts=int(df.entry_ts.values[i]), day=str(df.day.values[i]),
                entry=round(float(paths[k]["entry"]), 6), cost_pct=float(df.cost_pct.values[i]),
                cost_src=str(df.cost_src.values[i]), spread_bp=(None if pd.isna(df.spread_bp.values[i]) else float(df.spread_bp.values[i])),
                net_tp5sl3=round(float(df.net_pct.values[i]), 4),
            ))
        results[cid] = rec
        print(f"[{cid}] n_oos={len(sel)} short={short} repro_max={rec['baseline_repro_max_abs']}")
        for name, met in rec["specs"].items():
            print(f"   {name:16s} mean={met['mean_net']:+.3f} ci=({met['ci_lo']:+.3f},{met['ci_hi']:+.3f}) "
                  f"pf={met['pf']} win={met['win']} top3x={met['top3_excl_mean']} hold={met['mean_hold_bars']} inv={met['invariance']['pass_']}")

    # ── 합집합 후보(5조건 OR → 같은 FIFO 재적용) : 표본 수를 늘린 보조 검증
    mu = np.zeros(len(df), dtype=bool)
    for cid, w in uniq.items():
        mu |= mask(df, json.loads(w["conds_json"]))
    uidx = order[mu[order]]
    usel_all = fifo(uidx, day, ts, sym_ids)
    usel = usel_all[np.isin(day[usel_all], np.arange(int(oos_start), int(oos_end) + 1))]
    upaths, ushort = paths_for(usel)
    ukeep = [k for k, p in enumerate(upaths) if p is not None]
    upaths = [upaths[k] for k in ukeep]
    usel = usel[ukeep]
    union = dict(n_selected_oos=int(len(usel)), n_short=int(ushort), specs={})
    uday = day[usel]
    uets = np.array([int(df.entry_ts.values[i]) for i in usel])
    for name, sp in SPECS:
        ei4, gr4 = run_spec(upaths, sp)
        net4 = gr4 - np.array([p["cost"] for p in upaths])
        met4 = metrics(uday, net4, uets, uets + (ei4 + 1) * 60)
        met4["invariance"] = invariance(upaths, sp, ei4, gr4)
        met4["mean_cost"] = round(float(np.mean([p["cost"] for p in upaths])), 4)
        met4["mean_hold_bars"] = round(float(ei4.mean()), 1)
        union["specs"][name] = met4
    union["tp_sweep"] = {}
    for tp in (0.02, 0.025, 0.03, 0.035, 0.04, 0.05):
        ei5, gr5 = run_spec(upaths, {"kind": "tp_sl", "tp": tp, "sl": None, "hold": 60})
        net5 = gr5 - np.array([p["cost"] for p in upaths])
        lo5, hi5 = block_ci(uday, net5)
        union["tp_sweep"][f"TP{round(tp*100,1)}_60m"] = dict(mean=round(float(net5.mean()), 4),
                                                           win=round(float((net5 > 0).mean()), 3),
                                                           ci_lo=(round(lo5, 4) if lo5 is not None else None))
    results["__UNION_OF_5__"] = union

    # watch 10건 전체(중복 포함) 요약도 남긴다
    summary = dict(
        generated_at=pd.Timestamp.now(tz="UTC").tz_convert("Asia/Seoul").strftime("%Y-%m-%d %H:%M:%S"),
        oos_days=[int(x) for x in range(int(oos_start), int(oos_end) + 1)],
        watch_rows=len(watch), unique_candidates=len(uniq),
        cost_source_counts={str(k): int(v) for k, v in df.cost_src.value_counts().items()},
        mean_cost_all=round(float(df.cost_pct.mean()), 4),
        results=results,
    )
    (OUT / "p110_exit_compare.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1, default=str))
    print("wrote", OUT / "p110_exit_compare.json")


if __name__ == "__main__":
    main()
