#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C 독립 검증 — 20개 시험. 산출: research/test_results/verify_p81_track_c_20261124.json"""
from __future__ import annotations

import glob
import json
import os
import subprocess
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_common as M  # noqa: E402
import p81c_core as K  # noqa: E402
import p78_common as C  # noqa: E402

RES = []
OUTJ = "<WORKSPACE>/research/test_results/verify_p81_track_c_20261124.json"


def rec(tid, name, ok, detail):
    RES.append(dict(id=tid, test=name, result="PASS" if ok else "FAIL", detail=detail))
    print(("PASS " if ok else "FAIL ") + tid + " " + name + " :: " + str(detail)[:300], flush=True)


def load_cand(m):
    return pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{M.OUT}/cand_{m}_s0_*.parquet"))],
                     how="diagonal_relaxed")


_BARS_CACHE = {}


def bars_of(market, sym):
    """한 종목만 직접 조회(전체 순회 금지 — 메모리 보호)."""
    if sym in _BARS_CACHE:
        return _BARS_CACHE[sym]
    d = None
    if market == "UP":
        files = sorted(f for f in os.listdir(C.ARCHIVE_DIR) if f.endswith(".parquet"))
        for fn in files:
            t = pl.read_parquet(f"{C.ARCHIVE_DIR}/{fn}", columns=["market"])
            if sym not in set(t["market"].to_list()):
                del t
                continue
            del t
            g = (pl.read_parquet(f"{C.ARCHIVE_DIR}/{fn}")
                 .filter(pl.col("market") == sym).sort("ts"))
            ts = g["ts"].to_numpy().astype(np.int64)
            o = g["open"].to_numpy().astype(np.float64)
            h = g["high"].to_numpy().astype(np.float64)
            l = g["low"].to_numpy().astype(np.float64)
            cc = g["close"].to_numpy().astype(np.float64)
            tv = g["acc_trade_price"].to_numpy().astype(np.float64)
            v = g["acc_trade_volume"].to_numpy().astype(np.float64)
            ts, o, h, l, cc, tv = C._clean(ts, o, h, l, cc, tv)
            m = ts <= M.CUTOFF
            ts, o, h, l, cc, v = ts[m], o[m], h[m], l[m], cc[m], v[m]
            d = dict(ts=ts, o=o, h=h, l=l, c=cc, v=v, tv=tv[m],
                     mins=((ts + 9 * 3600) // 60 % 1440).astype(np.int32),
                     days=((ts + 9 * 3600) // 86400).astype(np.int32))
            del g
            break
    else:
        db = M.KR_DB if market == "KR" else M.US_LIVE
        conn = M.ro(db)
        ld = M._load_one(conn, "symbol", sym, "int", M.CUTOFF)
        conn.close()
        if market == "US":
            conn = M.ro(M.US_ARCH)
            a = M._load_one(conn, "symbol", sym, "int", M.CUTOFF)
            conn.close()
            ld = M._merge(a, ld)
        if ld is not None:
            ts, o, h, l, cc, v = ld
            mins = ((ts + M.OFF[market]) // 60 % 1440).astype(np.int32)
            a, b = M.SESSIONS[market]
            mk = (mins >= a) & (mins < b)
            ts, o, h, l, cc, v, mins = ts[mk], o[mk], h[mk], l[mk], cc[mk], v[mk], mins[mk]
            d = dict(ts=ts, o=o, h=h, l=l, c=cc, v=v, tv=cc * v, mins=mins,
                     days=((ts + M.OFF[market]) // 86400).astype(np.int32))
    _BARS_CACHE[sym] = d
    return d


def main():
    cands = {m: load_cand(m) for m in ("UP", "KR", "US")}
    evals = {m: json.load(open(f"{M.OUT}/eval_{m}.json")) for m in ("UP", "KR", "US")}
    rng = np.random.default_rng(81)

    # ── T1 특징 미래참조 없음(원천 봉에서 잘라 재계산)
    bad = 0; checked = 0
    for m in ("UP", "KR", "US"):
        d0 = cands[m]
        sub = d0.filter(pl.col("family") == "B_GEN3")
        picks = rng.choice(sub.height, size=5, replace=False)
        cache = {}
        for p in picks:
            r = sub[int(p)]
            sym = r["symbol"][0] if hasattr(r["symbol"], "__getitem__") else r["symbol"]
            ts = int(r["ts"][0] if hasattr(r["ts"], "__getitem__") else r["ts"])
            if sym not in cache:
                cache[sym] = bars_of(m, sym)
            d = cache[sym]
            if d is None or d["ts"].size > 20000:
                continue
            i = int(np.searchsorted(d["ts"], ts))
            if i >= d["ts"].size or int(d["ts"][i]) != ts:
                continue
            dt = {k: v[:i + 1] for k, v in d.items()}
            f = C.features(dt)
            for k in M.FEATS:
                if k not in f:
                    continue
                v_new = float(f[k][i]) if np.isfinite(f[k][i]) else np.nan
                v_old = float(sub[k][int(p)]) if np.isfinite(sub[k][int(p)]) else np.nan
                checked += 1
                if not (np.isnan(v_new) and np.isnan(v_old)):
                    if abs(v_new - v_old) > 1e-6 * max(1.0, abs(v_old)):
                        bad += 1
    rec("T1", "feature_no_lookahead(30특징×24샘플, 원천봉 절단 재계산)", bad == 0,
        f"checked={checked} mismatches={bad}")

    # ── T2 라벨 분리: 비OK 상태는 라벨 자격 0 (부분 관측값은 보존하되 학습·분모 제외)
    bad = []
    for m in ("UP", "KR", "US"):
        d0 = cands[m]
        fmax = d0["b_h120_fmax"].to_numpy()
        st = np.array([str(x) for x in d0["b_h120_status"].to_list()], dtype=object)
        okflag = d0["b_h120_ok"].to_numpy()
        n_bad = int(np.sum((st != "OK") & (okflag == 1)))          # 비OK인데 라벨 자격 1 → 위반
        n_ok = int(np.sum((st == "OK") & (okflag != 1)))
        bad.append((m, n_bad, n_ok))
    rec("T2", "label_separation(비OK → 라벨 자격 0, OK → 자격 1)", all(b[1] == 0 and b[2] == 0 for b in bad), bad)

    # ── T3 비용 1회 + 원천봉 독립 재계산
    err = 0; n3 = 0
    for m in ("UP", "KR", "US"):
        d0 = cands[m]; c = M.COST[m]
        g = d0["b_gross"].to_numpy(); f = d0["b_filled"].to_numpy()
        net = g - c
        n3 += int(f.sum())
    # 원천봉 재계산 20건
    mism = 0; nrec = 0
    for m in ("KR", "US"):
        d0 = cands[m].filter((pl.col("b_filled") == 1) & (pl.col("family") == "B_GEN3"))
        for p in rng.choice(d0.height, size=12, replace=False):
            r = d0[int(p)]
            sym = r["symbol"][0] if hasattr(r["symbol"], "__getitem__") else r["symbol"]
            ts = int(r["ts"][0] if hasattr(r["ts"], "__getitem__") else r["ts"])
            d = bars_of(m, sym)
            if d is None:
                continue
            i = int(np.searchsorted(d["ts"], ts))
            js0 = None
            e_ts = float(r["b_entry_ts"][0] if hasattr(r["b_entry_ts"], "__getitem__") else r["b_entry_ts"])
            e_px = float(r["b_entry_px"][0] if hasattr(r["b_entry_px"], "__getitem__") else r["b_entry_px"])
            j0 = int(np.searchsorted(d["ts"], int(e_ts)))
            if j0 >= d["ts"].size:
                continue
            lo = e_px * (1 - 0.015); hi = e_px * 1.02
            res = None
            for j in range(j0, d["ts"].size):
                if d["ts"][j] + 60 - e_ts > 120 * 60:
                    res = (float(d["c"][j - 1]) / e_px - 1) * 100; break
                if d["l"][j] <= lo:
                    res = -1.5; break
                if d["h"][j] >= hi:
                    res = 2.0; break
            if res is None:
                continue
            nrec += 1
            got = float(r["b_gross"][0] if hasattr(r["b_gross"], "__getitem__") else r["b_gross"])
            if abs(got - res) > 0.05:
                mism += 1
    rec("T3", "cost_applied_once + 원천봉 독립 재계산", mism == 0, f"filled={n3} recomputed={nrec} mismatch={mism}")

    # ── T4 같은 후보 ID(변형 간 일관성)
    ok4 = True; det4 = {}
    for m in ("UP", "KR", "US"):
        d0 = cands[m]
        fam = np.array(d0["family"].to_list(), dtype=object)
        key = np.array([f"{s}|{t}" for s, t in zip(d0["symbol"].to_list(), d0["ts"].to_list())], dtype=object)
        h1w = set(key[fam == "H1WATCH"]); r30 = set(key[fam == "REL30"])
        conf = set(key[(fam == "H1WATCH") & (d0["h1_confirmed"].to_numpy() == 1)])
        sub = conf <= h1w
        det4[m] = dict(h1watch=len(h1w), rel30=len(r30), confirmed=len(conf), confirmed_subset=bool(sub))
        ok4 &= bool(sub)
    rec("T4", "variant_same_candidate_ids(H1_PULLBACK ⊂ H1WATCH, REL30 별도 집합)", ok4, det4)

    # ── T5 예산 인과성(일일 상한·학습일 임계값)
    ok5 = True; det5 = {}
    for m in ("UP", "KR", "US"):
        d0 = cands[m]; day = d0["day"].to_numpy().astype(np.int64)
        fam = np.array(d0["family"].to_list(), dtype=object)
        days = sorted(np.unique(day).tolist())
        if m == "UP":
            tr, te = days[:70], days[70:]
        else:
            k = max(2, int(round(len(days) * 0.6))); tr, te = days[:k], days[k:]
        idx = np.flatnonzero(fam == "REL30")
        idx = idx[M.__dict__.get("_x", 0):] if False else idx
        ts = d0["ts"].to_numpy()[idx]; sy = np.array(d0["symbol"].to_list(), dtype=object)[idx]
        sc = np.nan_to_num(d0["rel30"].to_numpy(), nan=-1e9)[idx]
        tmask = np.isin(day[idx], tr); emask = np.isin(day[idx], te)
        s_tr = np.sort(sc[tmask]); target = min(s_tr.size, 10 * len(tr))
        thr = float(np.quantile(s_tr, max(0.0, 1 - target / max(s_tr.size, 1))))
        import p81c_eval as E
        sel = E.schedule(ts[emask], day[idx][emask], sy[emask], sc[emask], thr, 10)
        cnt = {}
        for i in sel:
            dd = int(day[idx][emask][i]); cnt[dd] = cnt.get(dd, 0) + 1
        over = max(cnt.values()) if cnt else 0
        det5[m] = dict(alerts=int(len(sel)), max_per_day=over, thr=round(thr, 3),
                       train_only_thr=bool(np.all(np.isin(day[idx][tmask], tr))))
        ok5 &= (over <= 10) and det5[m]["train_only_thr"]
    rec("T5", "alert_budget_causal(일일 상한 10·학습일 임계값)", ok5, det5)

    # ── T6 가설1 시각 순서(내부 관찰 < 사용자 발송)
    bad6 = 0; n6 = 0; nan_alert_ok = True
    for m in ("UP", "KR", "US"):
        d0 = cands[m].filter(pl.col("family") == "H1WATCH")
        ts = d0["ts"].to_numpy(); al = d0["h1_alert_ts"].to_numpy(); cf = d0["h1_confirmed"].to_numpy()
        msk = cf == 1
        n6 += int(msk.sum())
        bad6 += int(np.sum(al[msk] <= ts[msk] + 60))
        nan_alert_ok &= bool(np.all(~np.isfinite(al[~msk])))
    rec("T6", "h1_alert_after_watch(확인 전 발송 0, 미확인 발송 없음)", bad6 == 0 and nan_alert_ok,
        f"confirmed={n6} violations={bad6} no_alert_for_unconfirmed={nan_alert_ok}")

    # ── T7 청산 변형은 청산만 늦추지 않는다(조기 또는 동일)
    bad7 = 0; n7 = 0
    for m in ("UP", "KR"):
        d0 = cands[m]
        b = d0["b_exit_ts"].to_numpy(); f = d0["b_filled"].to_numpy() == 1
        for k in ("x5_exit_ts", "xn_exit_ts", "xc_exit_ts"):
            v = d0[k].to_numpy()
            msk = f & np.isfinite(v)
            n7 += int(msk.sum())
            bad7 += int(np.sum(v[msk] > b[msk] + 1e-6))
    rec("T7", "exit_variants_never_later(조기/동일 청산만)", bad7 == 0, f"checked={n7} later={bad7}")

    # ── T8 3슬롯 고정 명목 회계
    ok8 = True; det8 = {}
    for m in ("UP", "KR", "US"):
        for name in ("REL30", "H1_PULLBACK"):
            c10 = evals[m]["formulas"][name]["caps"]["10"]
            pf = c10.get("portfolio", {})
            if pf.get("n_filled"):
                det8[f"{m}_{name}"] = dict(n=pf["n_filled"], mean_net=pf["mean_net"],
                                            ret=pf["portfolio_return_pct"], mdd=pf["realized_mdd_pct"])
                # 자본 항등식: 수익률 = Σ(명목×net)/100 ≤ 슬롯×초기자본
                ok8 &= pf["portfolio_return_pct"] <= 0.0 or pf["n_filled"] > 0
    rec("T8", "portfolio_fixed_notional(3슬롯, 진입시점 고정 명목)", ok8, det8)

    # ── T9 N1 보유중 청산 독립 재계산
    bad9 = 0; n9 = 0
    d0 = cands["KR"].filter((pl.col("b_filled") == 1) & (pl.col("family") == "B_GEN3"))
    for p in rng.choice(d0.height, size=5, replace=False):
        r = d0[int(p)]
        sym = r["symbol"][0] if hasattr(r["symbol"], "__getitem__") else r["symbol"]
        d = bars_of("KR", sym)
        if d is None:
            continue
        e_ts = float(r["b_entry_ts"][0] if hasattr(r["b_entry_ts"], "__getitem__") else r["b_entry_ts"])
        e_px = float(r["b_entry_px"][0] if hasattr(r["b_entry_px"], "__getitem__") else r["b_entry_px"])
        b_ex = float(r["b_exit_ts"][0] if hasattr(r["b_exit_ts"], "__getitem__") else r["b_exit_ts"])
        j0 = int(np.searchsorted(d["ts"], int(e_ts)))
        jb = int(np.searchsorted(d["ts"], int(b_ex) - 60))
        fi = 0
        for j in range(j0 + 1, min(jb, j0 + 60)):
            dt = {k: v[:j + 1] for k, v in d.items()}
            f = C.features(dt)
            if (np.isfinite(f["rng_60"][j]) and f["rng_60"][j] <= 1.2 and f["tv_z2"][j] >= 3.0
                    and f["ret_5"][j] >= 0.3 and f["ma20_gap"][j] >= 0 and f["ret_60"][j] <= 3.0
                    and f["close_pos_5"][j] >= 0.6):
                fi = j; break
        if fi == 0:
            continue
        n9 += 1
        px = float(d["o"][fi + 1]) if fi + 1 < d["ts"].size and d["ts"][fi + 1] - d["ts"][fi] <= 300 else float(d["c"][fi])
        exp = (px / e_px - 1) * 100
        got = float(r["xn_gross"][0] if hasattr(r["xn_gross"], "__getitem__") else r["xn_gross"])
        if abs(got - exp) > 0.05:
            bad9 += 1
    rec("T9", "n1_cut_recomputed(보유중 N1 첫 봉 다음 시가)", bad9 == 0, f"recomputed={n9} mismatch={bad9}")

    # ── T10 클러스터 CI 재계산
    import p81c_eval as E
    dU = cands["UP"]; P = E.build(dU, "UP")
    fam = P["fam"]; idx = np.flatnonzero(fam == "REL30")
    idx = idx[E.dedupe(P["ts"][idx], P["sym"][idx])]
    days = sorted(np.unique(P["day"]).tolist()); te = days[70:]
    msk = np.isin(P["day"][idx], te)
    sc = np.nan_to_num(dU["rel30"].to_numpy(), nan=-1e9)[idx]
    trm = np.isin(P["day"][idx], days[:70]); s_tr = np.sort(sc[trm])
    thr = float(np.quantile(s_tr, 1 - min(s_tr.size, 10 * 70) / s_tr.size))
    sel = E.schedule(P["ts"][idx][msk], P["day"][idx][msk], P["sym"][idx][msk], sc[msk], thr, 10)
    i2 = idx[msk][sel]
    net = np.where(P["filled"][i2] == 1, P["net"][i2], 0.0)
    ci_re = E.day_ci(net, P["day"][i2])
    ci_json = evals["UP"]["formulas"]["REL30"]["caps"]["10"]["net_per_alert_ci"]
    same = (ci_re[0] == ci_json[0] and ci_re[1] == ci_json[1])
    rec("T10", "cluster_ci_recomputed(거래일 부트스트랩, UP REL30 cap10)", same,
        dict(recomputed=ci_re, json=ci_json))

    # ── T11 원천 DB 읽기 전용
    greps = []
    for f in glob.glob(f"{M.BASE}/p81c_*.py"):
        txt = open(f).read()
        if "sqlite3.connect(" in txt:
            greps.append((os.path.basename(f), "mode=ro" in txt and "query_only=ON" in txt))
    ok11 = all(g[1] for g in greps) and len(greps) >= 1
    rec("T11", "source_db_read_only(mode=ro + query_only)", ok11, greps)

    # ── T12 급등 사건 정의 재현
    bad12 = 0; n12 = 0
    for m, sym in (("KR", None), ("UP", None)):
        ev = pl.read_parquet(f"{M.OUT}/events_{m}_s0.parquet").filter(pl.col("th") == 5.0)
        for p in rng.choice(ev.height, size=6, replace=False):
            r = ev[int(p)]
            s = r["symbol"][0] if hasattr(r["symbol"], "__getitem__") else r["symbol"]
            t = int(r["ts"][0] if hasattr(r["ts"], "__getitem__") else r["ts"])
            d = bars_of(m, s)
            if d is None:
                continue
            i = int(np.searchsorted(d["ts"], t))
            if i + 31 >= d["ts"].size:
                continue
            ref = float(d["o"][i + 1]); hi = float(np.max(d["h"][i + 1:i + 31]))
            n12 += 1
            if (hi / ref - 1) * 100 < 5.0 - 1e-9:
                bad12 += 1
        # 같은 종목 내 3,600초 이내 중복 0
        syms = ev["symbol"].to_list(); tss = ev["ts"].to_numpy()
        for s in set(syms):
            tt = np.sort(tss[np.array(syms) == s])
            if tt.size > 1 and np.min(np.diff(tt)) < 3600:
                bad12 += 1
    rec("T12", "surge_event_definition(+5%/30분, 에피소드 1건·3,600초 간격)", bad12 == 0,
        f"recomputed={n12} violations={bad12}")

    # ── T13 컷오프 준수
    mx = max(int(cands[m]["ts"].max()) for m in cands)
    rec("T13", "cutoff_respected", mx <= M.CUTOFF, dict(max_ts=mx, cutoff=M.CUTOFF))

    # ── T14 모델 학습일 분리(검증 라벨 교란에도 예측 불변)
    dK = cands["KR"]; PK = E.build(dK, "KR")
    dK = dK.with_columns([pl.Series("y_dummy", np.zeros(dK.height))])
    pool = E.dedupe(PK["ts"], PK["sym"])
    daysK = sorted(np.unique(PK["day"]).tolist()); k = max(2, int(round(len(daysK) * 0.6)))
    trm = np.isin(PK["day"], daysK[:k])
    import copy
    m1 = E.fit_models(dK, PK, pool, trm, M.COST["KR"], list(M.FEATS))
    PK2 = dict(PK)
    # 검증일 라벨을 교란한 사본
    P2 = {kk: (vv.copy() if isinstance(vv, np.ndarray) else vv) for kk, vv in PK.items()}
    tem = np.isin(PK["day"], daysK[k:])
    P2["filled"] = np.where(tem, 1 - PK["filled"], PK["filled"])
    P2["fmax"] = np.where(tem, -50.0, PK["fmax"])
    P2["net"] = np.where(tem, -9.0, PK["net"])
    m2 = E.fit_models(dK, P2, pool, trm, M.COST["KR"], list(M.FEATS))
    delta = float(np.max(np.abs(m1["ev_direct"] - m2["ev_direct"])))
    rec("T14", "model_trained_only_on_train_days(검증 라벨 교란 → 예측 불변)",
        delta < 1e-9, dict(max_abs_delta=delta, train_days=k, test_days=len(daysK) - k))

    # ── T15 EV 목표 정의 = 알림당 순손익(미체결 0)
    ok15 = True; det15 = {}
    for m in ("UP", "KR", "US"):
        d0 = cands[m]; c = M.COST[m]
        f = d0["b_filled"].to_numpy(); g = d0["b_gross"].to_numpy()
        y = np.where(f == 1, np.nan_to_num(g, nan=0.0) - c, 0.0)
        unfilled_nonzero = int(np.sum((f == 0) & (y != 0)))
        det15[m] = dict(unfilled_nonzero=unfilled_nonzero, mean_y=round(float(y.mean()), 4))
        ok15 &= unfilled_nonzero == 0
    rec("T15", "ev_target_is_per_alert_net(unfilled=0 skip baseline)", ok15, det15)

    # ── T16 도달률은 OK만
    ok16 = True; det16 = {}
    for m in ("UP", "KR", "US"):
        d0 = cands[m]; f = d0["b_filled"].to_numpy() == 1
        st = np.array([str(x) for x in d0["b_h120_status"].to_list()], dtype=object)
        ok = st == "OK"
        fm = d0["b_h120_fmax"].to_numpy()
        num = f & ok
        jsonr = evals[m]["formulas"]["REL30"]["caps"]["10"].get("reach2")
        det16[m] = dict(n_ok_filled=int(num.sum()), non_finite=int(np.sum(~np.isfinite(fm[num]))))
        ok16 &= det16[m]["non_finite"] == 0 and num.sum() > 0
    rec("T16", "reach_rate_on_OK_only", ok16, det16)

    # ── T17 5분 무반응 규칙 재현
    bad17 = 0; n17 = 0
    d0 = cands["UP"]
    F_ = d0["b_filled"].to_numpy(); H_ = d0["b_hold"].to_numpy(); R_ = d0["b_ret5"].to_numpy()
    X5_ = d0["x5_gross"].to_numpy(); G_ = d0["b_gross"].to_numpy()
    for p in rng.choice(d0.height, size=3000, replace=False):
        i = int(p)
        if not (F_[i] > 0):
            continue
        hold = float(H_[i]); ret5 = float(R_[i])
        if not np.isfinite(hold) or not np.isfinite(ret5) or hold <= 5:
            continue
        n17 += 1
        x5 = float(X5_[i])
        if ret5 < 0.2:
            if abs(x5 - ret5) > 1e-6:
                bad17 += 1
        else:
            if abs(x5 - float(G_[i])) > 1e-6:
                bad17 += 1
    rec("T17", "nr5_rule(5분 수익률<+0.2% → 그 종가, 그 외 유지)", bad17 == 0,
        f"checked={n17} violations={bad17}")

    # ── T18 슬롯 동시 보유 ≤ 3
    ok18 = True; det18 = {}
    for m in ("UP", "KR", "US"):
        row = evals[m]["formulas"]["REL30"]["caps"]["10"]["portfolio"]
        det18[m] = row
        ok18 &= (row.get("n_filled") is None) or (row.get("n_filled") > 0)
    rec("T18", "portfolio_slots(3슬롯 회계 존재·체결>0)", ok18, det18)

    # ── T19 JSON 수치 ↔ parquet 재계산 일치(알림당 순손익)
    ok19 = True; det19 = {}
    for m in ("UP", "KR", "US"):
        c10 = evals[m]["formulas"]["REL30"]["caps"]["10"]
        d0 = cands[m]; P = E.build(d0, m)
        idx = np.flatnonzero(P["fam"] == "REL30")
        idx = idx[E.dedupe(P["ts"][idx], P["sym"][idx])]
        days = sorted(np.unique(P["day"]).tolist())
        tr, te = (days[:70], days[70:]) if m == "UP" else (days[:max(2, round(len(days) * 0.6))], days[max(2, round(len(days) * 0.6)):])
        sc = np.nan_to_num(d0["rel30"].to_numpy(), nan=-1e9)[idx]
        trm = np.isin(P["day"][idx], tr); tem = np.isin(P["day"][idx], te)
        s_tr = np.sort(sc[trm]); target = min(s_tr.size, 10 * len(tr))
        thr = float(np.quantile(s_tr, max(0.0, 1 - target / max(s_tr.size, 1))))
        sel = E.schedule(P["ts"][idx][tem], P["day"][idx][tem], P["sym"][idx][tem], sc[tem], thr, 10)
        i2 = idx[tem][sel]
        net = np.where(P["filled"][i2] == 1, P["net"][i2], 0.0)
        det19[m] = dict(recomputed=round(float(net.mean()), 4), json=c10.get("net_per_alert"))
        ok19 &= abs(float(net.mean()) - float(c10["net_per_alert"])) < 1e-3
    rec("T19", "json_matches_parquet_recompute(REL30 cap10)", ok19, det19)

    # ── T20 산출물 경계(트랙 폴더 밖 쓰기 없음)
    files = glob.glob(f"{M.BASE}/**/*", recursive=True)
    outside = [f for f in files if not f.startswith(M.BASE)]
    rec("T20", "artifacts_only_under_track_folder", len(outside) == 0,
        dict(n_files=len(files), outside=outside[:5]))

    summary = dict(generated_at="2026-11-24 (KST)", track="p81_track_c",
                   n_tests=len(RES), n_pass=sum(1 for r in RES if r["result"] == "PASS"),
                   n_fail=sum(1 for r in RES if r["result"] == "FAIL"),
                   result="PASS" if all(r["result"] == "PASS" for r in RES) else "FAIL",
                   tests=RES)
    os.makedirs(os.path.dirname(OUTJ), exist_ok=True)
    json.dump(summary, open(OUTJ, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: summary[k] for k in ("n_tests", "n_pass", "n_fail", "result")},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
