#!/usr/bin/env python3
"""7차 KR — 수급·공시·시장상태 설명력, 오경보 예산별 비교, 진입기준 순열검정, 낙관편향 점검."""
import json, pickle, sqlite3, itertools
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1, H2 = DAYS6[:3], DAYS6[3:]
DAY0 = {d: int(datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=KST).timestamp()) for d in DAYS6}
NPERM = 5000


def day_of(t):
    return datetime.fromtimestamp(t + 9 * 3600, timezone.utc).strftime("%Y-%m-%d")


def prev_days(d, n=5):
    i = DAYS6.index(d) if d in DAYS6 else None
    all_days = sorted(set(DAYS6))
    return [x for x in all_days if x < d][-n:]


def fisher_p(a, b, c, d):
    """2x2 Fisher exact (two-sided) — 작은 표본 정확검정."""
    from math import comb
    n = a + b + c + d
    row1, col1 = a + b, a + c
    def pr(x):
        return comb(row1, x) * comb(n - row1, col1 - x) / comb(n, col1)
    p0 = pr(a)
    tot = 0.0
    lo = max(0, col1 - (n - row1)); hi = min(row1, col1)
    for x in range(lo, hi + 1):
        px = pr(x)
        if px <= p0 + 1e-12:
            tot += px
    return min(1.0, tot)


def mw_p(x, y):
    """Mann-Whitney U 정규근사(동순위 보정) 양측 p."""
    import math
    x = list(map(float, x)); y = list(map(float, y))
    n1, n2 = len(x), len(y)
    allv = sorted([(v, 0) for v in x] + [(v, 1) for v in y])
    ranks = {}
    i = 0; rank = 0
    while i < len(allv):
        j = i
        while j + 1 < len(allv) and allv[j + 1][0] == allv[i][0]:
            j += 1
        r = (i + j) / 2 + 1
        for k in range(i, j + 1):
            ranks.setdefault((allv[k][0], allv[k][1]), []).append(r)
        i = j + 1
    r1 = sum(ranks[(v, 0)][0] for v in x)
    u = r1 - n1 * (n1 + 1) / 2
    mu = n1 * n2 / 2
    # tie correction
    vals = [v for v, _ in allv]
    tie = 0
    i = 0
    while i < len(vals):
        j = i
        while j + 1 < len(vals) and vals[j + 1] == vals[i]:
            j += 1
        t = j - i + 1
        tie += t ** 3 - t
        i = j + 1
    sd = math.sqrt(n1 * n2 / 12 * ((n1 + n2 + 1) - tie / ((n1 + n2) * (n1 + n2 - 1))))
    if sd == 0:
        return 1.0
    z = (u - mu) / sd
    return float(math.erfc(abs(z) / math.sqrt(2)))


def main():
    cache = pickle.load(open(OUT + "/cache.pkl", "rb"))
    data = cache["data"]
    sig = pickle.load(open(OUT + "/signals.pkl", "rb"))
    res = {}

    # ---------- 1) kr_alpha 수급·공시 + 시장상태 ----------
    ka = sqlite3.connect("file:<WORKSPACE>/research/kr_alpha.db?mode=ro", uri=True)
    sup = {}
    for s, d, f, o, ind, fh, cl, vol in ka.execute(
            "SELECT symbol,date,foreign_net,organ_net,indiv_net,foreign_hold_ratio,close,volume FROM supply"):
        sup.setdefault(s.split(".")[0], {})[d] = (f or 0.0, o or 0.0, ind or 0.0, vol or 0.0)
    disc = {}
    for s, dt, title in ka.execute("SELECT symbol,dt,title FROM disc"):
        disc.setdefault(s.split(".")[0], []).append((dt[:10], title or ""))
    uni = {s: (m, n) for s, m, n in ka.execute("SELECT symbol,market,name FROM universe")}
    # 시장 상태: 유니버스 동일가중 일간수익률·상승비율 (전일 기준, PIT)
    daily = {}
    for s, d, cl in ka.execute("SELECT symbol,date,close FROM daily WHERE date>='2026-10-20'"):
        daily.setdefault(d, []).append(cl)
    mret = {}
    dd = sorted(daily)
    for i, d in enumerate(dd[1:], 1):
        prev = dict(ka.execute("SELECT symbol,close FROM daily WHERE date=?", (dd[i - 1],)).fetchall())
        cur = dict(ka.execute("SELECT symbol,close FROM daily WHERE date=?", (d,)).fetchall())
        rets = [cur[s] / prev[s] - 1 for s in cur if s in prev and prev[s] and cur[s]]
        mret[d] = (float(np.mean(rets)) * 100 if rets else None, float(np.mean([r > 0 for r in rets])) * 100 if rets else None)
    ka.close()
    # 1분봉 기반 장중 시장 폭(신호 30분 전, 상승 종목 비율)
    up = {}; tot = {}
    for sym, a in data.items():
        ts = a[:, 0].astype(np.int64); c = a[:, 4]
        for k in range(30, len(ts)):
            d = day_of(int(ts[k]))
            if d not in DAY0:
                continue
            t = int(ts[k])
            j = int(np.searchsorted(ts, t - 1800, "right")) - 1
            if j < 0 or ts[j] < t - 2700 or c[j] <= 0 or c[k] <= 0:
                continue
            key = (d, (t + 9 * 3600) // 300)  # 5분 버킷
            tot[key] = tot.get(key, 0) + 1
            if c[k] > c[j]:
                up[key] = up.get(key, 0) + 1

    KW = {"유상증자": "rights_issue", "최대주주": "owner_change", "공급계약": "supply_contract",
          "실적": "earnings", "전환사채": "cb", "자사주": "buyback", "소각": "retire"}
    rows = []
    for r in sig["ACCEL"]:
        sym6 = r["symbol"].split(".")[0]
        d = r["day"]
        feats = {"hit5": int(r["hit5"])}
        sp = sup.get(sym6, {})
        pdays = prev_days(d, 5)
        p1 = pdays[-1] if pdays else None
        f1, o1, i1, v1 = sp.get(p1, (None, None, None, None))
        feats["supply_avail"] = int(f1 is not None)
        feats["foreign_net_pct_vol"] = round(100 * f1 / v1, 3) if v1 else None
        feats["organ_net_pct_vol"] = round(100 * o1 / v1, 3) if v1 else None
        feats["foreign_pos"] = None if f1 is None else int(f1 > 0)
        feats["organ_pos"] = None if o1 is None else int(o1 > 0)
        feats["both_pos"] = None if f1 is None else int(f1 > 0 and o1 > 0)
        f5 = sum(sp.get(x, (0, 0, 0, 0))[0] for x in pdays); v5 = sum(sp.get(x, (0, 0, 0, 0))[3] for x in pdays)
        feats["foreign_5d_pct_vol"] = round(100 * f5 / v5, 3) if v5 else None
        feats["foreign_5d_pos"] = None if not v5 else int(f5 > 0)
        dl = [x for x in disc.get(sym6, []) if x[0] < d and x[0] >= (pdays[0] if len(pdays) >= 3 else "2026-01-01")]
        feats["disc_3d"] = len(dl)
        feats["disc_kw"] = sorted({KW[k] for _, t in dl for k in KW if k in t})
        feats["disc_kw_n"] = len(feats["disc_kw"])
        feats["mkt_prev_ret_pct"] = None if p1 not in mret else mret[p1][0]
        feats["mkt_prev_up_ratio_pct"] = None if p1 not in mret else mret[p1][1]
        key = (d, (r["ts"] + 9 * 3600) // 300)
        feats["breadth_30m_pct"] = round(100 * up.get(key, 0) / tot[key], 1) if tot.get(key) else None
        rows.append({**r, **feats})
    res["alpha_features"] = {"n": len(rows), "supply_available_pct": round(100 * float(np.mean([x["supply_avail"] for x in rows])), 1),
                             "disc_any_pct": round(100 * float(np.mean([x["disc_3d"] > 0 for x in rows])), 1),
                             "breadth_available_pct": round(100 * float(np.mean([x["breadth_30m_pct"] is not None for x in rows])), 1)}

    # 단변량 검정
    tests = []
    def add(name, xs, ys, kind):
        x = [v for v, h in zip(xs, ys) if v is not None and h == 1]
        y = [v for v, h in zip(xs, ys) if v is not None and h == 0]
        if kind == "bin":
            a = int(sum(x)); b = len(x) - a          # 적중: 특성=1 / 특성=0
            c = int(sum(y)); d_ = len(y) - c          # 오경보: 특성=1 / 특성=0
            p = fisher_p(a, b, c, d_)
            tests.append({"feature": name, "kind": "rate",
                          "with": {"hit": a, "miss": c, "n": a + c, "rate_pct": round(100 * a / max(a + c, 1), 1)},
                          "without": {"hit": b, "miss": d_, "n": b + d_, "rate_pct": round(100 * b / max(b + d_, 1), 1)},
                          "p": round(p, 4), "n": a + b + c + d_})
        else:
            p = mw_p(x, y) if len(x) > 3 and len(y) > 3 else None
            tests.append({"feature": name, "kind": "median", "median_hit": round(float(np.median(x)), 3) if x else None,
                          "median_miss": round(float(np.median(y)), 3) if y else None,
                          "p": None if p is None else round(p, 4), "n": len(x) + len(y)})
    ys = [r["hit5"] for r in rows]
    for f in ("foreign_pos", "organ_pos", "both_pos", "foreign_5d_pos"):
        add(f, [r[f] for r in rows], ys, "bin")
    add("disc_any", [int(r["disc_3d"] > 0) for r in rows], ys, "bin")
    add("disc_kw_any", [int(r["disc_kw_n"] > 0) for r in rows], ys, "bin")
    add("mkt_prev_up", [None if r["mkt_prev_ret_pct"] is None else int(r["mkt_prev_ret_pct"] > 0) for r in rows], ys, "bin")
    add("breadth_50", [None if r["breadth_30m_pct"] is None else int(r["breadth_30m_pct"] >= 50) for r in rows], ys, "bin")
    for f in ("foreign_net_pct_vol", "foreign_5d_pct_vol", "mkt_prev_ret_pct", "breadth_30m_pct", "ret5", "vol5_over_vol60", "cov60"):
        add(f, [r[f] for r in rows], ys, "num")
    # BH-FDR
    ps = [(t["feature"], t["p"]) for t in tests if t["p"] is not None]
    ps_sorted = sorted(ps, key=lambda x: x[1]); m = len(ps_sorted); prev = 1.0; bh = {}
    for rank, (f, p) in reversed(list(enumerate(ps_sorted, 1))):
        prev = min(prev, p * m / rank); bh[f] = prev
    for t in tests:
        t["p_bh"] = round(bh.get(t["feature"], 1.0), 4) if t["feature"] in bh else None
    res["univariate"] = {"family_m": m, "tests": tests}

    # 로지스틱(3특성) — 표본내/5겹 교차
    def fit_logit(X, y, l2=1.0, it=400, lr=0.5):
        X = np.column_stack([np.ones(len(X)), X]); w = np.zeros(X.shape[1])
        for _ in range(it):
            z = X @ w; p = 1 / (1 + np.exp(-z))
            g = X.T @ (p - y) / len(y) + l2 * np.r_[0, w[1:]] / len(y)
            w -= lr * g
        return w
    def auc(y, s):
        order = np.argsort(s); ranks = np.empty(len(s)); ranks[order] = np.arange(1, len(s) + 1)
        n1 = y.sum(); n0 = len(y) - n1
        return (ranks[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0) if n1 and n0 else None
    feats = ["ret5", "breadth_30m_pct", "foreign_5d_pct_vol"]
    sub = [r for r in rows if all(r[f] is not None for f in feats)]
    X = np.array([[r[f] for f in feats] for r in sub], dtype=float)
    X = (X - X.mean(0)) / np.maximum(X.std(0), 1e-9)
    y = np.array([r["hit5"] for r in sub], dtype=float)
    w = fit_logit(X, y)
    s = 1 / (1 + np.exp(-np.column_stack([np.ones(len(X)), X]) @ w))
    auc_in = round(auc(y, s), 3)
    cv = []
    for d in DAYS6:
        tr = np.array([r["day"] != d for r in sub]); te = ~tr
        if te.sum() < 10 or y[tr].sum() < 3:
            continue
        w2 = fit_logit(X[tr], y[tr])
        s2 = 1 / (1 + np.exp(-np.column_stack([np.ones(te.sum()), X[te]]) @ w2))
        a = auc(y[te], s2)
        if a is not None:
            cv.append(a)
    rng = np.random.default_rng(7)
    null_auc = []
    for _ in range(200):
        yp = rng.permutation(y)
        wp = fit_logit(X, yp)
        sp = 1 / (1 + np.exp(-np.column_stack([np.ones(len(X)), X]) @ wp))
        a = auc(yp, sp)
        if a is not None:
            null_auc.append(a)
    null_auc = np.array(null_auc)
    res["logit"] = {"features": feats, "n": len(sub), "positives": int(y.sum()),
                    "auc_in_sample": auc_in, "auc_perm_p": round(float((null_auc >= auc_in).mean()), 3),
                    "auc_lodo_mean": round(float(np.mean(cv)), 3) if cv else None,
                    "auc_lodo_folds": [round(float(x), 3) for x in cv],
                    "coef": {f: round(float(c), 3) for f, c in zip(feats, w[1:])},
                    "label": "estimate (표본내 + LODO, 6일·66적중 → 신뢰구간 넓음)"}

    # ---------- 2) 오경보 예산 비교 ----------
    def budget(rules, budget):
        out = {}
        for name, (rows_, score) in rules.items():
            per_day = {}
            for r in rows_:
                per_day.setdefault(r["day"], []).append(r)
            tp_sum = 0; sig_sum = 0; fp_sum = 0
            for d, rr in per_day.items():
                rr = sorted(rr, key=lambda x: -score(x))
                tp = fp = 0
                for x in rr:
                    if x["hit5"]:
                        tp += 1
                    else:
                        if fp >= budget:
                            break
                        fp += 1
                tp_sum += tp; fp_sum += fp; sig_sum += tp + fp
            out[name] = {"hits_per_day": round(tp_sum / 6, 2), "fp_per_day": round(fp_sum / 6, 2),
                         "signals_per_day": round(sig_sum / 6, 2),
                         "hit_rate_pct": round(100 * tp_sum / max(sig_sum, 1), 1)}
        return out
    acc = [r for r in rows]
    s3 = sig["S3"]
    vol = sig["VOL3X"]
    filt = [r for r in acc if r["hit5"] or True]
    filt_trend = [r for r in acc if (r["prior60"] is not None and r["prior60"] > 0) and r["dist_high_pct"] > -1.0]
    filt_supply = [r for r in acc if r.get("foreign_5d_pos") == 1 and (r["prior60"] is not None and r["prior60"] > 0)]
    rules = {
        "ACCEL": (acc, lambda x: x["ret5"]),
        "ACCEL+trend": (filt_trend, lambda x: x["ret5"]),
        "ACCEL+trend+수급5일": (filt_supply, lambda x: x["ret5"]),
        "KR_S3": (s3, lambda x: abs(x["ret5"]) + abs(x["prior15"])),
        "VOL3X": (vol, lambda x: x["vol5_over_vol60"]),
    }
    res["budget"] = {str(b): budget(rules, b) for b in (5, 10, 20)}
    res["budget_note"] = ("각 날짜에서 점수 내림차순으로 신호를 채택하되 그날 오경보가 예산에 도달하면 중단. "
                          "점수는 미적합(전략 규칙값)이며, ACCEL은 5분 급등폭(ret5), S3는 급등·눌림 크기, VOL3X는 거래량비. "
                          "예산 미구속(신호 자체가 예산보다 적은 날)은 전량 채택.")

    # ---------- 3) 진입기준 순열검정(+5% 도달) ----------
    rng = np.random.default_rng(20261120)
    def hit_at(a, t):
        ts = a[:, 0].astype(np.int64); h = a[:, 2]; c = a[:, 4]
        j = int(np.searchsorted(ts, t, "left"))
        if j >= len(ts) or ts[j] != t:
            return 0
        c0 = c[j] if c[j] > 0 else None
        if not c0:
            return 0
        k0 = int(np.searchsorted(ts, t + 900, "left")); k1 = int(np.searchsorted(ts, t + 3600, "right"))
        if k0 >= k1:
            return 0
        return int(float(h[k0:k1].max()) / c0 - 1.0 >= 0.05)
    perm_entry = {}
    for w, ds in (("H1", H1), ("H2", H2), ("ALL", DAYS6)):
        by = {}
        for r in acc:
            if r["day"] in ds:
                by.setdefault(r["symbol"], []).append(r)
        obs = sum(r["hit5"] for r in acc if r["day"] in ds)
        tab = {}
        for s, rr in by.items():
            a = data[s]
            tab[s] = [sum(hit_at(a, DAY0[ds[(ds.index(x["day"]) + k) % len(ds)]] + ((x["ts"] + 9 * 3600) % 86400)) for x in rr) for k in (1, 2)]
        syms = list(by)
        vals = np.array([sum(tab[s][int(rng.integers(0, 2))] for s in syms) for _ in range(NPERM)])
        perm_entry[w] = {"observed_hit5": obs, "null_mean": round(float(vals.mean()), 2), "null_sd": round(float(vals.std()), 2),
                         "null_max": int(vals.max()), "p_exact": round((int((vals >= obs).sum()) + 1) / (NPERM + 1), 5),
                         "lift": round(obs / float(vals.mean()), 2) if vals.mean() > 0 else None, "perms": NPERM}
    res["permutation_entry"] = perm_entry

    # ---------- 4) 분할·낙관편향 ----------
    def rate(rs):
        n = len(rs); h = sum(r["hit5"] for r in rs)
        return {"n": n, "hit": h, "rate_pct": round(100 * h / n, 1) if n else None}
    res["split"] = {
        "H1": rate([r for r in acc if r["day"] in H1]), "H2": rate([r for r in acc if r["day"] in H2]),
        "two_proportion_z": None,
        "prior_R6_split": "6차는 11-10~13(4일)/11-16~18(3일)로 나눴고 11-10은 356종목만 수집된 부분일 → H1 비율 왜곡",
        "reuse": "H1·H2 모두 6차 연구에서 사용됨(임계값·사건정의 탐색). 7차 필터도 같은 6일에 맞춰 선택 → 미사용 홀드아웃 없음",
        "only_clean_test": "2026-11-19 이후 실시간 전진검증",
        "label": "replay/in-sample"}
    for f, thr in (("ret5>=5", 5.0), ("ret5>=3", 3.0), ("prior60>0", 0.0)):
        if f.startswith("ret5"):
            rs = [r for r in acc if r["ret5"] >= thr]
        else:
            rs = [r for r in acc if r["prior60"] is not None and r["prior60"] > 0]
        res["split"][f] = rate(rs)
    # leave-one-day-out for ret5>=5 필터
    lodo = {}
    for d in DAYS6:
        rs = [r for r in acc if r["ret5"] >= 5 and r["day"] != d]
        n = len(rs); h = sum(r["hit5"] for r in rs)
        lodo[d] = {"n": n, "rate_pct": round(100 * h / n, 1) if n else None}
    res["split"]["ret5>=5_LODO"] = lodo
    res["signals_with_features"] = rows

    with open(OUT + "/alpha.json", "w", encoding="utf-8") as f:
        json.dump({k: v for k, v in res.items() if k != "signals_with_features"}, f, ensure_ascii=False, indent=1)
    print(json.dumps(res["alpha_features"], ensure_ascii=False, indent=1))
    print(json.dumps(res["univariate"], ensure_ascii=False, indent=1))
    print(json.dumps(res["logit"], ensure_ascii=False, indent=1))
    print(json.dumps(res["budget"], ensure_ascii=False, indent=1))
    print(json.dumps(res["permutation_entry"], ensure_ascii=False, indent=1))
    print(json.dumps(res["split"], ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
