#!/usr/bin/env python3
"""verify_gen3.py — 3세대 후보 규칙 독립 교차검증

`strategy_lab.py`와 코드 경로를 공유하지 않는 재구현으로 후보의 n·승률·평균 순손익을 다시 계산하고,
랩(`strategy_lab_{MKT}.json`) 값과 자동 비교한다.
  랩    : 분 격자(nd×W) + cummax/ffill + sliding_window_view + 버킷 집계
  검증  : 관측봉 배열 + searchsorted 시간창 + 누적합/bincount, 진입·청산가도 실제 관측봉 기준

검증 대상
  UP_MR120 / UP_MR60 : 업비트 intraday_pos ≤ 0.15 & ret60 ≤ −1.5% → 120분 / 60분  (주 후보)
  US_DIP120 / US_DIP240 : 미국 ret30 ≤ −2% & 양봉 & breadth60 ≤ 0.35 → 120분 / 240분
  US_DIP0_120        : 위에서 시장폭 필터를 뺀 것 (필터 기여도 확인)
  KR_DIP30           : 한국 ret30 ≤ −3% & accel15 ≥ 2 & 양봉 → 30분 (음성 대조군)

각 규칙: 진입 지연 D=3·5, 비용 민감도, 일별 분해.
사용: python3 research/verify_gen3.py
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
LAB = ROOT / "research" / ".lab"
os.environ.setdefault("SQLITE_TMPDIR", str(LAB))

CFG = {
    "US": dict(db=ROOT / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", off=-5 * 3600, base=240, W=960, cost=0.10,
               liq=1.0e6, mkt_liq=1.0e6, min_day=0.40, tcol="epoch"),
    "KR": dict(db=ROOT / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", off=9 * 3600, base=540, W=390, cost=0.41,
               liq=3.0e8, mkt_liq=1.0e8, min_day=0.40, tcol="epoch"),
    "UP": dict(db=ROOT / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", off=9 * 3600, base=0, W=1440, cost=0.20,
               liq=1.0e7, mkt_liq=5.0e7, min_day=0.15, tcol="text"),
}

RULES = [
    dict(id="UP_MR120", mkt="UP", hold=120, name="업비트 pos≤0.15 & ret60≤−1.5 → 120분",
         lab_name="장중 저점 매수(intraday_pos≤0.15, ret60≤−1.5)", lab_pol="f120"),
    dict(id="UP_MR60", mkt="UP", hold=60, name="업비트 pos≤0.15 & ret60≤−1.5 → 60분",
         lab_name="장중 저점 매수(intraday_pos≤0.15, ret60≤−1.5)", lab_pol="f60"),
    dict(id="US_DIP0_120", mkt="US", hold=120, name="미국 ret30≤−2 & 양봉 → 120분(시장필터 없음)",
         lab_name="급락 −2%(ret30)+양봉 전환", lab_pol="f120"),
    dict(id="US_DIP120", mkt="US", hold=120, name="미국 ret30≤−2 & 양봉 & breadth60≤0.35 → 120분",
         lab_name="급락 −2%(ret30)+양봉 전환 · 시장폭붕괴(상승비율≤0.35)",
         lab_pol="f120"),
    dict(id="US_DIP240R", mkt="US", hold=240, rth=True, name="미국 dip+breadth → 240분, 정규장 16:00 강제청산",
         lab_name=None, lab_pol=None),
    dict(id="US_DIP240", mkt="US", hold=240, name="미국 ret30≤−2 & 양봉 & breadth60≤0.35 → 240분",
         lab_name="급락 −2%(ret30)+양봉 전환 · 시장폭붕괴(상승비율≤0.35)",
         lab_pol="f240"),
    dict(id="KR_DIP30", mkt="KR", hold=30, name="한국 ret30≤−3 & accel15≥2 & 양봉 → 30분(대조군)",
         lab_name="급락 −3%+거래대금 2배+양봉", lab_pol="f30"),
]


def load_market(mkt):
    c = CFG[mkt]
    conn = sqlite3.connect(f"file:{c['db']}?mode=ro", uri=True)
    conn.execute("PRAGMA cache_size=-120000")
    syms = [r[0] for r in conn.execute(f"SELECT {c['key']} FROM fetch_log ORDER BY 1")]
    expr = "CAST(strftime('%s', ts_utc) AS INTEGER)" if c["tcol"] == "text" else "ts_utc"
    tq = f"({expr} + ({c['off']}))"
    rows = conn.execute(
        f"SELECT CAST({tq}/86400 AS INTEGER) d, COUNT(*) FROM candles_1m GROUP BY d ORDER BY d").fetchall()
    cnt = {int(d): int(n) for d, n in rows if n}
    ref = float(np.median(sorted(cnt.values())[-5:]))
    days = [d for d, n in sorted(cnt.items()) if n >= c["min_day"] * ref]
    dayset = {d: i for i, d in enumerate(days)}
    out = {}
    for sym in syms:
        r = conn.execute(
            f"SELECT {tq} t, open, high, low, close, volume FROM candles_1m "
            f"WHERE {c['key']}=? ORDER BY t", (sym,)).fetchall()
        if not r:
            continue
        arr = np.asarray(r, np.float64)
        di = np.array([dayset.get(int(x), -1) for x in np.floor(arr[:, 0] / 86400)])
        col = np.floor((arr[:, 0] % 86400) / 60).astype(np.int64) - c["base"]
        ok = (di >= 0) & (col >= 0) & (col < c["W"])
        if not ok.any():
            continue
        arr, di, col = arr[ok], di[ok].astype(np.int32), col[ok].astype(np.int32)
        flat = di.astype(np.int64) * c["W"] + col
        _, pos = np.unique(flat, return_index=True)
        pos = np.sort(pos)
        out[sym] = dict(day=di[pos], col=col[pos], o=arr[pos, 1], h=arr[pos, 2],
                        l=arr[pos, 3], c=arr[pos, 4], v=arr[pos, 5])
    conn.close()
    return dict(syms=out, days=days, nd=len(days), W=c["W"], cfg=c)


def features(b, W):
    day, col = b["day"], b["col"]
    c, o, h, l, v = b["c"], b["o"], b["h"], b["l"], b["v"]
    n = len(col)
    key = day.astype(np.int64) * W + col

    def back(delta):
        j = np.searchsorted(key, key - delta, side="right") - 1
        j2 = np.clip(j, 0, n - 1)
        same = (j >= 0) & (day[j2] == day) & (col[j2] <= col - delta)
        return np.where(same, c[j2], np.nan)

    F = dict(ret15=(c / back(15) - 1) * 100, ret30=(c / back(30) - 1) * 100,
             ret60=(c / back(60) - 1) * 100, up=(c > o))
    pos = np.full(n, np.nan)
    to60 = np.full(n, np.nan)
    t15 = np.full(n, np.nan)
    t60p = np.full(n, np.nan)
    starts = np.r_[0, np.flatnonzero(np.diff(day) != 0) + 1, n]
    for a, z in zip(starts[:-1], starts[1:]):
        sl = slice(a, z)
        hh = np.maximum.accumulate(h[sl])
        ll = np.minimum.accumulate(l[sl])
        pos[sl] = (c[sl] - ll) / np.maximum(hh - ll, 1e-9)
        cs = np.concatenate([[0.0], np.cumsum(c[sl] * v[sl])])
        cols = col[sl]
        jj = np.arange(len(cols))
        i60 = np.searchsorted(cols, cols - 59, side="left")
        to60[sl] = np.where(cols >= 59, cs[jj + 1] - cs[i60], np.nan)
        i15 = np.searchsorted(cols, cols - 14, side="left")
        t15[sl] = np.where(cols >= 14, cs[jj + 1] - cs[i15], np.nan)
        i0 = np.searchsorted(cols, cols - 119, side="left")
        i1 = np.searchsorted(cols, cols - 60, side="right")
        t60p[sl] = np.where(cols >= 119, cs[i1] - cs[i0], np.nan)
    F["pos"] = pos
    F["to60"] = to60
    F["accel15"] = t15 / np.maximum(t60p / 4.0, 1e-9)
    return F


def build_breadth(M):
    """시장 상승비율(breadth60) — 유동·관측봉의 ret60 부호 비율"""
    c = M["cfg"]
    nd, W = M["nd"], M["W"]
    cols, vals = [], []
    for sym, b in M["syms"].items():
        F = features(b, W)
        # 랩과 같은 모집단: 진입 가능(3분 뒤 관측/ffill 시가 > 0) 후보봉
        key = b["day"].astype(np.int64) * W + b["col"]
        j = np.searchsorted(key, key + 3, side="right") - 1
        j2 = np.clip(j, 0, len(key) - 1)
        ent = np.where((j >= 0) & (b["col"][j2] == b["col"] + 3), b["o"][j2], b["c"][j2])
        m = (np.isfinite(F["to60"]) & (F["to60"] >= c["mkt_liq"]) & np.isfinite(F["ret60"])
             & (b["col"] >= 6) & (b["col"] <= W - 31) & np.isfinite(ent) & (ent > 0))
        if m.any():
            cols.append((b["day"].astype(np.int64) * W + b["col"])[m])
            vals.append(F["ret60"][m])
    cols = np.concatenate(cols)
    vals = np.concatenate(vals)
    ncol = nd * W
    cnt = np.bincount(cols, minlength=ncol)
    npos = np.bincount(cols, weights=(vals > 0).astype(float), minlength=ncol)
    br = np.where(cnt > 0, npos / np.maximum(cnt, 1), np.nan)
    return br


def signal_of(rid, F, liq, breadth=None, b=None, W=0):
    ok = np.isfinite(F["to60"]) & (F["to60"] >= liq)
    if rid.startswith("UP"):
        return ok & (F["pos"] <= 0.15) & (F["ret60"] <= -1.5)
    if rid.startswith("KR"):
        return ok & (F["ret30"] <= -3.0) & (F["accel15"] >= 2.0) & F["up"]
    if rid.startswith("US_DIP0"):
        return ok & (F["ret30"] <= -2.0) & F["up"]
    if rid.startswith("US_DIP"):
        g = b["day"].astype(np.int64) * W + b["col"]
        return ok & (F["ret30"] <= -2.0) & F["up"] & (breadth[g] <= 0.35)
    return np.zeros(len(ok), bool)


def run_market(mkt, breadth=None):
    M = load_market(mkt)
    W, cfg = M["W"], M["cfg"]
    rules = [r for r in RULES if r["mkt"] == mkt]
    recs = {(r["id"], D): [] for r in rules for D in (3, 5)}
    for sym, b in M["syms"].items():
        F = features(b, W)
        day, col = b["day"], b["col"]
        starts = np.r_[0, np.flatnonzero(np.diff(day) != 0) + 1, len(col)]
        gcol = day.astype(np.int64) * W + col
        for r in rules:
            sig = signal_of(r["id"], F, cfg["liq"], breadth, b, W)
            idx = np.flatnonzero(sig)
            if len(idx) == 0:
                continue
            keep, last = [], -10 ** 9
            for i in idx:
                if int(gcol[i]) - last >= 30:
                    keep.append(i)
                    last = int(gcol[i])
            for i in keep:
                d0 = int(np.searchsorted(starts, i, side="right") - 1)
                a, z = int(starts[d0]), int(starts[d0 + 1])
                cols_blk = col[a:z]
                for D in (3, 5):
                    ec = int(col[i]) + D
                    xc = ec + r["hold"]
                    if r.get("rth") and mkt == "US":
                        xc = min(xc, 389)          # 16:00 ET (= col 390) 이후 첫 봉 전 강제청산
                    if xc > W - 1:
                        continue
                    j = int(np.searchsorted(cols_blk, ec, side="right") - 1)
                    k = int(np.searchsorted(cols_blk, xc, side="right") - 1)
                    if j < 0 or k < 0:
                        continue
                    e = b["o"][a + j] if cols_blk[j] == ec else b["c"][a + j]
                    x = b["c"][a + k]
                    if not (e > 0 and x > 0):
                        continue
                    recs[(r["id"], D)].append((sym, int(col[i]), int(day[i]), (x / e - 1) * 100))
    return M, recs


def summarize(lst, M, cost, split):
    if not lst:
        return None
    a = np.array([r[3] for r in lst]) - cost
    day = np.array([r[2] for r in lst])
    col = np.array([r[1] for r in lst])
    out = dict(n=int(len(a)), win=round(float((a > 0).mean()), 4), ev=round(float(a.mean()), 4),
               med=round(float(np.median(a)), 4), n_sym=int(len(set(r[0] for r in lst))),
               pf=round(float(a[a > 0].sum() / -a[a < 0].sum()), 2) if (a < 0).any() else None,
               t=round(float(a.mean() / (a.std(ddof=1) / np.sqrt(len(a)))), 2) if len(a) > 2 else None)
    bk = day * 100 + col // 30
    ub, inv = np.unique(bk, return_inverse=True)
    bm = np.bincount(inv, weights=a) / np.bincount(inv)
    out["n_buckets"] = int(len(ub))
    out["t_bucket"] = round(float(bm.mean() / (bm.std(ddof=1) / np.sqrt(len(bm)))), 2) if len(bm) > 2 else None
    out["by_day"] = {str(M["days"][d]): dict(n=int((day == d).sum()), ev=round(float(a[day == d].mean()), 3))
                     for d in np.unique(day)}
    for key, m in (("is_", day < split), ("oos", day >= split)):
        v = a[m]
        out[key] = dict(n=int(len(v)), win=round(float((v > 0).mean()), 4) if len(v) else None,
                        ev=round(float(v.mean()), 4) if len(v) else None,
                        t=round(float(v.mean() / (v.std(ddof=1) / np.sqrt(len(v)))), 2) if len(v) > 2 else None)
    return out


def main():
    t0 = time.time()
    res, sens, cmp = [], [], []
    for mkt in ("US", "UP", "KR"):
        br = build_breadth(load_market(mkt))
        M, recs = run_market(mkt, br)
        split = max(1, int(round(M["nd"] * 0.6)))
        lab = json.loads((ROOT / "research" / f"strategy_lab_{mkt}.json").read_text())
        print(f"\n[{mkt}] days={M['days']} IS<{split} · {time.time()-t0:.0f}s")
        for (rid, D), lst in recs.items():
            r = next(x for x in RULES if x["id"] == rid)
            st = summarize(lst, M, M["cfg"]["cost"], split)
            if not st:
                continue
            st.update(rule=r["name"], rid=rid, mkt=mkt, delay=D, hold=r["hold"],
                      cost=M["cfg"]["cost"], is_days=M["days"][:split], oos_days=M["days"][split:])
            res.append(st)
            print(f"  {rid:10s} D={D} n={st['n']:>5} 승{st['win']*100:5.1f}% ev{st['ev']:+6.3f} "
                  f"PF{st['pf']} t{st['t']} 버킷{st['n_buckets']} tB{st['t_bucket']}")
            print(f"      IS {st['is_']}")
            print(f"      OOS {st['oos']}")
            print(f"      by_day {st['by_day']}")
            if D == 3:
                for cost in (0.05, 0.10, 0.20, 0.30, 0.41):
                    s2 = summarize(lst, M, cost, split)
                    sens.append(dict(rid=rid, cost=cost, ev=s2["ev"], win=s2["win"], t=s2["t"]))
                # 랩과 비교
                rule = next((x for x in lab["rules"] if x["name"] == r["lab_name"]), None) if r["lab_name"] else None
                if rule and r["lab_pol"] in rule["res"]:
                    lv = rule["res"][r["lab_pol"]]
                    cmp.append(dict(mkt=mkt, rid=rid, lab=dict(is_=lv["is_"], oos=lv["oos"], all_=lv["all_"]),
                                    ver=dict(is_=st["is_"], oos=st["oos"], all_=st)))
    p = ROOT / "research" / "verify_gen3.json"
    p.write_text(json.dumps(dict(results=res, cost_sensitivity=sens, lab_vs_verify=cmp),
                            ensure_ascii=False, indent=1))
    print("\n== 랩 ↔ 검증 대조 (D=3)")
    for c in cmp:
        for tag in ("is_", "oos", "all_"):
            L, V = c["lab"][tag], c["ver"][tag]
            if not L or not V:
                continue
            print(f"  {c['rid']:10s} {tag:4s} 랩 n={L['n']:>5} ev={L['ev']:+.3f} 승={L['win']*100:4.1f}% "
                  f"| 검증 n={V['n']:>5} ev={V['ev']:+.3f} 승={V['win']*100:4.1f}% "
                  f"| 차이 n{V['n']-L['n']:+d} ev{V['ev']-L['ev']:+.3f}")
    print("\n-- 비용 민감도 (D=3)")
    for s in sens:
        print(f"  {s['rid']:10s} cost {s['cost']:.2f}% → ev {s['ev']:+.3f} 승{s['win']*100:4.1f}% t{s['t']}")
    print(f"[verify] saved {p} · {time.time()-t0:.0f}s")


if __name__ == "__main__":
    main()
