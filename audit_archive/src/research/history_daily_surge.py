#!/usr/bin/env python3
"""history_daily_surge.py — 일봉 2년 데이터에서 '폭등(+10%) 직전 공식'을 실제 매매 규칙으로 검증

history_daily_lab.py 의 지문(전일 피처 → 당일 급등 확률)을 한 단계 더 밀어붙인다.
  · 신호일 i 종가까지의 정보만 사용 → i+1 시가 진입 → i+1 종가 청산(당일 단타) 또는 +10% 목표
  · 라벨: i+1일 +5%/+10% 도달 여부, i+1일 시가→종가 수익률
  · IS(앞 60% 날짜)에서 발굴 → OOS(뒤 40%) + 분기 버킷 부호 일관성으로 검증 (왕복 비용 차감)

사용: python3 research/history_daily_surge.py [--out research/history_daily_surge.json]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "research"))
import history_daily_lab as hl  # noqa: E402

KST = timezone(timedelta(hours=9))
FEATS = ["dry", "contract", "dist_hi252", "dist_lo252", "r20", "r5", "r60", "rsi2", "rsi14", "atrp",
         "vratio", "pos20", "down5", "dist_ma50", "dist_ma200", "rng20", "r1"]
KR_FEAT = {"dry": "거래량 가뭄(5일/50일)", "contract": "변동성 수축비(20일/60일)",
           "dist_hi252": "52주 고점 대비(%)", "dist_lo252": "52주 저점 대비(%)",
           "r20": "20일 수익률(%)", "r5": "5일 수익률(%)", "r60": "60일 수익률(%)",
           "rsi2": "RSI(2)", "rsi14": "RSI(14)", "atrp": "ATR%(14일)",
           "vratio": "거래량/20일평균", "pos20": "20일 레인지 내 위치", "down5": "5일 하락일 비율",
           "dist_ma50": "50일선 대비(%)", "dist_ma200": "200일선 대비(%)",
           "rng20": "일변동폭 표준편차(20일,%)", "r1": "전일 수익률(%)"}


def build(mkt):
    syms = hl.load_market(mkt)
    cost = hl.COST[mkt]
    print(f"[surge:{mkt}] 종목 {len(syms)}", flush=True)
    for sym, s in syms.items():
        s["sym"] = sym
        hl.features(s)
        F = s["F"]; c, o, h = s["c"], s["o"], s["h"]
        n = len(c)
        nxt = np.full(n, np.nan); hit5 = np.zeros(n, np.float32); hit10 = np.zeros(n, np.float32)
        gap = np.full(n, np.nan)
        if n > 1:
            nxt[:n - 1] = (c[1:] / o[1:] - 1.0) * 100.0 - cost       # 다음날 시가→종가 (비용 차감)
            gap[:n - 1] = (o[1:] / c[:-1] - 1.0) * 100.0 - cost       # 오버나이트(종가→다음날 시가)
            hit5[:n - 1] = (h[1:] >= o[1:] * 1.05)
            hit10[:n - 1] = (h[1:] >= o[1:] * 1.10)
        s["nxt"] = nxt
        s["gap"] = gap
        s["hit5"] = hit5
        s["hit10"] = hit10
    dates = sorted({x for s in syms.values() for x in s["d"]})
    didx = {d: i for i, d in enumerate(dates)}
    for s in syms.values():
        s["dayid"] = np.array([didx[d] for d in s["d"]], dtype=np.int32)
    start = 260
    split = start + int((len(dates) - start) * 0.6)
    return syms, dates, split, cost, start


def eval_rule(syms, conds, split, warm=260, key="nxt"):
    n = 0; tot = 0.0; h5 = 0.0; h10 = 0.0
    rets, days = [], []
    for S in syms.values():
        F = S["F"]
        m = np.zeros(len(S["c"]), bool)
        for f, op, thr in conds:
            arr = F[f]
            with np.errstate(invalid="ignore"):
                mm = (arr >= thr) if op == "ge" else (arr <= thr)
            m = mm if not m.any() and f == conds[0][0] else (m & mm)
        m &= np.isfinite(S[key])
        m[:warm] = False
        idx = np.flatnonzero(m)
        if not idx.size:
            continue
        rets.append(S[key][idx]); days.append(S["dayid"][idx])
        h5 += float(S["hit5"][idx].sum()); h10 += float(S["hit10"][idx].sum()); n += idx.size
    if not n:
        return None
    r = np.concatenate(rets); d = np.concatenate(days)
    return dict(n=n, r=r, d=d, hit5=h5 / n * 100, hit10=h10 / n * 100, is_m=d < split)


def summ(res, split, ndates, start, q=5):
    if res is None:
        return None
    r, d, is_m = res["r"], res["d"], res["is_m"]
    width = max((ndates - start) / q, 1)
    bk = np.clip(((d - start) // width).astype(int), 0, q - 1)
    out = dict(n=res["n"], avg=float(r.mean()), med=float(np.median(r)),
               win=float((r > 0).mean() * 100), hit5=res["hit5"], hit10=res["hit10"])
    if is_m.any():
        out.update(n_is=int(is_m.sum()), avg_is=float(r[is_m].mean()))
    if (~is_m).any():
        out.update(n_oos=int((~is_m).sum()), avg_oos=float(r[~is_m].mean()))
    b = []
    for i in range(q):
        s = r[bk == i]
        b.append(dict(n=int(s.size), avg=float(s.mean()) if s.size else None))
    out["buckets"] = b
    out["bucket_pos"] = sum(1 for x in b if x["avg"] is not None and x["avg"] > 0)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "research" / "history_daily_surge.json"))
    a = ap.parse_args(argv)
    t0 = time.time()
    report = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"), markets={})
    for mkt in ("US", "KR"):
        syms, dates, split, cost, start = build(mkt)
        ndates = len(dates)
        # 기준선
        base = eval_rule(syms, [("r1", "ge", -1e9)], split)
        bsg = eval_rule(syms, [("r1", "ge", -1e9)], split, key="gap")
        bsg_s = summ(bsg, split, ndates, start)
        print(f"[surge:{mkt}] 오버나이트(종가→다음날 시가) 기준선 {bsg_s['avg']:+.3f}% "
              f"(IS {bsg_s['avg_is']:+.3f} OOS {bsg_s['avg_oos']:+.3f})", flush=True)
        bs = summ(base, split, ndates, start)
        print(f"[surge:{mkt}] 기간 {dates[0]}~{dates[-1]} 거래가능 {dates[start]}~ IS<{dates[split]} 기준선: "
              f"다음날 시가→종가 {bs['avg']:+.3f}% / +5%도달 {bs['hit5']:.2f}% / +10%도달 {bs['hit10']:.2f}% "
              f"(IS {bs['avg_is']:+.3f} OOS {bs['avg_oos']:+.3f})", flush=True)
        # 지문 표: 각 피처 5분위 → 다음날 +10% 도달률과 기대수익
        fp = []
        for f in FEATS:
            vals = []; ys = []; rs = []
            for S in syms.values():
                arr = S["F"][f]
                ok = np.isfinite(arr) & np.isfinite(S["nxt"])
                ok[:260] = False
                idx = np.flatnonzero(ok)
                vals.append(arr[idx]); ys.append(S["hit10"][idx]); rs.append(S["nxt"][idx])
            v = np.concatenate(vals); y = np.concatenate(ys); rr = np.concatenate(rs)
            if v.size < 2000:
                continue
            qs = np.percentile(v, [20, 40, 60, 80])
            edges = [(-np.inf, qs[0]), (qs[0], qs[1]), (qs[1], qs[2]), (qs[2], qs[3]), (qs[3], np.inf)]
            tags = ["P0-20", "P20-40", "P40-60", "P60-80", "P80-100"]
            rows = []
            for (lo, hi), tg in zip(edges, tags):
                m = (v >= lo) & (v < hi)
                rows.append(dict(bucket=tg, n=int(m.sum()),
                                 hit10=float(y[m].mean() * 100) if m.any() else None,
                                 avg=float(rr[m].mean()) if m.any() else None))
            base_hit = float(y.mean() * 100)
            for r_ in rows:
                r_["lift"] = round(r_["hit10"] / base_hit, 2) if r_["hit10"] and base_hit else None
            fp.append(dict(feat=f, kr=KR_FEAT.get(f, f), base_hit10=base_hit, rows=rows))
        fp.sort(key=lambda x: -max((r["lift"] or 0) for r in x["rows"]))
        print(f"[surge:{mkt}] 지문 lift 상위:",
              [(x["feat"], max((r["lift"] or 0) for r in x["rows"])) for x in fp[:6]], flush=True)
        # 규칙 탐색
        conds = []
        for x in fp[:10]:
            v = None
            for S in list(syms.values())[:400]:
                arr = S["F"][x["feat"]]
                ok = np.isfinite(arr) & np.isfinite(S["nxt"]); ok[:260] = False
                arr = arr[ok]
                v = arr if v is None else np.concatenate([v, arr])
            if v is None or v.size < 2000:
                continue
            qs = np.percentile(v, [10, 25, 50, 75, 90])
            best = max(x["rows"], key=lambda r: (r["lift"] or 0) if r["hit10"] else 0)
            upper = best["bucket"] in ("P60-80", "P80-100")
            cand = [(x["feat"], "ge", float(qq)) for qq in (qs[3], qs[4])] if upper else \
                   [(x["feat"], "le", float(qq)) for qq in (qs[1], qs[0])]
            for c in cand:
                sel = float(((v >= c[2]) if c[1] == "ge" else (v <= c[2])).mean())
                if 0.02 <= sel <= 0.35:
                    conds.append(c)
        conds = list(dict.fromkeys(conds))
        singles = []
        for c in conds:
            st = summ(eval_rule(syms, [c], split), split, ndates, start)
            if st and st["n"] >= 500:
                singles.append(([c], st))
        singles.sort(key=lambda x: -x[1]["avg_is"] if "avg_is" in x[1] else 0)
        pairs = []
        for i in range(min(len(singles), 8)):
            for j in range(i + 1, min(len(singles), 8)):
                cs = singles[i][0] + singles[j][0]
                st = summ(eval_rule(syms, cs, split), split, ndates, start)
                if st and st["n"] >= 300:
                    pairs.append((cs, st))
        pairs.sort(key=lambda x: -x[1]["avg_is"] if "avg_is" in x[1] else 0)
        passed, failed = [], []
        for cs, st in singles + pairs:
            ok = (st.get("n_is", 0) >= 200 and st.get("avg_is", -9) > 0
                  and st.get("n_oos", 0) >= 150 and st.get("avg_oos", -9) > 0
                  and st["bucket_pos"] >= 4)
            rec = dict(rule=[f"{f} {op} {thr:.4f}" for f, op, thr in cs],
                       **{k: v for k, v in st.items() if k != "buckets"}, buckets=st["buckets"])
            (passed if ok else failed).append(rec)
        passed.sort(key=lambda r: -r["avg_oos"])

        # ── 오버나이트(종가 매수 → 다음날 시가 매도) 규칙 탐색 — 같은 조건 라이브러리
        ovn = []
        for c in conds:
            st = summ(eval_rule(syms, [c], split, key="gap"), split, ndates, start)
            if st and st["n"] >= 500:
                ovn.append(([c], st))
        ovn.sort(key=lambda x: -x[1]["avg_is"] if "avg_is" in x[1] else 0)
        ovn_pairs = []
        for i in range(min(len(ovn), 8)):
            for j in range(i + 1, min(len(ovn), 8)):
                cs = ovn[i][0] + ovn[j][0]
                st = summ(eval_rule(syms, cs, split, key="gap"), split, ndates, start)
                if st and st["n"] >= 300:
                    ovn_pairs.append((cs, st))
        ovn_pairs.sort(key=lambda x: -x[1]["avg_is"] if "avg_is" in x[1] else 0)
        ovn_pass, ovn_fail = [], []
        for cs, st in ovn + ovn_pairs:
            ok = (st.get("n_is", 0) >= 200 and st.get("avg_is", -9) > 0
                  and st.get("n_oos", 0) >= 150 and st.get("avg_oos", -9) > 0
                  and st["bucket_pos"] >= 4)
            rec = dict(rule=[f"{f} {op} {thr:.4f}" for f, op, thr in cs],
                       **{k: v for k, v in st.items() if k != "buckets"}, buckets=st["buckets"])
            (ovn_pass if ok else ovn_fail).append(rec)
        ovn_pass.sort(key=lambda r: -r["avg_oos"])
        ovn_base = summ(eval_rule(syms, [("r1", "ge", -1e9)], split, key="gap"), split, ndates, start)
        print(f"[surge:{mkt}] 오버나이트 규칙: 단일 {len(ovn)} 조합 {len(ovn_pairs)} → 통과 {len(ovn_pass)}", flush=True)
        for r in ovn_pass[:5]:
            print(f"   OVN PASS {' & '.join(r['rule'])} n={r['n']} avg={r['avg']:+.3f}% "
                  f"IS={r['avg_is']:+.3f} OOS={r['avg_oos']:+.3f} bk={r['bucket_pos']}/5", flush=True)
        print(f"[surge:{mkt}] 단일 {len(singles)} · 조합 {len(pairs)} → 통과 {len(passed)}", flush=True)
        for r in passed[:6]:
            print(f"   PASS {' & '.join(r['rule'])} n={r['n']} avg={r['avg']:+.3f}% win={r['win']:.1f}% "
                  f"IS={r['avg_is']:+.3f} OOS={r['avg_oos']:+.3f} bk={r['bucket_pos']}/5 "
                  f"hit10={r['hit10']:.2f}%(기준 {bs['hit10']:.2f}%)", flush=True)
        for r in sorted(failed, key=lambda r: -r["avg"])[:4]:
            print(f"   fail {' & '.join(r['rule'])} n={r['n']} avg={r['avg']:+.3f}% "
                  f"IS={r['avg_is']:+.3f} OOS={r['avg_oos']:+.3f} bk={r['bucket_pos']}/5", flush=True)
        report["markets"][mkt] = dict(symbols=len(syms), dates=[dates[0], dates[-1]], n_dates=ndates,
                                      split_date=dates[split], cost=cost, baseline=bs,
                                      baseline_overnight=ovn_base,
                                      fingerprint=fp, passed=passed[:10], failed=failed[:15],
                                      overnight_passed=ovn_pass[:8], overnight_failed=ovn_fail[:10],
                                      n_singles=len(singles), n_pairs=len(pairs), n_ovn=len(ovn))
    Path(a.out).write_text(json.dumps(report, ensure_ascii=False, indent=1))
    print(f"[surge] done {a.out} ({time.time()-t0:.0f}s)")


if __name__ == "__main__":
    main()
