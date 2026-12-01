#!/usr/bin/env python3
"""P123v2 독립 재현 검증 — 캐시를 거치지 않고 원천 bars.db 부터 KR 챔피언 규칙을 다시 계산한다."""
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
sys.path.insert(0, "<WORKSPACE>/research/.p119")
sys.path.insert(0, "<WORKSPACE>/research/.p120")

import condgate as CG   # noqa: E402
import feat2            # noqa: E402
import gp_symbolic as G  # noqa: E402
import lib119 as L19    # noqa: E402
import lib120 as P      # noqa: E402
import lib123 as L      # noqa: E402

mk = sys.argv[1] if len(sys.argv) > 1 else "KR"
CONDS = eval(sys.argv[2]) if len(sys.argv) > 2 else [("breadth24", "<=", 0.12782),
                                                     ("idx_ma60", "<=", -0.122528)]
TREE = eval(sys.argv[3]) if len(sys.argv) > 3 else ("u", "sign_sqrt",
                                                    ("b", "sub",
                                                     ("b", "sub", ("f", feat2.NAMES2.index("atr24")),
                                                      ("b", "max", ("f", feat2.NAMES2.index("liq_z")),
                                                       ("f", feat2.NAMES2.index("mtf_align")))),
                                                     ("f", feat2.NAMES2.index("pos120"))))
Q = float(sys.argv[4]) if len(sys.argv) > 4 else 5.0

t0 = time.time()
import sqlite3
con = sqlite3.connect(f"file:{L19.DB}?mode=ro", uri=True)
idxmap = L19.index_map(con, mk)
d = L19.load(mk, "1h", con)
con.close()
F, _day = L19.compute(d, idxmap)
F2, names = feat2.append(F, d)
base = np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])
vol = P.hourly_volume(mk)
fill = P.fill_ok_hourly(d, vol, base)
fwd = L19.forward(d)                      # 원천에서 전방 손익 직접 계산(캐시 미사용)
d.update(mfe=fwd["mfe"], term=fwd["term"], entry=fwd["entry"])
pay, _h, ok = P.payoff_hourly(d, 72, 10)[:3]
sp = P.split_hourly(d["ts"])
cost = P.COST[mk]
dev_rows = np.flatnonzero(sp["dev1"] & base & ok)
rng = np.random.default_rng(3)
med = np.nanmedian(F2[dev_rows], axis=0)
iqr = np.nanpercentile(F2[dev_rows], 75, axis=0) - np.nanpercentile(F2[dev_rows], 25, axis=0)
iqr = np.where(np.isfinite(iqr) & (iqr > 1e-9), iqr, 1.0)
med = np.where(np.isfinite(med), med, 0.0)
print("prep %.1fs rows=%d dev1=%d" % (time.time() - t0, len(d["c"]), len(dev_rows)))

oos = np.flatnonzero(sp["oos"] & base & fill)
m = CG.apply(F2, names, oos, CONDS)
sel_rows = oos[m]
print("필터 통과(OOS) 행 %d, 발생 ts %d, 일 %d" % (len(sel_rows), len(np.unique(d["ts"][sel_rows])),
                                            len(np.unique(d["ts"][sel_rows] // 86400))))
X = np.clip(np.nan_to_num((F2[sel_rows] - med) / iqr, nan=0.0, posinf=8.0, neginf=-8.0), -8, 8)
cols = [np.ascontiguousarray(X[:, i]) for i in range(X.shape[1])]
sc = np.asarray(G.ev(TREE, cols), np.float32)
rk = L.rank_ts(sc, d["ts"][sel_rows], np.isfinite(sc))
keep = np.isfinite(rk) & (rk >= 1.0 - Q / 100.0)
idx = P.episodes(sel_rows[keep], d["sym"], d["ts"], 72)
net, _e, ets = L19.exact(idx, d, 72, 10, None, cost)
good = ~np.isnan(net)
idx, net, ets = idx[good], net[good], ets[good]
days = d["ts"][idx] // 86400
s = CG.stats(net, days, n_boot=2000)
print("선택 %d → 에피소드 %d" % (int(keep.sum()), len(idx)))
print("OOS n=%d 평균 %+.4f CI [%+.4f, %+.4f] 승률 %.3f 일수 %d 상위5일제외 %+.4f" %
      (s["n"], s["mean"], s["ci_lo"], s["ci_hi"], s["win"], s["days"], s["ex5"] or 0))
u, inv = np.unique(days, return_inverse=True)
c = np.bincount(inv, weights=net)
drop = set(np.argsort(c)[-5:].tolist())
keepm = ~np.isin(inv, list(drop))
q = np.quantile(days, np.linspace(0, 1, 4))
for k in range(3):
    lo = int(np.floor(q[k])) + (0 if k == 0 else 1)
    hi = int(np.floor(q[k + 1]))
    mm = (days >= lo) & (days <= hi)
    print("  블록%d n=%d 평균 %+.4f" % (k, int(mm.sum()), float(np.mean(net[mm])) if mm.any() else 0))
print("총 %.1fs" % (time.time() - t0))
