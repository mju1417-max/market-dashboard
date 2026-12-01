#!/usr/bin/env python3
"""P117 — chunk 병합 + 시장 데이터셋(시간 정렬) + dev/OOS 분할 정의."""
import numpy as np, glob, os, json, sys

PRE = "<WORKSPACE>/research/.p117/"


def merge(mkt):
    fs = sorted(glob.glob(PRE + f"chunk_{mkt.lower()}_*.npz"))
    Fs, Ls, Ss, Ds, Ts = [], [], [], [], []
    for f in fs:
        z = np.load(f)
        Fs.append(z["F"]); Ls.append(z["L"]); Ss.append(z["sym"])
        Ds.append(z["day"]); Ts.append(z["ts"])
    F = np.vstack(Fs); L = np.vstack(Ls); sym = np.concatenate(Ss)
    day = np.concatenate(Ds); ts = np.concatenate(Ts)
    # day는 ts에서 다시 계산(청크 저장 시 인덱스 오류 방지)
    if mkt == "US":
        day = (ts // 86400).astype(np.int32)
    else:
        day = ((ts + 9 * 3600) // 86400).astype(np.int32)
    o = np.argsort(ts, kind="stable")
    F, L, sym, day, ts = F[o], L[o], sym[o], day[o], ts[o]
    np.savez(PRE + f"{mkt.lower()}_ds.npz", F=F, L=L, sym=sym, day=day, ts=ts)
    # 날짜별 건수
    import datetime as dt
    ud, cnt = np.unique(day, return_counts=True)
    days = {str(dt.date(1970, 1, 1) + dt.timedelta(days=int(d))): int(c) for d, c in zip(ud, cnt)}
    print(mkt, "rows", len(F), "symbols", len(np.unique(sym)), "days", len(ud))
    for k, v in days.items():
        print("   ", k, v)
    return days


if __name__ == "__main__":
    out = {}
    for m in sys.argv[1:]:
        out[m] = merge(m)
    json.dump(out, open(PRE + "census_days.json", "w"), indent=1)
