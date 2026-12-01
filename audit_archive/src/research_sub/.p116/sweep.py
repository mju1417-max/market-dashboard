#!/usr/bin/env python3
"""P116 5단계 — 시장 × 호라이즌 × TP 스윕(재개형). 각 설정 1줄 JSONL append.
사용: python3 sweep.py MKT [budget_sec]
"""
import numpy as np, json, sys, os, time
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS


def run_one(mkt, hn, H, tp):
    r = A.mine(mkt, H, tp, None, top_single=25, top_pair=8, min_ep_dev=30, min_ep_pair=25, nq=5)
    rows = []
    for x in r.get("single_oos", []):
        rows.append(dict(kind="single",
                         rule=f"{x['rule']['f']}{'<=' if x['rule']['dir']=='le' else '>='}{x['rule']['q']}",
                         dev=x["rule"]["dev"], dev_ex=x["rule"]["dev_ex"], n_dev=x["rule"]["n_dev"],
                         oos=x["oos"], oos_ex=x["oos_ex"], ci=x["ci_ep"], n=x["oos_n"],
                         top3=x.get("top3"), top5day=x.get("top5day"), ev=x.get("oos_ev"),
                         pos_days=x.get("pos_days")))
    for x in r.get("pair_oos", []):
        rows.append(dict(kind="pair",
                         rule=f"{x['rule']['a']}{'<=' if x['rule']['ad']=='le' else '>='}{x['rule']['aq']} & {x['rule']['b']}{'<=' if x['rule']['bd']=='le' else '>='}{x['rule']['bq']}",
                         dev=x["rule"]["dev"], dev_ex=x["rule"]["dev_ex"], n_dev=x["rule"]["n_dev"],
                         oos=x["oos"], oos_ex=x["oos_ex"], ci=x["ci_ep"], n=x["oos_n"],
                         top3=x.get("top3"), top5day=x.get("top5day"), pos_days=x.get("pos_days")))
    rows.sort(key=lambda z: -z["oos"])
    pos = [z for z in rows if z["oos"] > 0]
    cip = [z for z in pos if z["ci"] and z["ci"][0] is not None and z["ci"][0] > 0]
    return dict(mkt=mkt, H=hn, tp=tp, n_rules=r["n_rules"], n_pairs=r["n_pairs"], n_dev=r["n_dev"], n_oos=r["n_oos"],
                tested=len(rows), n_pos=len(pos), n_cipos=len(cip), rows=rows)


if __name__ == "__main__":
    mkt = sys.argv[1]
    budget = float(sys.argv[2]) if len(sys.argv) > 2 else 240
    fp = P116 + f"sweeprows_{mkt}.jsonl"
    done = set()
    if os.path.exists(fp):
        for ln in open(fp):
            try:
                d = json.loads(ln)
                done.add((d["H"], d["tp"]))
            except Exception:
                pass
    t0 = time.time()
    for hn, H in HS.items():
        for tp in (5, 8, 10):
            if (hn, tp) in done:
                continue
            if time.time() - t0 > budget:
                print("budget reached; resume later", flush=True)
                sys.exit(0)
            r = run_one(mkt, hn, H, tp)
            with open(fp, "a") as f:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
            print(mkt, hn, "tp", tp, "tested", r["tested"], "pos", r["n_pos"], "cipos", r["n_cipos"],
                  "best", r["rows"][0]["oos"] if r["rows"] else None, round(time.time() - t0, 1), flush=True)
    print(mkt, "ALL DONE", flush=True)
