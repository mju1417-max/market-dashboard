import json, sys
R=json.load(open("<WORKSPACE>/research/.pd19/results.json"))
SEL=["ACCEL","Z2.5","ZVOL2.5","SEQ3","WAVE_K5","WAVE_SHAPE","ACCELxWAVE","Z2.5VxWAVE","WAVE_T0.75"]
for mkt in ["UP","KR","US"]:
    r=R[mkt]
    print(f"\n#### {mkt} — IS/OOS 예산별\n")
    print("| 기법 | 구간 | 예산 | 신호/일 | 적중 | 정밀도 | close기준 | lift | 선행≥15분 | 급등중(+) | 재현율 | 리드중앙 |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for m in SEL:
        if m not in r["methods"]: continue
        v=r["methods"][m]
        for per in ("IS","OOS"):
            for b in (5,10,20):
                x=v[f"{per}_B{b}"]
                if not x.get("n"):
                    print(f"| {m} | {per} | {b}/일 | 0 | – | – | – | – | – | – | – | – |"); continue
                print(f"| {m} | {per} | {b}/일 | {x['n_per_day']:.1f} | {x['tp']} | {100*x['prec']:.1f}% | {100*x['prec_close']:.1f}% | {x['lift_mkt']:.1f}x | {100*x['prec15']:.1f}% | {100*x['ignited']:.0f}% | {100*(x['recall'] or 0):.0f}% | {x['lead_med']} |")
