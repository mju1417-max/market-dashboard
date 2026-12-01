import json, sys
R=json.load(open("<WORKSPACE>/research/.pd19/results.json"))
mkt=sys.argv[1]; per=sys.argv[2] if len(sys.argv)>2 else "OOS"
r=R[mkt]
print(f"### {mkt} {per}  (기저 TP {100*r['base'][per.lower()+'_precision']:.2f}% / close기준 {100*r['base'][per.lower()+'_precision_close']:.2f}%)")
hdr="| 기법 | AUC IS | AUC OOS | 예산 | 신호/일 | 적중 | 정밀도 | close기준 | lift(모집단) | 선행≥15분 | 이미 +3%↑ | 재현율 | 리드 중앙 |"
print(hdr); print("|"+"---|"*13)
for m,v in r["methods"].items():
    for b in (5,10,20):
        x=v.get(f"{per}_B{b}",{})
        if not x.get("n"): 
            print(f"| {m} | {v.get('IS_auc') or 0:.3f} | {v.get('OOS_auc') or 0:.3f} | {b}/일 | 0 | – | – | – | – | – | – | – | – |"); continue
        print(f"| {m} | {v['IS_auc']:.3f} | {v['OOS_auc']:.3f} | {b}/일 | {x['n_per_day']:.1f} | {x['tp']} | {100*x['prec']:.1f}% | {100*x['prec_close']:.1f}% | {x['lift_mkt']:.1f}x | {100*x['prec15']:.1f}% | {100*x['ignited']:.0f}% | {100*(x['recall'] or 0):.0f}% | {x['lead_med']} |")
