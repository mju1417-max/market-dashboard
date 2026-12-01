#!/usr/bin/env python3
"""P117 — 3시장 통합 성적표: 13개 기법/모델 1위~13위 (기법 단위로 시장 간 묶음)."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p117")
from lib117 import summ

PRE = "<WORKSPACE>/research/.p117/"
MKTS = ["UP", "KR", "US"]
GROUPS = [f"S{i:02d}" for i in range(1, 11)] + ["mlp", "hgb", "kmeans"]
GNAME = {**{f"S{i:02d}": n for i, n in enumerate(
    ["① 변동성 돌파(래리 윌리엄스)", "② 볼린저 스퀴즈 돌파", "③ RSI/볼린저 과매도 평균회귀", "④ 돈치안/N봉 신고가",
     "⑤ VWAP·거래량 급증 돌파", "⑥ 2차 모멘텀 가속", "⑦ 정배열 눌림목", "⑧ 캔들 패턴(장대양봉·밑꼬리)",
     "⑨ 상대강도/지수 디커플링", "⑩ 저변동 횡보 후 첫 돌파"], start=1)},
    "mlp": "⑪ 다층 신경망(MLP)", "hgb": "⑫ 그래디언트 부스팅", "kmeans": "⑬ KMeans 궤적 군집"}

SUF = sys.argv[1] if len(sys.argv) > 1 else ""
res = {m: json.load(open(PRE + f"{m.lower()}_result{SUF}.json")) for m in MKTS}
td = {m: np.load(PRE + f"{m.lower()}_trades{SUF}.npz", allow_pickle=True) for m in MKTS}


def find(m, g):
    for s in res[m]["strategies"]:
        if s["group"] == g:
            return s
    return None


rows = []
for g in GROUPS:
    rec = {"group": g, "name": GNAME[g], "by_market": {}}
    all_net, all_ex, all_day, all_ep, f_net = [], [], [], [], []
    exits, devs, trials, params = {}, {}, {}, {}
    for k, m in enumerate(MKTS):
        s = find(m, g)
        if s is None:
            continue
        key = s["name"]
        net = td[m][f"{key}||net"]; ex = td[m][f"{key}||ex"]
        day = td[m][f"{key}||day"]; ep = td[m][f"{key}||ep"] + k * 10 ** 9
        fifo = td[m][f"{key}||fifo"]
        all_net.append(net); all_ex.append(ex); all_day.append(day); all_ep.append(ep)
        f_net.append(net[fifo])
        smm = summ(net, ep, day)
        rec["by_market"][m] = {"n": int(len(net)), "net": round(float(net.mean()), 4),
                               "ex": round(float(ex.mean()), 4), "win": round(float((net > 0).mean()), 3),
                               "ci": smm["ci_ep"], "top5day": smm.get("top5day_excl"),
                               "hit5": s["oos"]["hit5"],
                               "exit": s["dev"]["exit"], "variant": key, "params": s["params"],
                               "fifo": round(float(net[fifo].mean()), 4) if fifo.sum() else None,
                               "dev": s["dev"]["dev_net_ep"], "dev_n_ep": s["dev"]["dev_n_ep"]}
        exits[m] = s["dev"]["exit"]; devs[m] = s["dev"]["dev_net_ep"]; trials[m] = s["trials"]
        params[m] = s["params"]
    if not all_net:
        continue
    net = np.concatenate(all_net); ex = np.concatenate(all_ex)
    day = np.concatenate(all_day); ep = np.concatenate(all_ep); f = np.concatenate(f_net)
    sm = summ(net, ep, day); se = summ(ex, ep, day)
    rec.update(n=sm["n"], net=sm["mean"], ci=sm["ci_ep"], ci_day=sm["ci_day"], win=sm["win"],
               top5day=sm.get("top5day_excl"), top3=sm.get("top3_excl"),
               pos_days=f"{sm['pos_days']}/{sm['n_days']}", ex=se["mean"], ex_ci=se["ci_ep"],
               fifo_n=int(len(f)), fifo=round(float(f.mean()), 4) if len(f) else None,
               exits=exits, variants={m: rec["by_market"][m]["variant"] for m in rec["by_market"]},
               dev_nets=devs, trials=trials, params=params,
               market_nets={m: rec["by_market"][m]["net"] for m in rec["by_market"]},
               market_ex={m: rec["by_market"][m]["ex"] for m in rec["by_market"]})
    lo = rec["ci"][0] if rec["ci"] else None
    hi = rec["ci"][1] if rec["ci"] else None
    hi20 = rec["ex_ci"][1] if rec["ex_ci"] else None
    rec["verdict"] = ("통과" if (lo is not None and lo > 0 and (rec["top5day"] or -9) > 0) else
                      "CI양수·상위5일 탈락" if (lo is not None and lo > 0) else
                      "CI0포함" if (lo is not None and lo <= 0 <= hi) else
                      "CI전부음수" if (hi is not None and hi < 0) else "표본부족")
    rows.append(rec)

rows.sort(key=lambda r: -r["net"])
for i, r in enumerate(rows, 1):
    r["rank"] = i

base = {}
for m in MKTS:
    if "baseline" in res[m]:
        b = res[m]["baseline"]["oos"]
        base[m] = {"exit": res[m]["baseline"]["dev"]["exit"], "net": b["ep"].get("mean"),
                   "ci": b["ep"].get("ci_ep"), "ex": b["ex_ep"].get("mean"),
                   "win": b["ep"].get("win"), "n": b["ep"].get("n"),
                   "fifo": b["fifo"].get("mean")}
json.dump({"markets": {m: {k: res[m][k] for k in ("rows", "dev_rows", "oos_rows", "cost",
                                                  "cost_range", "dev_days", "oos_days", "symbols")} for m in MKTS},
           "ranking": rows, "baseline": base},
          open(PRE + f"table{SUF}.json", "w"), ensure_ascii=False, indent=1)

print("| # | 기법/모델 | 선택 규격(UP/KR/US) | 거래 | 순수익/건 % | 95%CI(에피소드) | 적중률 | 시장초과/건 | 3슬롯FIFO | 상위5일제외 | UP | KR | US | 판정 |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for r in rows:
    ci = r["ci"]; cis = f"[{ci[0]:+.3f}, {ci[1]:+.3f}]" if ci and ci[0] is not None else "-"
    exs = "/".join(r["exits"].get(m, "-").replace("/", "·") for m in ("UP", "KR", "US"))
    fmt = lambda x: f"{x:+.3f}" if isinstance(x, (int, float)) and x is not None else "-"
    print(f"| {r['rank']} | {r['name']} | {exs} | {r['n']} | {r['net']:+.3f} | {cis} | {r['win']*100:.1f}% "
          f"| {r['ex']:+.3f} | {fmt(r['fifo'])} | {fmt(r['top5day'])} | {fmt(r['market_nets'].get('UP'))} "
          f"| {fmt(r['market_nets'].get('KR'))} | {fmt(r['market_nets'].get('US'))} | {r['verdict']} |")
print()
for m in MKTS:
    if m in base:
        print("기준선", m, base[m])
