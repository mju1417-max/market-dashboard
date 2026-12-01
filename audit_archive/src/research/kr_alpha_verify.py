#!/usr/bin/env python3
"""
독립 교차검증 — 한국장 수급·재료 규칙의 초과수익이 '진짜 알파'인지 '유니버스 효과'인지 가른다.

핵심 장치
 1) 크기별 기준선: 같은 날 같은 시총구간(1,000억↑ / 미만) 종목들의 동일가중 기대수익을 기준으로 삼는다.
    → 대형주가 지수보다 잘 가는 것만으로 생기는 착시를 제거.
 2) 대조군: 같은 가격 패턴에서 수급/공시 조건만 뺀 규칙과 직접 비교(증분 알파 측정).
 3) 날짜 블록 부트스트랩: 20일 중복 보유로 부풀려진 t값을 날짜 재표집으로 다시 계산.
 4) 시드 고정·별도 코드 경로(kr_alpha_strategies.py와 독립 구현).

사용: python3 research/kr_alpha_verify.py
"""
import json
import math
import random
import sqlite3
import statistics as st
from collections import defaultdict

DB = "research/kr_alpha.db"
COST = 0.41
HOLDS = (5, 10, 20)
random.seed(20261118)


def num(x):
    return x if x is not None else None


def load():
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    bars = {}
    cur = None
    arr = None
    for sym, d, o, h, l, cl, v in c.execute(
            "SELECT symbol,date,open,high,low,close,volume FROM daily ORDER BY symbol,date"):
        if sym != cur:
            cur = sym
            arr = {"d": [], "o": [], "h": [], "l": [], "c": [], "v": []}
            bars[sym] = arr
        arr["d"].append(d); arr["o"].append(o); arr["h"].append(h); arr["l"].append(l); arr["c"].append(cl); arr["v"].append(v)
    sup = {}
    for sym, d, f, o in c.execute("SELECT symbol,date,foreign_net,organ_net FROM supply"):
        sup[(sym, d)] = (f, o)
    disc = defaultdict(set)
    POS = ("공급계약", "단일판매", "수주", "납품", "임상", "허가", "승인", "기술이전", "라이선스", "자사주",
           "자기주식", "무상증자", "주식분할", "실적", "영업이익", "흑자", "최대주주", "특허", "계약",
           "수출", "품목허가", "타법인주식", "신규시설")
    NEG = ("유상증자", "전환사채", "교환사채", "신주인수권", "감자", "횡령", "배임", "소송", "관리종목",
           "불성실공시", "상장폐지", "대량보유")
    for sym, dt, title in c.execute("SELECT symbol,dt,title FROM disc"):
        if any(k in title for k in NEG):
            continue
        if any(k in title for k in POS):
            disc[sym].add(dt[:10])
    mc = {s: (m or 0) for s, m in c.execute("SELECT symbol,market_cap FROM universe")}
    c.close()
    return bars, sup, disc, mc


def main():
    bars, sup, disc, mc = load()
    print(f"종목 {len(bars)} · 수급키 {len(sup):,} · 공시보유 {len(disc):,}")

    # ---------------- 1) 크기별 기준선 ----------------
    fwd = {}          # (sym, i) -> {h: r}
    size = {}
    for sym, b in bars.items():
        n = len(b["c"])
        if n < 140:
            continue
        s = 1 if mc.get(sym, 0) >= 1_000 else 0
        size[sym] = s
        for i in range(61, n - 1):
            e = b["c"][i + 1]
            if not e or e <= 0:
                continue
            bad = False
            for j in range(i + 2, min(i + max(HOLDS) + 1, n)):
                if b["c"][j - 1] > 0 and abs(b["c"][j] / b["c"][j - 1] - 1) > 0.32:
                    bad = True
                    break
            if bad:
                continue
            d = {}
            for h in HOLDS:
                if i + h < n:
                    r = (b["c"][i + h] / e - 1) * 100 - COST
                    if -70 < r < 150:
                        d[h] = r
            if d:
                fwd[(sym, i)] = d
    print("산출 표본", f"{len(fwd):,}")

    base_all = {h: defaultdict(list) for h in HOLDS}
    base_size = {h: defaultdict(lambda: defaultdict(list)) for h in HOLDS}
    for (sym, i), d in fwd.items():
        date = bars[sym]["d"][i]
        for h, r in d.items():
            base_all[h][date].append(r)
            base_size[h][size[sym]][date].append(r)
    BA = {h: {d: st.mean(v) for d, v in dd.items()} for h, dd in base_all.items()}
    BS = {h: {s: {d: st.mean(v) for d, v in dd.items()} for s, dd in base_size[h].items()} for h in HOLDS}

    # 크기 프리미엄(대형 - 소형, 같은 날)
    for h in HOLDS:
        diffs = [BS[h][1][d] - BS[h][0][d] for d in BS[h][1] if d in BS[h][0]]
        print(f"h={h:2d} 대형-소형 20일 기준선 격차 평균 {st.mean(diffs):+.2f}%p (일수 {len(diffs)})")

    # ---------------- 2) 규칙 정의 (독립 구현) ----------------
    def pat(b, i, k=10, lo=-10, hi=-3):
        if i < 21:
            return False
        mx = max(b["h"][i - k + 1:i + 1])
        ma = sum(b["c"][i - 19:i + 1]) / 20.0
        if b["c"][i] < ma or mx <= 0:
            return False
        dd = (b["c"][i] / mx - 1) * 100
        return lo <= dd <= hi

    def fnet(sym, b, i, k=5):
        tot = 0.0
        vol = 0.0
        for j in range(i - k + 1, i + 1):
            x = sup.get((sym, b["d"][j]))
            if not x or x[0] is None:
                return None
            tot += x[0]
            vol += b["v"][j]
        return tot / vol * 100 if vol > 0 else None

    rules = {
        "A_눌림목+외인순매수+시총1천억": lambda sym, b, i: (
            mc.get(sym, 0) >= 1000 and pat(b, i) and (fnet(sym, b, i) or -1) > 0),
        "A0_눌림목만+시총1천억(대조)": lambda sym, b, i: (
            mc.get(sym, 0) >= 1000 and pat(b, i)),
        "A1_눌림목+수급데이터만(부호무관)": lambda sym, b, i: (
            mc.get(sym, 0) >= 1000 and pat(b, i) and fnet(sym, b, i) is not None),
        "B_호재공시익일": lambda sym, b, i: b["d"][i] in disc.get(sym, ()),
        "B0_공시없는날(대조)": lambda sym, b, i: (i > 0 and b["d"][i] not in disc.get(sym, ())) and
        (fnet(sym, b, i) is not None),
        "C_눌림목+외인+20일보유(엄격)": lambda sym, b, i: (
            mc.get(sym, 0) >= 1000 and pat(b, i, 10, -18, -6) and (fnet(sym, b, i) or -1) > 0.5),
    }

    out = {}
    for name, fn in rules.items():
        rows = []
        for sym, b in bars.items():
            if (sym, 0) not in fwd and sym not in size:
                continue
            n = len(b["c"])
            for i in range(61, n - 1):
                if (sym, i) not in fwd:
                    continue
                try:
                    if not fn(sym, b, i):
                        continue
                except Exception:
                    continue
                rows.append((sym, i, b["d"][i]))
        res = {"n": len(rows), "by_hold": {}}
        for h in HOLDS:
            tr = [(sym, i, d) for sym, i, d in rows if h in fwd[(sym, i)]]
            if not tr:
                continue
            rs = [fwd[(sym, i)][h] for sym, i, d in tr]
            ex_all = [fwd[(sym, i)][h] - BA[h].get(d, 0.0) for sym, i, d in tr]
            ex_size = [fwd[(sym, i)][h] - BS[h][size[sym]].get(d, 0.0) for sym, i, d in tr]
            # 날짜 블록 부트스트랩(중복보유 상관 반영)
            byday = defaultdict(list)
            for (sym, i, d), e in zip(tr, ex_size):
                byday[d].append(e)
            days = list(byday)
            means = [st.mean(byday[d]) for d in days]
            boots = []
            for _ in range(2000):
                samp = random.choices(means, k=len(means))
                boots.append(st.mean(samp))
            boots.sort()
            lo, hi = boots[int(0.025 * len(boots))], boots[int(0.975 * len(boots))]
            dates = sorted(days)
            cut = int(len(dates) * 0.6)
            is_d, oos_d = set(dates[:cut]), set(dates[cut:])
            res["by_hold"][h] = {
                "n": len(tr), "days": len(days),
                "net": st.mean(rs), "med": st.median(rs),
                "win": sum(1 for r in rs if r > 0) / len(rs),
                "ex_all": st.mean(ex_all), "ex_size": st.mean(ex_size),
                "ex_size_med": st.median(ex_size),
                "boot_ci": [lo, hi],
                "is_ex_size": st.mean([fwd[(sym, i)][h] - BS[h][size[sym]].get(d, 0.0)
                                       for sym, i, d in tr if d in is_d]) if cut else None,
                "oos_ex_size": st.mean([fwd[(sym, i)][h] - BS[h][size[sym]].get(d, 0.0)
                                        for sym, i, d in tr if d in oos_d]) if cut < len(dates) else None,
            }
        out[name] = res
        print(f"\n[{name}] n={res['n']:,}")
        for h, v in res["by_hold"].items():
            print(f"  h={h:2d} n={v['n']:6d} 일수={v['days']:3d} 순수익={v['net']:+.2f} 중간={v['med']:+.2f} "
                  f"승률={v['win']*100:3.0f}% | 초과(전체기준)={v['ex_all']:+.2f} "
                  f"초과(크기기준)={v['ex_size']:+.2f} CI[{v['boot_ci'][0]:+.2f},{v['boot_ci'][1]:+.2f}] "
                  f"IS={v['is_ex_size'] or 0:+.2f} OOS={v['oos_ex_size'] or 0:+.2f}")

    out["_size_premium"] = {h: st.mean([BS[h][1][d] - BS[h][0][d] for d in BS[h][1] if d in BS[h][0]]) for h in HOLDS}
    json.dump(out, open("research/kr_alpha_verify.json", "w"), ensure_ascii=False, default=str, indent=1)
    print("\nsaved research/kr_alpha_verify.json")


if __name__ == "__main__":
    main()
