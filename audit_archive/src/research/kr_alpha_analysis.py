#!/usr/bin/env python3
"""
한국장 수급·재료 기반 급등 해법 분석 엔진.

DB: research/kr_alpha.db (kr_alpha_collect.py가 모은 네이버 일봉·수급·공시)
출력: research/kr_alpha_results.json + 콘솔 요약

서브커맨드
  fingerprint : ① 실제 급등 표본 300건의 직전 수급·재료·일봉 지문 ② 일봉 +10% 급등 이벤트 전수 지문
  strategies  : ② 한국장 실전 기법 성적표 (OOS 시간분할 + 날짜 버킷, 왕복 0.41% 차감)

비용: 왕복 0.41% (매수·매도 수수료+세금+슬리피지 가정). 진입 = 신호일 다음날 시가.
"""
import argparse
import json
import math
import sqlite3
import statistics as st
from collections import defaultdict

DB = "research/kr_alpha.db"
COST = 0.41                      # 왕복 %
KR_DISC_POS = ("공급계약", "단일판매", "수주", "납품", "임상", "허가", "승인", "기술이전",
               "라이선스", "자사주", "자기주식", "무상증자", "주식분할", "실적", "영업이익",
               "흑자", "최대주주", "특허", "투자의견", "계약", "수출", "국책과제", "품목허가")
KR_DISC_NEG = ("유상증자", "전환사채", "교환사채", "신주인수권", "감자", "횡령", "배임",
               "소송", "관리종목", "불성실공시", "상장폐지", "대량보유", "주주총회소집")
KR_DISC_ROUTINE = ("분기보고서", "사업보고서", "반기보고서", "기업설명회", "의결권", "주주총회",
                   "지배구조", "IR", "IR개최", "정기공시", "증권신고서", "일괄신고")


# ------------------------------------------------------------------ load
def load_bars(c):
    """symbol -> {'d':[date], 'o':[...], ...} 오름차순."""
    data = defaultdict(lambda: {"d": [], "o": [], "h": [], "l": [], "c": [], "v": []})
    for sym, d, o, h, l, cl, v in c.execute(
            "SELECT symbol,date,open,high,low,close,volume FROM daily ORDER BY symbol,date"):
        r = data[sym]
        r["d"].append(d); r["o"].append(o); r["h"].append(h)
        r["l"].append(l); r["c"].append(cl); r["v"].append(v)
    return data


def load_supply(c):
    """(symbol,date) -> dict(f,o,i,fh)"""
    s = {}
    for sym, d, f, o, i, fh, cl, v in c.execute(
            "SELECT symbol,date,foreign_net,organ_net,indiv_net,foreign_hold_ratio,close,volume FROM supply"):
        s[(sym, d)] = {"f": f, "o": o, "i": i, "fh": fh}
    return s


def load_disc(c):
    out = defaultdict(list)   # symbol -> [(date, title, cls)]
    for sym, dt, title in c.execute("SELECT symbol,dt,title FROM disc"):
        d = dt[:10]
        cls = "neutral"
        if any(k in title for k in KR_DISC_NEG):
            cls = "neg"
        elif any(k in title for k in KR_DISC_POS):
            cls = "pos"
        elif any(k in title for k in KR_DISC_ROUTINE):
            cls = "routine"
        out[sym].append((d, dt[11:16], title, cls))
    for k in out:
        out[k].sort()
    return out


def load_meta(c):
    return {s: (n, m, mc, tv) for s, n, m, mc, tv in
            c.execute("SELECT symbol,name,market,market_cap,trading_value FROM universe")}


# ------------------------------------------------------------------ helpers
def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def med(xs):
    xs = [x for x in xs if x is not None]
    return st.median(xs) if xs else None


def tstat(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 3:
        return None
    m, sd = sum(xs) / len(xs), st.pstdev(xs)
    if sd == 0:
        return None
    return m / (sd / math.sqrt(len(xs)))


def pf(xs):
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x < 0)
    if l == 0:
        return None if g == 0 else 99.0
    return g / l


def fmt(x, nd=2):
    return "n/a" if x is None else f"{x:.{nd}f}"


class Bars:
    """한 종목의 지표 사전계산."""

    def __init__(self, sym, r, supply, disc, meta):
        self.sym = sym
        self.d, self.o, self.h, self.l, self.c, self.v = r["d"], r["o"], r["h"], r["l"], r["c"], r["v"]
        self.n = len(self.d)
        self.supply, self.disc, self.meta = supply, disc, meta
        self.val = [self.c[i] * self.v[i] for i in range(self.n)]
        self.ret = [None] * self.n
        for i in range(1, self.n):
            if self.c[i - 1] > 0:
                self.ret[i] = (self.c[i] / self.c[i - 1] - 1) * 100
        # 액면분할·병합 등 기업행위 아티팩트(|일간|>32%) 제거 표시
        self.bad = [False] * self.n
        for i in range(1, self.n):
            if self.ret[i] is not None and abs(self.ret[i]) > 32:
                self.bad[i] = True
                self.ret[i] = None

    def ma(self, i, w, field=None):
        if i - w + 1 < 0:
            return None
        arr = self.c if field is None else field
        return sum(arr[i - w + 1:i + 1]) / w

    def maxh(self, i, w):
        if i - w + 1 < 0:
            return None
        return max(self.h[i - w + 1:i + 1])

    def minl(self, i, w):
        if i - w + 1 < 0:
            return None
        return min(self.l[i - w + 1:i + 1])

    def sup(self, i, k=1):
        """최근 k거래일 누적 수급을 같은 기간 거래량으로 정규화(%)."""
        if i - k + 1 < 0:
            return None
        fs, os_, vol = [], [], 0.0
        for j in range(i - k + 1, i + 1):
            s = self.supply.get((self.sym, self.d[j]))
            if s is None or s["f"] is None:
                return None
            fs.append(s["f"])
            os_.append(s["o"] or 0.0)
            vol += self.v[j]
        if vol <= 0:
            return None
        return {"f": sum(fs) / vol * 100, "o": sum(os_) / vol * 100, "days": k}

    def streak(self, i):
        if i < 1:
            return None
        n = 0
        for j in range(i, max(-1, i - 10), -1):
            s = self.supply.get((self.sym, self.d[j]))
            if s is None or s["f"] is None or s["f"] <= 0:
                break
            n += 1
        return n

    def disc_on(self, i, lookback_days=0):
        """i일(및 직전 lookback_days 거래일) 공시 중 pos/neg 여부."""
        cand = {self.d[j] for j in range(max(0, i - lookback_days), i + 1)}
        hits = [x for x in self.disc.get(self.sym, []) if x[0] in cand]
        return hits if hits else []

    def fwd(self, i, h, stop=None):
        """i일 종가 신호 → i+1 시가 진입, i+h 종가 청산(또는 stop% 손절). 순수익률(비용 차감)."""
        if i + h >= self.n or i + 1 >= self.n:
            return None
        for j in range(i + 1, i + h + 1):
            if self.ret[j] is None:
                return None
        entry = self.o[i + 1]
        if not entry or entry <= 0:
            return None
        if stop:
            for j in range(i + 1, i + h + 1):
                if self.l[j] <= entry * (1 - stop / 100.0):
                    return (-stop - COST)
        exit_p = self.c[i + h]
        r = (exit_p / entry - 1) * 100 - COST
        if r > 150 or r < -70:
            return None
        return r


# ------------------------------------------------------------------ fingerprint
def fingerprint(c):
    bars = load_bars(c)
    supply = load_supply(c)
    disc = load_disc(c)
    meta = load_meta(c)
    B = {s: Bars(s, r, supply, disc, meta) for s, r in bars.items()}
    date_idx = {}
    for s, b in B.items():
        for i, d in enumerate(b.d):
            date_idx.setdefault(d, {})[s] = i

    out = {}

    # ---------- ① 급등 표본 300건 ----------
    sp = json.load(open("scheduled-actions/🇰🇷-한국주식-패턴-분석/state/surge_patterns.json"))
    rows = []
    for e in sp.get("surges", []):
        code = e.get("code"); d = (e.get("detected_at") or "")[:10]
        b = B.get(code)
        if not b or code not in date_idx.get(d, {}):
            continue
        i = date_idx[d][code]
        mc = meta.get(code, (None, None, 0, 0))[2] or 0
        f3 = b.sup(i, 3); f5 = b.sup(i, 5); f1 = b.sup(i, 1)
        gap20 = None
        if i >= 20:
            mx = b.maxh(i, 21)
            if mx:
                gap20 = (b.c[i] / mx - 1) * 100
        dv = None
        if i >= 20:
            base = mean(b.val[i - 20:i]) or 0
            if base > 0:
                dv = b.val[i] / base
        dd = b.disc_on(i, 0) + b.disc_on(i - 1, 0)
        rows.append({
            "code": code, "name": e.get("name"), "date": d,
            "f1": f1["f"] if f1 else None, "f3": f3["f"] if f3 else None,
            "o3": f3["o"] if f3 else None, "streak": b.streak(i),
            "val_ratio": dv, "dist_high20": gap20,
            "mcap_bucket": "대형(1조↑)" if mc >= 10000 else ("중형(1천억~1조)" if mc >= 1000 else "소형(1천억↓)"),
            "disc_pos": any(x[3] == "pos" for x in dd),
            "disc_any": bool(dd),
            "disc_titles": [x[2] for x in dd][:3],
            "r1": b.fwd(i, 1), "r2": b.fwd(i, 2), "r3": b.fwd(i, 3), "r5": b.fwd(i, 5),
            # 포착가 대비: 당일 종가(페이드), 다음날 시가(갭), 다음날 종가
            "fade": (b.c[i] / e["cur_price"] - 1) * 100 if e.get("cur_price") else None,
            "gap_next": (b.o[i + 1] / e["cur_price"] - 1) * 100 if (e.get("cur_price") and i + 1 < b.n) else None,
            "to_next_close": (b.c[i + 1] / e["cur_price"] - 1) * 100 if (e.get("cur_price") and i + 1 < b.n) else None,
            "day_close_ret": b.ret[i],
        })
    out["sample300"] = {"n": len(rows), "rows": rows}
    # 요약: 수급 정렬 vs 비정렬
    def bucket(rows, key, h):
        yes = [r[h] for r in rows if r[key]]
        no = [r[h] for r in rows if r[key] is False]
        return {
            "yes_n": len(yes), "yes_avg": mean(yes), "yes_win": mean([1 if x > 0 else 0 for x in yes]) if yes else None,
            "no_n": len(no), "no_avg": mean(no), "no_win": mean([1 if x > 0 else 0 for x in no]) if no else None,
        }
    summ = {}
    for h in ("r1", "r2", "r3", "r5"):
        summ[h] = {
            "f1_pos": bucket(rows, "f1", h) if False else None,
        }
    # f3>0 / streak>=2 / disc_pos / 소형주
    def cmp(sel_yes, sel_no, h):
        yes = [r[h] for r in rows if sel_yes(r) and r[h] is not None]
        no = [r[h] for r in rows if sel_no(r) and r[h] is not None]
        return {"yes_n": len(yes), "yes_avg": mean(yes), "yes_win": mean([1 if x > 0 else 0 for x in yes]) if yes else None,
                "no_n": len(no), "no_avg": mean(no), "no_win": mean([1 if x > 0 else 0 for x in no]) if no else None}

    fade = [r["fade"] for r in rows if r.get("fade") is not None]
    gap = [r["gap_next"] for r in rows if r.get("gap_next") is not None]
    tnext = [r["to_next_close"] for r in rows if r.get("to_next_close") is not None]
    out["sample300"]["fade"] = {
        "n": len(fade), "avg": mean(fade), "med": med(fade),
        "pos": mean([1 if x > 0 else 0 for x in fade]) if fade else None,
        "gap_avg": mean(gap), "gap_med": med(gap),
        "next_close_avg": mean(tnext), "next_close_med": med(tnext),
        "next_close_win": mean([1 if x > 0 else 0 for x in tnext]) if tnext else None,
    }
    out["sample300"]["summary"] = {
        h: {
            "f3>0": cmp(lambda r: (r["f3"] or 0) > 0, lambda r: r["f3"] is not None and r["f3"] <= 0, h),
            "streak>=2": cmp(lambda r: (r["streak"] or 0) >= 2, lambda r: r["streak"] is not None and r["streak"] < 2, h),
            "disc_pos": cmp(lambda r: r["disc_pos"], lambda r: not r["disc_pos"], h),
            "small": cmp(lambda r: r["mcap_bucket"] == "소형(1천억↓)", lambda r: r["mcap_bucket"] != "소형(1천억↓)", h),
            "value>=3x": cmp(lambda r: (r["val_ratio"] or 0) >= 3, lambda r: r["val_ratio"] is not None and r["val_ratio"] < 3, h),
        } for h in ("r1", "r2", "r3", "r5")
    }

    # ---------- ② 일봉 +10% 급등 이벤트 전수 ----------
    events = []
    for s, b in B.items():
        for i in range(60, b.n - 6):
            r = b.ret[i]
            if r is None or r < 10:
                continue
            f1 = b.sup(i, 1); f3 = b.sup(i, 3); f5 = b.sup(i, 5)
            if f3 is None:
                continue
            dv = None
            base = mean(b.val[i - 20:i]) or 0
            if base > 0:
                dv = b.val[i] / base
            dist20 = None
            mx = b.maxh(i, 21)
            if mx:
                dist20 = (b.c[i] / mx - 1) * 100
            dd = b.disc_on(i, 1)
            events.append({
                "symbol": s, "date": b.d[i], "ret": r,
                "f1": f1["f"] if f1 else None, "f3": f3["f"], "o3": f3["o"],
                "streak": b.streak(i), "val_ratio": dv, "dist_high20": dist20,
                "disc_pos": any(x[3] == "pos" for x in dd),
                "r1": b.fwd(i, 1), "r2": b.fwd(i, 2), "r3": b.fwd(i, 3), "r5": b.fwd(i, 5), "r10": b.fwd(i, 10),
            })
    out["events10"] = {"n": len(events),
                       "span": [min(e["date"] for e in events), max(e["date"] for e in events)] if events else None}

    def ev_cmp(pred, h):
        yes = [e[h] for e in events if pred(e) and e[h] is not None]
        no = [e[h] for e in events if not pred(e) and e[h] is not None]
        return {"yes_n": len(yes), "yes_avg": mean(yes), "yes_win": mean([1 if x > 0 else 0 for x in yes]) if yes else None,
                "no_n": len(no), "no_avg": mean(no), "no_win": mean([1 if x > 0 else 0 for x in no]) if no else None}

    out["events10"]["summary"] = {
        h: {
            "f3>0": ev_cmp(lambda e: (e["f3"] or 0) > 0, h),
            "f3>=1%vol": ev_cmp(lambda e: (e["f3"] or 0) >= 1, h),
            "f3<0": ev_cmp(lambda e: (e["f3"] or 0) < 0, h),
            "streak>=3": ev_cmp(lambda e: (e["streak"] or 0) >= 3, h),
            "disc_pos": ev_cmp(lambda e: e["disc_pos"], h),
            "val>=3x": ev_cmp(lambda e: (e["val_ratio"] or 0) >= 3, h),
            "all": {"yes_n": len([e for e in events if e[h] is not None]),
                    "yes_avg": mean([e[h] for e in events]), "yes_win": mean([1 if e[h] > 0 else 0 for e in events if e[h] is not None])},
        } for h in ("r1", "r2", "r3", "r5", "r10")
    }
    out["events10"]["rows"] = events
    return out


# ------------------------------------------------------------------ strategies
def strategies(c, results_path="research/kr_alpha_results.json"):
    bars = load_bars(c)
    supply = load_supply(c)
    disc = load_disc(c)
    meta = load_meta(c)
    B = {s: Bars(s, r, supply, disc, meta) for s, r in bars.items() if len(r["d"]) > 130}
    HOLDS = (1, 2, 3, 5, 10)
    STOPS = {1: None, 2: None, 3: None, 5: 5.0, 10: 5.0}

    # 시장 기준선(날짜별 전종목 동일가중 평균)
    base_acc = {h: defaultdict(list) for h in HOLDS}

    SRAT = []   # 전략×보유별 거래 리스트

    def add(name, hold, tr):
        SRAT.append((name, hold, tr))

    trades = defaultdict(list)   # (name, hold) -> list

    for sym, b in B.items():
        n = b.n
        vsum20 = [0.0] * n
        acc = 0.0
        for i in range(n):
            acc += b.v[i]
            vsum20[i] = acc
        valacc = [0.0] * n
        acc = 0.0
        for i in range(n):
            acc += b.val[i]
            valacc[i] = acc
        mc = (meta.get(sym, (None, None, 0, 0))[2] or 0)
        for i in range(61, n - 1):
            # --- 공통 지표 ---
            v20 = (vsum20[i - 1] - (vsum20[i - 21] if i >= 21 else 0)) / 20.0
            dv = None
            va20 = (valacc[i - 1] - (valacc[i - 21] if i >= 21 else 0)) / 20.0
            if i >= 21 and va20 > 0:
                dv = b.val[i] / va20
            vr = (b.v[i] / v20) if v20 > 0 else None
            mx20 = max(b.h[i - 20:i]) if i >= 20 else None
            dist20 = (b.c[i] / mx20 - 1) * 100 if mx20 else None
            ma20 = sum(b.c[i - 19:i + 1]) / 20.0 if i >= 19 else None
            r = b.ret[i]

            f1 = b.sup(i, 1)
            stk = b.streak(i)
            f5 = b.sup(i, 5) if (i % 1 == 0) else None
            # 공시(전일+당일)
            dc = b.disc_on(i, 1)
            disc_pos = any(x[3] == "pos" for x in dc)
            disc_pos_close = any(x[3] == "pos" and x[1] >= "15:00" for x in b.disc_on(i, 0))

            sigs = []
            # S1 급등+수급동반
            if r is not None and r >= 10 and dv and dv >= 1.5 and f1 and (f1["f"] > 0 or f1["o"] > 0):
                sigs.append("S1_급등+수급동반")
            # S1b 대조: 급등+수급역행
            if r is not None and r >= 10 and f1 and f1["f"] < 0 and f1["o"] < 0:
                sigs.append("S1b_급등+수급역행(대조)")
            # S2 급등+소형+거래대금2.5배
            if r is not None and r >= 10 and dv and dv >= 2.5 and mc < 10000:
                sigs.append("S2_급등+소형+거래대금2.5배")
            # S3 외인3연속+20일신고가+거래량2배
            if stk is not None and stk >= 3 and mx20 and b.c[i] > mx20 and vr and vr >= 2:
                sigs.append("S3_외인3연속+20일신고가+거래량2배")
            # S4 수급눌림목
            if f5 and f5["f"] > 0.5 and ma20 and b.c[i] >= ma20 * 0.97 and mx20:
                ddip = (b.c[i] / mx20 - 1) * 100
                if -18 <= ddip <= -6:
                    v3 = sum(b.v[i - 2:i + 1]) / 3.0
                    v10 = sum(b.v[i - 10:i]) / 10.0 if i >= 10 else 0
                    if v10 > 0 and v3 / v10 < 0.9:
                        sigs.append("S4_수급눌림목")
            # S5 대폭등 후 눌림
            for k in (2, 3):
                j = i - k + 1
                if j - 1 < 0:
                    continue
                r0 = b.ret[j]
                if r0 is None or r0 < 20:
                    continue
                dd = (b.c[i] / b.c[j] - 1) * 100
                if not (-25 <= dd <= -8):
                    continue
                v2 = sum(b.v[j:j + 2]) / 2.0
                v2n = sum(b.v[i - 1:i + 1]) / 2.0
                if v2 > 0 and v2n / v2 < 1.0:
                    sigs.append("S5_대폭등후눌림")
                    break
            # S6 호재공시 익일 (장중·장후 공시 모두, 거래대금 1.2배)
            if disc_pos_close and dv and dv >= 1.2:
                sigs.append("S6_호재공시익일")
            # S7 기관3연속+고점근접
            osk = 0
            for j in range(i, max(-1, i - 10), -1):
                sp = b.supply.get((sym, b.d[j]))
                if not sp or sp["o"] is None or sp["o"] <= 0:
                    break
                osk += 1
            if osk >= 3 and mx20 and b.c[i] >= mx20 * 0.97:
                sigs.append("S7_기관3연속+고점근접")
            # S8 대조: 횡보
            if r is not None and abs(r) < 1:
                r20 = (b.c[i] / b.c[i - 20] - 1) * 100 if i >= 20 else 0
                if abs(r20) < 3:
                    sigs.append("S8_횡보(대조)")

            # 기준선 누적(모든 날)
            for h in HOLDS:
                fr = b.fwd(i, h)
                if fr is not None:
                    base_acc[h][b.d[i]].append(fr + COST)

            if not sigs:
                continue
            fwds = {h: b.fwd(i, h, STOPS[h]) for h in HOLDS}
            for nm in sigs:
                for h in HOLDS:
                    if fwds[h] is None:
                        continue
                    trades[(nm, h)].append({"symbol": sym, "date": b.d[i], "r": fwds[h]})

    base_avg = {}
    for h in HOLDS:
        base_avg[h] = {d: (sum(v) / len(v) - COST) for d, v in base_acc[h].items()}

    def stat(tr, hold):
        xs = [t["r"] for t in tr]
        if not xs:
            return {"n": 0}
        tr_s = sorted(tr, key=lambda t: t["date"])
        cut = int(len(tr_s) * 0.6)
        is_ = [t["r"] for t in tr_s[:cut]]
        oos = [t["r"] for t in tr_s[cut:]]
        dates = sorted({t["date"] for t in tr_s})
        dpos = {d: k for k, d in enumerate(dates)}
        nb = len(dates)
        bk = defaultdict(list)
        for t in tr_s:
            k = min(3, int(dpos[t["date"]] / max(1, nb) * 4))
            bk[k].append(t["r"])
        ex = [t["r"] - base_avg[hold].get(t["date"], 0.0) for t in tr_s]
        return {
            "n": len(xs), "avg": mean(xs), "med": med(xs),
            "win": mean([1 if x > 0 else 0 for x in xs]),
            "avg_excess": mean(ex), "t": tstat(xs), "pf": pf(xs),
            "is_avg": mean(is_), "oos_avg": mean(oos), "oos_n": len(oos),
            "oos_win": mean([1 if x > 0 else 0 for x in oos]) if oos else None,
            "buckets": [mean(bk[k]) for k in sorted(bk)], "bucket_n": [len(bk[k]) for k in sorted(bk)],
            "span": [dates[0], dates[-1]] if dates else None,
            "avg_gain": mean([x for x in xs if x > 0]) if any(x > 0 for x in xs) else None,
            "avg_loss": mean([x for x in xs if x < 0]) if any(x < 0 for x in xs) else None,
            "per_day": len(xs) / max(1, len(dates)),
        }

    R = []
    for h in HOLDS:
        vals = list(base_avg[h].values())
        R.append({"name": "BASE_임의매수(시장평균)", "hold": h, "stop": STOPS[h],
                  "stat": {"n": sum(len(v) for v in base_acc[h].values()), "avg": mean(vals),
                           "win": None, "oos_avg": None, "is_avg": None}})
    for (nm, h), tr in sorted(trades.items()):
        R.append({"name": nm, "hold": h, "stop": STOPS[h], "stat": stat(tr, h)})

    return {"generated_at": __import__("time").strftime("%Y-%m-%dT%H:%M:%S+09:00"),
            "db_symbols": len(B), "results": R}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["fingerprint", "strategies"])
    ap.add_argument("--out", default="research/kr_alpha_results.json")
    a = ap.parse_args()
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    if a.cmd == "fingerprint":
        out = fingerprint(c)
        json.dump(out, open(a.out, "w"), ensure_ascii=False, default=str)
        print("sample300 n=", out["sample300"]["n"])
        print(json.dumps(out["sample300"]["summary"]["r2"], ensure_ascii=False, indent=1)[:3000])
        print("events10 n=", out["events10"]["n"], out["events10"]["span"])
        print(json.dumps(out["events10"]["summary"], ensure_ascii=False, indent=1)[:4000])
    else:
        out = strategies(c)
        json.dump(out, open(a.out, "w"), ensure_ascii=False, default=str)
        print(f"{'전략':34s} {'보유':>3s} {'n':>6s} {'평균':>7s} {'승률':>6s} {'초과':>7s} {'t':>6s} {'PF':>5s} {'IS':>7s} {'OOS':>7s} {'OOSn':>5s}")
        for r in out["results"]:
            s = r["stat"]
            if not s.get("n"):
                continue
            print(f"{r['name']:34s} {r['hold']:3d} {s['n']:6d} "
                  f"{fmt(s.get('avg')):>7s} {fmt((s.get('win') or 0)*100,0):>6s} {fmt(s.get('avg_excess')):>7s} "
                  f"{fmt(s.get('t')):>6s} {fmt(s.get('pf')):>5s} {fmt(s.get('is_avg')):>7s} "
                  f"{fmt(s.get('oos_avg')):>7s} {s.get('oos_n',0):5d}")


if __name__ == "__main__":
    main()
