#!/usr/bin/env python3
"""
한국장 실전 기법 성적표 — 수급·재료·일봉 조합 스캔.

엔진 원칙
 - 신호는 d일 종가 확정 후 계산. 진입은 (a) d+1 시가 또는 (b) d일 종가(동시호가).
 - 청산은 d+h 종가, h=1/2/3/5/10, 손절 -5%(h>=5) 반영(봉내 저가 선행 판정).
 - 왕복 비용 0.41% 차감(매수·매도 수수료+거래세+슬리피지).
 - 알파는 같은 날 전 종목 동일가중 기대수익(시장 기준선)을 뺀 초과수익으로 측정.
 - 유의성은 거래 건수가 아니라 날짜 단위 평균의 t값(t_day)으로 본다(중복거래 상관 제거).
 - 시간분할 IS 60% / OOS 40%, 날짜 4분위 버킷, 유동성 필터(일 거래대금 10억 이상).

사용: python3 research/kr_alpha_strategies.py [--entry close|open] [--minval 1e9]
"""
import argparse
import json
import math
import sqlite3
import statistics as st
import time
from collections import defaultdict

DB = "research/kr_alpha.db"
COST = 0.41
POS_KW = ("공급계약", "단일판매", "수주", "납품", "임상", "허가", "승인", "기술이전", "라이선스",
          "자사주", "자기주식", "무상증자", "주식분할", "실적", "영업이익", "흑자", "최대주주",
          "특허", "계약", "수출", "품목허가", "타법인주식", "신규시설")
NEG_KW = ("유상증자", "전환사채", "교환사채", "신주인수권", "감자", "횡령", "배임", "소송",
          "관리종목", "불성실공시", "상장폐지", "대량보유")
ROUTINE_KW = ("분기보고서", "사업보고서", "반기보고서", "기업설명회", "의결권", "주주총회",
              "지배구조", "증권신고서", "일괄신고", "투자주의", "투자경고", "투자유의", "IR")


def cls_title(t):
    if any(k in t for k in NEG_KW):
        return "neg"
    if any(k in t for k in POS_KW):
        return "pos"
    if any(k in t for k in ROUTINE_KW):
        return "routine"
    return "neutral"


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


def trimmed_ex(xs, p=0.01):
    xs = sorted(x for x in xs if x is not None)
    if len(xs) < 50:
        return mean(xs)
    k = max(1, int(len(xs) * p))
    return mean(xs[k:-k])


def pf(xs):
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x < 0)
    if l == 0:
        return 99.0 if g > 0 else None
    return g / l


def load(c):
    bars = defaultdict(lambda: {"d": [], "o": [], "h": [], "l": [], "c": [], "v": []})
    for sym, d, o, h, l, cl, v in c.execute(
            "SELECT symbol,date,open,high,low,close,volume FROM daily ORDER BY symbol,date"):
        r = bars[sym]
        r["d"].append(d); r["o"].append(o); r["h"].append(h); r["l"].append(l); r["c"].append(cl); r["v"].append(v)
    sup = {}
    for sym, d, f, o, i, fh in c.execute(
            "SELECT symbol,date,foreign_net,organ_net,indiv_net,foreign_hold_ratio FROM supply"):
        sup[(sym, d)] = (f, o, i, fh)
    disc = defaultdict(list)
    for sym, dt, title in c.execute("SELECT symbol,dt,title FROM disc"):
        disc[sym].append((dt[:10], dt[11:16], cls_title(title), title))
    for k in disc:
        disc[k].sort()
    mcap = {s: (mc or 0) for s, mc in c.execute("SELECT symbol,market_cap FROM universe")}
    return bars, sup, disc, mcap


class S:
    def __init__(self, sym, r, sup, disc, mcap):
        self.sym = sym
        self.d, self.o, self.h, self.l, self.c, self.v = r["d"], r["o"], r["h"], r["l"], r["c"], r["v"]
        self.n = len(self.d)
        self.sup, self.disc = sup, disc
        self.mc = mcap.get(sym, 0)
        self.val = [self.c[i] * self.v[i] for i in range(self.n)]
        self.ret = [None] * self.n
        for i in range(1, self.n):
            if self.c[i - 1] > 0:
                self.ret[i] = (self.c[i] / self.c[i - 1] - 1) * 100
                if abs(self.ret[i]) > 32:      # 기업행위(분할·병합) 아티팩트
                    self.ret[i] = None

    def fnet(self, i, k):
        """최근 k일 누적 외인 순매수 / 누적 거래량 (%)."""
        if i - k + 1 < 0:
            return None
        s = 0.0
        vol = 0.0
        for j in range(i - k + 1, i + 1):
            x = self.sup.get((self.sym, self.d[j]))
            if not x or x[0] is None:
                return None
            s += x[0]
            vol += self.v[j]
        return (s / vol * 100) if vol > 0 else None

    def onet(self, i, k):
        if i - k + 1 < 0:
            return None
        s = 0.0
        vol = 0.0
        for j in range(i - k + 1, i + 1):
            x = self.sup.get((self.sym, self.d[j]))
            if not x or x[1] is None:
                return None
            s += x[1]
            vol += self.v[j]
        return (s / vol * 100) if vol > 0 else None

    def streak(self, i, idx=0, limit=10):
        n = 0
        for j in range(i, max(-1, i - limit), -1):
            x = self.sup.get((self.sym, self.d[j]))
            if not x or x[idx] is None or x[idx] <= 0:
                break
            n += 1
        return n

    def has_sup(self, i):
        return (self.sym, self.d[i]) in self.sup

    def fwd(self, i, h, stop=None, entry="open"):
        if i + 1 >= self.n or i + h >= self.n:
            return None
        if entry == "cnext" and i + 1 >= self.n:
            return None
        # 액면분할·병합 등 기업행위가 낀 구간은 계산 자체를 버린다(미수정 주가 오염 차단)
        for j in range(i + 1, i + h + 1):
            if self.ret[j] is None:
                return None
        if entry == "open":
            e = self.o[i + 1]
            start = i + 1
        elif entry == "cnext":      # 신호 다음날 종가 매수(현실적·지연 진입)
            if i + h <= i + 1:
                return None
            e = self.c[i + 1]
            start = i + 2
        else:                        # 신호 당일 종가 매수(동시호가)
            e = self.c[i]
            start = i + 1
        if not e or e <= 0:
            return None
        if stop:
            for j in range(start, i + h + 1):
                if self.l[j] <= e * (1 - stop / 100.0):
                    return -stop - COST
        r = (self.c[i + h] / e - 1) * 100 - COST
        if r > 150 or r < -70:
            return None
        return r

    def dv(self, i, w=20):
        if i - w < 0:
            return None
        b = sum(self.val[i - w:i]) / w
        return self.val[i] / b if b > 0 else None

    def vr(self, i, w=20):
        if i - w < 0:
            return None
        b = sum(self.v[i - w:i]) / w
        return self.v[i] / b if b > 0 else None

    def mx(self, i, w):
        if i - w + 1 < 0:
            return None
        return max(self.h[i - w + 1:i + 1])

    def mxl(self, i, w):
        """i 이전 w봉(당일 제외) 고가."""
        if i - w < 0:
            return None
        return max(self.h[i - w:i])

    def ma(self, i, w):
        if i - w + 1 < 0:
            return None
        return sum(self.c[i - w + 1:i + 1]) / w

    def discs(self, i, back=1):
        cand = {self.d[j] for j in range(max(0, i - back), i + 1)}
        return [x for x in self.disc.get(self.sym, []) if x[0] in cand]


# ------------------------------------------------------------------ 전략 정의
def strategies(s):
    """각 전략: (idx, 시그널 dict) 리스트 생성기 대신, 조건 함수 목록."""
    def S1(b, i):   # 급등+수급동반
        r = b.ret[i]
        if r is None or r < 10: return False
        f = b.fnet(i, 1); d = b.dv(i)
        return bool(f and d and d >= 1.5 and f > 0)
    def S1b(b, i):  # 급등+수급역행(대조)
        r = b.ret[i]
        if r is None or r < 10: return False
        f = b.fnet(i, 1); o = b.onet(i, 1)
        return bool(f is not None and o is not None and f < 0 and o < 0)
    def S2(b, i):   # 급등+소형+거래대금
        r = b.ret[i]
        if r is None or r < 10: return False
        d = b.dv(i)
        return bool(d and d >= 2.5 and b.mc < 10000)
    def S3(b, i):   # 외인3연속+20일 신고가+거래량2배
        if b.streak(i) < 3: return False
        m = b.mxl(i, 20); v = b.vr(i)
        return bool(m and b.c[i] > m and v and v >= 2)
    def S4(b, i):   # 수급 눌림목
        f5 = b.fnet(i, 5)
        if not f5 or f5 <= 0.5: return False
        ma = b.ma(i, 20); m = b.mx(i, 10)
        if not ma or not m or b.c[i] < ma * 0.97: return False
        dd = (b.c[i] / m - 1) * 100
        if not (-18 <= dd <= -6): return False
        v3 = sum(b.v[i - 2:i + 1]) / 3.0
        v10 = sum(b.v[i - 10:i]) / 10.0
        return bool(v10 > 0 and v3 / v10 < 0.9)
    def S5(b, i):   # 대폭등 후 눌림
        for k in (2, 3):
            j = i - k + 1
            if j - 1 < 0: continue
            r0 = b.ret[j]
            if r0 is None or r0 < 20: continue
            dd = (b.c[i] / b.c[j] - 1) * 100
            if not (-25 <= dd <= -8): continue
            v2 = sum(b.v[j:j + 2]) / 2.0
            if v2 > 0 and (sum(b.v[i - 1:i + 1]) / 2.0) / v2 < 1.0:
                return True
        return False
    def S6(b, i):   # 호재공시(장 마감 후) 익일 + 거래대금 1.2배
        hits = [x for x in b.discs(i, 0) if x[2] == "pos" and x[1] >= "15:00"]
        if not hits: return False
        d = b.dv(i)
        return bool(d and d >= 1.2)
    def S6b(b, i):  # 호재공시(장중 포함) 익일
        hits = [x for x in b.discs(i, 1) if x[2] == "pos"]
        return bool(hits)
    def S6c(b, i):  # 대조: 같은 조건인데 '중립/정형' 공시(호재 아님)
        hits = [x for x in b.discs(i, 1) if x[2] in ("routine", "neutral")]
        if not hits:
            return False
        if any(x[2] == "pos" for x in b.discs(i, 1)):
            return False
        d = b.dv(i)
        return bool(d and d >= 1.2)
    def S7(b, i):   # 기관3연속 + 20일 고점 3% 이내
        if b.streak(i, idx=1) < 3: return False
        m = b.mxl(i, 20)
        return bool(m and b.c[i] >= m * 0.97)
    def S8(b, i):   # 대조: 횡보
        r = b.ret[i]
        if r is None or abs(r) >= 1: return False
        if i < 20: return False
        r20 = (b.c[i] / b.c[i - 20] - 1) * 100
        return abs(r20) < 3
    def S9(b, i):   # 쌍끌이: 외인+기관 동시 순매수 2일
        st_f = b.streak(i, 0); st_o = b.streak(i, 1)
        return st_f >= 2 and st_o >= 2
    def S10(b, i):  # 외인·기관 동시 순매수 + 20일 신고가 돌파
        if b.streak(i, 0) < 2 or b.streak(i, 1) < 2: return False
        m = b.mxl(i, 20)
        return bool(m and b.c[i] > m)
    def S11(b, i):  # 급락 + 외인 순매수(받침)
        r5 = None
        if i >= 5 and b.c[i - 5] > 0:
            r5 = (b.c[i] / b.c[i - 5] - 1) * 100
        if r5 is None or r5 > -10: return False
        f = b.fnet(i, 3)
        return bool(f and f > 0.5)
    def S12(b, i):  # 거래대금 가뭄 후 첫 폭증 양봉 + 수급
        if i < 21: return False
        d5 = sum(b.val[i - 5:i]) / 5.0
        d20 = sum(b.val[i - 20:i]) / 20.0
        if d20 <= 0 or d5 / d20 > 0.6: return False
        r = b.ret[i]
        if r is None or r < 4: return False
        if b.c[i] < b.o[i]: return False
        return bool(b.dv(i) and b.dv(i) >= 2.5)
    def S13(b, i):  # 상한가(>=+25%) 당일 외인 순매수 → 익일
        r = b.ret[i]
        if r is None or r < 25: return False
        f = b.fnet(i, 1)
        return bool(f and f > 0)
    def S14(b, i):  # 20일 신고가 + 외인 순매수 + 거래대금 1.5배 (수급 신고가)
        m = b.mxl(i, 20); d = b.dv(i); f = b.fnet(i, 1)
        return bool(m and b.c[i] > m and d and d >= 1.5 and f and f > 0)
    def S15(b, i):  # 수급 눌림목(느슨): 외인 5일 +, 20일선 위, 고점대비 -3~-10%
        f5 = b.fnet(i, 5)
        if not f5 or f5 <= 0: return False
        ma = b.ma(i, 20); m = b.mx(i, 10)
        if not ma or not m or b.c[i] < ma: return False
        dd = (b.c[i] / m - 1) * 100
        return -10 <= dd <= -3

    def C1(b, i):   # 수급눌림목(느슨) + 최근 5일 호재공시
        if not S15(b, i):
            return False
        return any(x[2] == "pos" for x in b.discs(i, 5))
    def C2(b, i):   # 수급눌림목(느슨) + 시총 1,000억 이상
        return S15(b, i) and b.mc >= 1_000
    def C3(b, i):   # 수급눌림목(엄격) + 시총 1,000억 이상
        return S4(b, i) and b.mc >= 1_000
    def C4(b, i):   # 수급눌림목(느슨) + 60일 추세 양수
        if not S15(b, i) or i < 60:
            return False
        return b.c[i] > b.c[i - 60]
    def C5(b, i):   # 수급눌림목(느슨) + 외인 지분율 5일 상승
        if not S15(b, i):
            return False
        a = b.sup.get((b.sym, b.d[i])); z = b.sup.get((b.sym, b.d[max(0, i - 5)]))
        if not a or not z or a[3] is None or z[3] is None:
            return False
        return a[3] > z[3]
    def C6(b, i):   # 외인 5일 순매수 + 고점대비 -3~-8% + 거래대금 20일 평균 이상(유동성 있는 눌림)
        f5 = b.fnet(i, 5)
        if not f5 or f5 <= 0:
            return False
        m = b.mx(i, 10)
        if not m:
            return False
        dd = (b.c[i] / m - 1) * 100
        if not (-8 <= dd <= -3):
            return False
        return bool(b.dv(i) and b.dv(i) >= 1.0)
    def C7(b, i):   # 공시 호재 + 외인 순매수 동반 (재료+수급 겹침)
        hits = [x for x in b.discs(i, 1) if x[2] == "pos"]
        if not hits:
            return False
        f = b.fnet(i, 3)
        return bool(f and f > 0)
    def C8(b, i):   # 수급눌림목(느슨) + 거래대금 1.5배 이상(관심 유지)
        return S15(b, i) and bool(b.dv(i) and b.dv(i) >= 1.5)

    # ---- 수급 조건을 뺀 대조군(가격 패턴만) ----
    def R1(b, i):   # 눌림목 패턴만 (수급 조건 없음)
        ma = b.ma(i, 20); m = b.mx(i, 10)
        if not ma or not m or b.c[i] < ma:
            return False
        dd = (b.c[i] / m - 1) * 100
        return -10 <= dd <= -3
    def R2(b, i):   # +10% 급등만 (수급 조건 없음)
        r = b.ret[i]
        return bool(r is not None and r >= 10)
    def R3(b, i):   # 20일 신고가 돌파만
        m = b.mxl(i, 20)
        return bool(m and b.c[i] > m)
    def R4(b, i):   # 하루 -3% 이상 급락
        r = b.ret[i]
        return bool(r is not None and r <= -3)
    def R5(b, i):   # 하루 -5% 이상 급락
        r = b.ret[i]
        return bool(r is not None and r <= -5)

    def R1c(b, i):  # 눌림목 패턴 + 수급데이터 존재(부호 무관) — 유니버스/기간 동일화 대조
        if b.fnet(i, 5) is None:
            return False
        return R1(b, i)
    def R1b(b, i):  # 눌림목 패턴 + 수급데이터 존재 + 시총 1,000억 이상
        if b.mc < 1000 or b.fnet(i, 5) is None:
            return False
        return R1(b, i)

    return [("R1b_눌림목+수급데이터만+시총1천억", R1b), ("R1c_눌림목+수급데이터만", R1c),
            ("R1_눌림목패턴만(수급無)", R1), ("R2_급등만(수급無)", R2), ("R3_신고가돌파만", R3),
            ("R4_급락-3%(수급無)", R4), ("R5_급락-5%(수급無)", R5),
            ("C1_눌림목+호재공시", C1), ("C2_눌림목+시총1천억", C2), ("C3_엄격눌림목+시총1천억", C3),
            ("C4_눌림목+60일추세", C4), ("C5_눌림목+외인지분율상승", C5), ("C6_외인눌림+유동성", C6),
            ("C7_호재+외인동반", C7), ("C8_눌림목+거래대금1.5배", C8),
            ("S1_급등+수급동반", S1), ("S1b_급등+수급역행(대조)", S1b), ("S2_급등+소형+거래대금", S2),
            ("S3_외인3연속+신고가+거래량2배", S3), ("S4_수급눌림목", S4), ("S5_대폭등후눌림", S5),
            ("S6_장후호재공시익일", S6), ("S6b_호재공시익일(느슨)", S6b), ("S6c_중립공시익일(대조)", S6c), ("S7_기관3연속+고점근접", S7),
            ("S8_횡보(대조)", S8), ("S9_쌍끌이2일", S9), ("S10_쌍끌이+신고가", S10),
            ("S11_급락+외인매수", S11), ("S12_가뭄후폭증양봉", S12), ("S13_상한가+외인", S13),
            ("S14_신고가+외인+거래대금", S14), ("S15_수급눌림목(느슨)", S15)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--entry", default="open", choices=["open", "close", "cnext"])
    ap.add_argument("--minval", type=float, default=1e9, help="신호일 거래대금 최소(원)")
    ap.add_argument("--stop", type=float, default=5.0, help="손절 % (0이면 미적용, h>=5에만)")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    bars, sup, disc, mcap = load(c)
    B = {k: S(k, r, sup, disc, mcap) for k, r in bars.items() if len(r["d"]) > 130}
    HOLDS = (1, 2, 3, 5, 10, 15, 20)
    STOPS = {h: (a.stop if (a.stop and h >= 5) else None) for h in HOLDS}
    STR = strategies(None)

    # 시장 기준선
    base = {h: defaultdict(list) for h in HOLDS}
    trades = defaultdict(list)
    t0 = time.time()
    for sym, b in B.items():
        for i in range(61, b.n - 1):
            if b.val[i] < a.minval:
                continue
            fwd = None
            for h in HOLDS:
                fr = b.fwd(i, h, STOPS[h], entry=a.entry)
                if fr is not None:
                    base[h][b.d[i]].append(fr + COST)
            for nm, fn in STR:
                try:
                    if not fn(b, i):
                        continue
                except Exception:
                    continue
                if fwd is None:
                    fwd = {h: b.fwd(i, h, STOPS[h], entry=a.entry) for h in HOLDS}
                for h in HOLDS:
                    if fwd[h] is not None:
                        trades[(nm, h)].append((b.d[i], fwd[h]))
    base_avg = {h: {d: (sum(v) / len(v) - COST) for d, v in base[h].items()} for h in HOLDS}

    def stat(tr, h):
        if not tr:
            return {"n": 0}
        tr = sorted(tr)
        xs = [r for _, r in tr]
        days = [d for d, _ in tr]
        cut = int(len(tr) * 0.6)
        is_ = [r for _, r in tr[:cut]]
        oos = [r for _, r in tr[cut:]]
        dd = sorted(set(days))
        pos = {d: k for k, d in enumerate(dd)}
        byday = defaultdict(list)
        byday_ex = defaultdict(list)
        for d, r in tr:
            byday[d].append(r)
            byday_ex[d].append(r - base_avg[h].get(d, 0.0))
        day_means = [sum(v) / len(v) for v in byday.values()]
        day_ex = [sum(v) / len(v) for v in byday_ex.values()]
        nb = len(dd)
        bk = defaultdict(list)
        for d, v in byday.items():
            bk[min(3, int(pos[d] / max(1, nb) * 4))].extend(v)
        return {
            "n": len(xs), "days": nb,
            "avg": mean(xs), "med": med(xs), "win": mean([1 if x > 0 else 0 for x in xs]),
            "avg_excess": mean([r for _, r in tr for r in [r]]) and mean([r - base_avg[h].get(d, 0.0) for d, r in tr]),
            "t_trade": tstat(xs), "t_day": tstat(day_means), "t_day_ex": tstat(day_ex),
            "day_avg": mean(day_means), "pf": pf(xs),
            "is_avg": mean(is_), "oos_avg": mean(oos), "oos_n": len(oos),
            "is_ex": mean([r - base_avg[h].get(d, 0.0) for d, r in tr[:cut]]),
            "oos_ex": mean([r - base_avg[h].get(d, 0.0) for d, r in tr[cut:]]),
            "oos_win": mean([1 if x > 0 else 0 for x in oos]) if oos else None,
            "buckets": [mean(bk[k]) for k in sorted(bk)], "bucket_n": [len(bk[k]) for k in sorted(bk)],
            "buckets_ex": [mean([r - base_avg[h].get(d, 0.0) for d, r in bk2[k]]) for k in sorted(bk2)] if (bk2 := {k: [(d, r) for d, r in tr if min(3, int(pos[d] / max(1, nb) * 4)) == k] for k in range(4)}) else [],
            "span": [dd[0], dd[-1]] if dd else None,
            "gain": mean([x for x in xs if x > 0]), "loss": mean([x for x in xs if x < 0]),
            "med_ex": st.median([r - base_avg[h].get(d, 0.0) for d, r in tr]) if tr else None,
            "trim_ex": trimmed_ex([r - base_avg[h].get(d, 0.0) for d, r in tr]),
            "p_ex_win": mean([1 if (r - base_avg[h].get(d, 0.0)) > 0 else 0 for d, r in tr]),
            "per_day": len(xs) / max(1, nb),
        }

    R = []
    for h in HOLDS:
        vals = list(base_avg[h].values())
        R.append({"name": "BASE_임의매수(시장평균)", "hold": h, "stat": {
            "n": sum(len(v) for v in base[h].values()), "days": len(vals), "avg": mean(vals),
            "win": None, "t_day": tstat(vals)}})
    for (nm, h), tr in trades.items():
        R.append({"name": nm, "hold": h, "stat": stat(tr, h)})

    out = {"entry": a.entry, "minval": a.minval, "cost": COST,
           "symbols": len(B), "elapsed_s": round(time.time() - t0, 1),
           "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+09:00"), "results": R}
    path = a.out or f"research/kr_alpha_strategies_{a.entry}.json"
    json.dump(out, open(path, "w"), ensure_ascii=False, default=str)

    hdr = (f"{'전략':28s} {'h':>2s} {'n':>6s} {'일수':>4s} {'순수익':>7s} {'초과':>6s} {'t(ex)':>6s} "
           f"{'IS ex':>6s} {'OOS ex':>7s} {'버킷ex':>26s}")
    print(hdr)
    for r in sorted(R, key=lambda x: -(x["stat"].get("t_day_ex") or -99)):
        s = r["stat"]
        if not s.get("n"):
            continue
        bk = ",".join(f"{x:+.1f}" for x in (s.get("buckets_ex") or []) if x is not None)
        print(f"{r['name']:28s} {r['hold']:2d} {s['n']:6d} {s.get('days',0):4d} "
              f"{s['avg']:+7.2f} {s.get('avg_excess',0):+6.2f} {(s.get('t_day_ex') or 0):6.2f} "
              f"{(s.get('is_ex') or 0):+6.2f} {(s.get('oos_ex') or 0):+7.2f} {bk:>26s}")
    print("saved", path, "elapsed", out["elapsed_s"])


if __name__ == "__main__":
    main()
