#!/usr/bin/env python3
"""P106 — GEN3 손실 16건 원장 재현 · 진입전 회피 vs 진입후 축소 분해 (읽기 전용).

지시: #22081 (2026-11-28).
  · 구간 A(14:08→15:13 정산분, 14건, −48.683%p) / B(15:18 정산 WLFI·BIGTIME, 2건, −46.324%p)
    를 `forward_trades_gen3.json` 실제 거래 ID 로 1:1 재현한다.
  · 같은 시간대(12:00~15:12 진입) GEN3 전체를 대조군으로 두고
    ① 진입 시장 동반하락 · ② 동시/중복 노출 · ③ 손실 확장 경로·매도 가능 호가를 실측한다.
  · 진입 차단 후보 규칙(사전 등록 R2/R1 + 신규 후보)과 청산 후보 규칙의
    '피한 손실 / 놓친 수익'을 오늘 세션과 최근 4일 원장(.590건)에서 각각 계산한다.
  · 16건을 진입전 회피 가능 / 진입후 축소 가능 / 당시 데이터로 판단 불가 로 판정한다.

경계: 원장·DB·호가 전부 mode=ro. 운영 원장·동결 전략·발송·예약 수정 0. AI 호출 0.
출력: research/evaluation_summaries/p106_gen3_loss16_attribution_20261128.json
"""
from __future__ import annotations

import bisect
import json
import sqlite3
from array import array
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
EVAL = RESEARCH / "evaluation_summaries"
STATE = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
MOJI = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
DB_1M = MOJI / "upbit_1m.db"
DB_MICRO = MOJI / "upbit_micro.db"
R2_SHADOW = WS / "scheduled-actions" / "🔬-p100-장세게이트-r2-shadow" / "state" / "p100_reg_gate_r2_shadow.json"
KST = timezone(timedelta(hours=9))

FEE, SLIP = 0.0005, 0.0005
EXIT_FACTOR = (1 - FEE) * (1 - SLIP)
ENTRY_FACTOR = (1 + FEE) * (1 + SLIP)

CLOSE_LO, CLOSE_HI = "2026-11-24T22:00", "2026-11-28T17:15"   # breadth 계산용 종가
TODAY = "2026-11-28"
POP_LO, POP_HI = "2026-11-28T12:00", "2026-11-28T15:12"


# ------------------------------------------------------------------ 유틸
def ro(path):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    c.execute("PRAGMA query_only=1")
    return c


def ep(s: str) -> int:
    return int(datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def hm(e: int) -> str:
    return datetime.fromtimestamp(e, KST).strftime("%H:%M")


def r3(x, n=3):
    return None if x is None else round(float(x), n)


def pnl_at(entry_price, price):
    if not entry_price or not price:
        return None
    return (price * EXIT_FACTOR / (entry_price * ENTRY_FACTOR) - 1.0) * 100.0


# ------------------------------------------------------------------ 종가 시계열(경량)
class Closes:
    def __init__(self):
        self.ep = defaultdict(lambda: array("q"))
        self.px = defaultdict(lambda: array("d"))

    def load(self, lo, hi):
        c = ro(DB_1M)
        cur = c.execute("select market, ts_kst, close from candles_1m "
                        "where ts_kst >= ? and ts_kst <= ? order by market, ts_kst", (lo, hi))
        for m, ts, cl in cur:
            self.ep[m].append(ep(ts))
            self.px[m].append(cl)
        c.close()

    def at(self, market, t, max_back=None):
        lst = self.ep.get(market)
        if not lst:
            return None
        i = bisect.bisect_right(lst, t) - 1
        if i < 0:
            return None
        if max_back is not None and t - lst[i] > max_back:
            return None
        return self.px[market][i]

    def ret(self, market, t, minutes, max_back=420):
        a = self.at(market, t, max_back)
        b = self.at(market, t - minutes * 60, max_back)
        if a is None or b is None or b <= 0:
            return None
        return (a / b - 1.0) * 100.0

    def breadth(self, t, minutes=15, max_back=420, min_valid=50):
        up = down = flat = 0
        rs = []
        for m, lst in self.ep.items():
            if not lst:
                continue
            r = self.ret(m, t, minutes, max_back)
            if r is None:
                continue
            rs.append(r)
            if r > 0.05:
                up += 1
            elif r < -0.05:
                down += 1
            else:
                flat += 1
        n = up + down + flat
        if n < min_valid:
            return None
        rs.sort()
        med = rs[len(rs) // 2]
        return {"n": n, "up": up, "down": down, "flat": flat,
                "up_share": round(up / n, 3), "down_share": round(down / n, 3),
                "adv_dec": round(up / down, 2) if down else None,
                "median_ret": round(med, 3)}


class Bars:
    """거래별 1분봉 온디맨드 조회 + 캐시."""
    def __init__(self):
        self.c = ro(DB_1M)
        self.cache = {}

    def get(self, market, t0, t1):
        key = (market, t0, t1)
        if key in self.cache:
            return self.cache[key]
        rows = self.c.execute(
            "select ts_kst, open, high, low, close, volume, trade_price from candles_1m "
            "where market=? and ts_kst >= ? and ts_kst <= ? order by ts_kst",
            (market,
             datetime.fromtimestamp(t0, KST).strftime("%Y-%m-%dT%H:%M:00"),
             datetime.fromtimestamp(t1, KST).strftime("%Y-%m-%dT%H:%M:59"))).fetchall()
        d = {}
        for ts, o, h, l, cl, v, tp in rows:
            d[ep(ts)] = (o, h, l, cl, v, tp)
        self.cache[key] = d
        return d


def load_micro():
    if not DB_MICRO.exists():
        return {}, {}
    c = ro(DB_MICRO)
    rows = c.execute(
        "select market, ts, bar_top5_bp, bar_all_bp, spread_bp10, bid_depth5_krw, "
        "bid_conc5_bp, buy_ratio_bp, net_buy_krw, n_trades, ask_depth5_krw "
        "from micro_5m").fetchall()
    c.close()
    d, tsl = {}, {}
    for r in rows:
        d.setdefault(r[0], {})[r[1]] = r[2:]
    for m, v in d.items():
        tsl[m] = sorted(v)
    return d, tsl


def micro_at(micro, mtsl, market, t, max_back=600):
    lst = mtsl.get(market)
    if not lst:
        return None
    i = bisect.bisect_right(lst, t) - 1
    if i < 0:
        return None
    ts = lst[i]
    if t - ts > max_back:
        return None
    v = micro[market][ts]
    return {"ts_hm": hm(ts), "lag_sec": t - ts,
            "bar_top5_bp": v[0], "bar_all_bp": v[1], "spread_bp10": v[2],
            "bid_depth5_krw": v[3], "bid_conc5_bp": v[4], "buy_ratio_bp": v[5],
            "net_buy_krw": v[6], "n_trades": v[7], "ask_depth5_krw": v[8]}


def sellable(micro_row, minute_turnover_krw, notional=1_000_000):
    if micro_row is None:
        return "호가 미기록"
    depth = micro_row.get("bid_depth5_krw") or 0
    spread = micro_row.get("spread_bp10")
    if depth < notional:
        return "부족(잔존매수<100만원)"
    if spread is None or spread > 500:      # spread_bp10 은 0.1bp 단위 → 500 = 50bp
        return "얇음(스프레드>50bp)"
    if minute_turnover_krw is not None and minute_turnover_krw <= 0:
        return "체결 없음"
    return "가능(잔존 %.0f배)" % (depth / notional)


# ------------------------------------------------------------------ 경로/시뮬레이션
def build_path(bars, tr):
    m = tr["symbol"]
    e0 = tr["entry_ts_epoch"]
    d = bars.get(m, e0, e0 + 7200)
    path = []
    last_px = None
    for k in range(0, 121):
        t = e0 + k * 60
        b = d.get(t)
        if b:
            last_px = b[3]
        path.append({"k": k, "ts": hm(t),
                     "o": b[0] if b else None, "h": b[1] if b else None,
                     "l": b[2] if b else None,
                     "c": b[3] if b else (last_px if k == 120 else None),
                     "gap": b is None,
                     "tp": b[5] if b else None})
    # 마지막 봉이 비면 그 이전 마지막 관측을 120분 값으로 쓴다(원장의 last_bar 규칙과 동일)
    if path[120]["c"] is None:
        prev = [x for x in path[:120] if x["c"] is not None]
        if prev:
            path[120]["c"] = prev[-1]["c"]
            path[120]["filled_from"] = prev[-1]["k"]
    return path


def path_stats(path, entry_price, hold_min=120):
    """hold_min = 원장 실제 보유(분). 그 이후 봉은 경로 통계에서 뺀다(청산 뒤 가격)."""
    hm_ = max(1, min(120, int(hold_min or 120)))
    marks = {}
    for k in (5, 15, 30, 60, 90, 120):
        if k > hm_:
            marks[str(k)] = None
            continue
        marks[str(k)] = r3(pnl_at(entry_price, path[k]["c"])) if path[k]["c"] else None
    lo = hi = None
    for x in path[1:hm_ + 1]:
        if x["l"] is None:
            continue
        pl = pnl_at(entry_price, x["l"])
        ph = pnl_at(entry_price, x["h"])
        if lo is None or pl < lo[0]:
            lo = (pl, x["k"], x["ts"])
        if hi is None or ph > hi[0]:
            hi = (ph, x["k"], x["ts"])
    first = {}
    for lvl in (-2, -3, -5, -8, -10, -20):
        hit = None
        for x in path[1:hm_ + 1]:
            if x["l"] is None:
                continue
            if pnl_at(entry_price, x["l"]) <= lvl:
                hit = {"k": x["k"], "ts": x["ts"], "pnl_bar_close": r3(pnl_at(entry_price, x["c"]))}
                break
        first[str(lvl)] = hit
    worst = None
    for a, b in zip(path[:hm_], path[1:hm_ + 1]):
        if a["c"] is None or b["c"] is None or not a["c"]:
            continue
        d = (b["c"] / a["c"] - 1.0) * 100.0
        if worst is None or d < worst[0]:
            worst = (d, b["k"], b["ts"])
    return {"marks": marks, "mae": r3(lo[0]) if lo else None,
            "mae_k": lo[1] if lo else None, "mae_ts": lo[2] if lo else None,
            "mfe": r3(hi[0]) if hi else None, "mfe_k": hi[1] if hi else None,
            "mfe_ts": hi[2] if hi else None,
            "first_hit": first,
            "worst_1m": {"pct": r3(worst[0]) if worst else None,
                         "k": worst[1] if worst else None, "ts": worst[2] if worst else None},
            "missing_bars": sum(1 for x in path[1:] if x["gap"])}


def simulate_exit(path, entry_price, kind, param):
    bars = [x for x in path[1:] if x["l"] is not None]
    if kind == "time":
        tgt = next((x for x in bars if x["k"] >= param), None)
        if tgt is None or tgt["c"] is None:
            return None
        return r3(pnl_at(entry_price, tgt["c"])), tgt["k"], tgt["ts"], tgt["c"]
    if kind == "sl":
        level = entry_price * (1 + param / 100.0)
        for x in bars:
            if x["l"] <= level:
                fill = x["o"] if x["o"] and x["o"] < level else level
                return r3(pnl_at(entry_price, fill)), x["k"], x["ts"], fill
        return None
    if kind == "trail":
        peak = entry_price
        for x in bars:
            stop = peak * (1 - param / 100.0)
            if x["l"] <= stop:
                fill = x["o"] if x["o"] and x["o"] < stop else stop
                return r3(pnl_at(entry_price, fill)), x["k"], x["ts"], fill
            if x["c"] and x["c"] > peak:
                peak = x["c"]
        return None
    if kind == "time_if_loss":
        cut, = param
        tgt = next((x for x in bars if x["k"] >= cut), None)
        end = next((x for x in bars if x["k"] >= 120), None)
        if tgt is None or end is None or tgt["c"] is None or end["c"] is None:
            return None
        p_t = pnl_at(entry_price, tgt["c"])
        if p_t < 0:
            return r3(p_t), tgt["k"], tgt["ts"], tgt["c"]
        return r3(pnl_at(entry_price, end["c"])), end["k"], end["ts"], end["c"]
    raise ValueError(kind)


EXIT_RULES = [("X1_SL2", "sl", -2), ("X1_SL3", "sl", -3), ("X1_SL5", "sl", -5),
              ("X1_SL8", "sl", -8), ("X2_T15", "time", 15), ("X2_T30", "time", 30),
              ("X2_T60", "time", 60), ("X2_T90", "time", 90),
              ("X3_TR3", "trail", 3), ("X3_TR5", "trail", 5),
              ("X4_C30L", "time_if_loss", (30,))]


def eval_exit_rules(trades, bars, paths):
    """trades: [{'id','entry_price','actual','hold_sec'}], paths: id -> path.

    기준선은 **원장 실현 손익**(actual). 규칙이 발동하지 않으면 delta=0(원장 그대로),
    발동 시점이 원장 청산 시점보다 늦으면 그 거래는 규칙 대상이 아니다.
    """
    out = {}
    for name, kind, param in EXIT_RULES:
        total = 0.0
        n = 0
        better = worse = 0
        give_up = 0.0
        detail = {}
        for t in trades:
            if t["actual"] is None:
                continue
            n += 1
            o = simulate_exit(paths[t["id"]], t["entry_price"], kind, param)
            if o is None:
                continue                       # 미발동 → 원장 그대로
            if o[1] * 60 > (t.get("hold_sec") or 7200):
                continue                       # 원장 청산 뒤에야 발동
            delta = o[0] - t["actual"]
            total += delta
            if delta > 0.01:
                better += 1
            elif delta < -0.01:
                worse += 1
                give_up += -delta
            detail[t["id"]] = {"pnl": o[0], "k": o[1], "ts": o[2], "delta": r3(delta)}
        # 상위 기여 제외(이상치 의존도)
        deltas = [v["delta"] for v in detail.values()]
        ex1 = r3(total - max(deltas)) if deltas else None
        ex3 = r3(total - sum(sorted(deltas)[-3:])) if len(deltas) > 3 else None
        saved = sum(d for d in deltas if d > 0)
        out[name] = {"n": n, "n_triggered": len(deltas), "net_delta_pct": r3(total),
                     "mean_delta_pct": r3(total / n) if n else None,
                     "better": better, "worse": worse,
                     "saved_pct": r3(saved),
                     "give_up_on_winners_pct": r3(give_up),
                     "net_ex_top1": ex1, "net_ex_top3": ex3,
                     "detail": detail}
    return out


# ------------------------------------------------------------------ 원장
def load_ledgers():
    out = {}
    for f, k in (("forward_trades_gen3.json", "GEN3"),
                 ("forward_trades_zvol.json", "ZVOL"),
                 ("forward_trades_gen2.json", "GEN2")):
        p = STATE / f
        if p.exists():
            out[k] = json.loads(p.read_text(encoding="utf-8"))
    return out


def main():
    led = load_ledgers()
    g3, zv = led["GEN3"], led.get("ZVOL", {"closed": [], "open": []})

    closes = Closes()
    closes.load(CLOSE_LO, CLOSE_HI)
    bars = Bars()
    micro, mtsl = load_micro()

    # R2/R1 사전 등록 게이트 관측(09:34 등록, 12:24~13:15 거래보다 앞선다)
    r2_obs = {}
    if R2_SHADOW.exists():
        sh = json.loads(R2_SHADOW.read_text(encoding="utf-8"))
        for o in sh.get("obs", []):
            r2_obs[o["id"]] = o

    def gate_flags(t):
        o = r2_obs.get(t["id"])
        if o and o.get("regime"):
            reg = o["regime"]
            b = reg.get("btc_ret_60m")
            br = reg.get("breadth_60m")
            if b is not None:
                return {"source": "shadow_obs", "btc60": round(b, 3),
                        "breadth60": round(br, 3) if br is not None else None,
                        "R2": b >= 0.0, "R1": (br is not None and br >= 0.40)}
        e = t["entry_ts_epoch"]
        b = closes.ret("KRW-BTC", e, 60)
        br = closes.breadth(e, 60)
        return {"source": "recomputed", "btc60": r3(b),
                "breadth60": br["up_share"] if br else None,
                "R2": (b is not None and b >= 0.0),
                "R1": bool(br and br["up_share"] >= 0.40)}

    allg3 = [t for t in (g3["closed"] + g3["open"])
             if t.get("entry_ts") and t.get("status") in ("closed", "open")]
    allzv = [t for t in (zv.get("closed", []) + zv.get("open", [])) if t.get("entry_ts")]

    # ---------------- 구간 A/B/C 재현 ----------------
    settled = sorted([t for t in g3["closed"] if t.get("settled_at")], key=lambda t: t["settled_at"])
    # 14:08 정산분(ARDR)은 14:08 장부에 이미 포함돼 있어 제외 — 14:08→15:13 델타만 센다.
    A = [t for t in settled if "2026-11-28T14:09:00" <= t["settled_at"] < "2026-11-28T15:13:00"]
    B = [t for t in settled if "2026-11-28T15:13:00" <= t["settled_at"] < "2026-11-28T15:23:00"]
    C = [t for t in settled if "2026-11-28T15:23:00" <= t["settled_at"] < "2026-11-28T17:04:00"]
    batch = {}
    for t in A + B + C:
        k = t["settled_at"][11:16]
        b = batch.setdefault(k, {"n": 0, "sum_pnl": 0.0})
        b["n"] += 1
        b["sum_pnl"] = round(b["sum_pnl"] + t["pnl_pct"], 3)

    # ---------------- 모집단 ----------------
    def n_open_at(t_ep, src=None):
        s = src if src is not None else allg3
        n = 0
        for o in s:
            e = o.get("entry_ts_epoch")
            if not e:
                continue
            x = o.get("exit_ts_epoch") or (e + 7200)
            if e <= t_ep < x:
                n += 1
        return n

    def prior_same(t, minutes=120):
        return [{"id": o["id"], "entry_ts": o["entry_ts"], "exit_ts": o.get("exit_ts"),
                 "pnl_pct": o.get("pnl_pct")}
                for o in allg3
                if o is not t and o.get("symbol") == t["symbol"] and o.get("entry_ts_epoch")
                and 0 < t["entry_ts_epoch"] - o["entry_ts_epoch"] <= minutes * 60]

    def day_range(t):
        m = t.get("metrics") or {}
        if m.get("day_range_pct") is not None:
            return m["day_range_pct"]
        e = t["entry_ts_epoch"]
        d0 = int(datetime.fromtimestamp(e, KST).replace(hour=0, minute=0, second=0).timestamp())
        d = bars.get(t["symbol"], d0, e)
        hs = [b[1] for b in d.values() if b[1]]
        ls = [b[2] for b in d.values() if b[2]]
        if not hs or not ls or min(ls) <= 0:
            return None
        return (max(hs) / min(ls) - 1.0) * 100.0

    def day_pos(t):
        m = t.get("metrics") or {}
        if m.get("intraday_pos") is not None:
            return m["intraday_pos"]
        e = t["entry_ts_epoch"]
        d0 = int(datetime.fromtimestamp(e, KST).replace(hour=0, minute=0, second=0).timestamp())
        d = bars.get(t["symbol"], d0, e)
        if not d:
            return None
        ordered = [d[k] for k in sorted(d)]
        hi = max(b[1] for b in ordered)
        lo = min(b[2] for b in ordered if b[2] > 0)
        c = ordered[-1][3]
        if hi <= lo:
            return None
        return (c - lo) / (hi - lo)

    def enrich(t):
        e = t["entry_ts_epoch"]
        path = build_path(bars, t)
        sim120 = path[120]["c"]
        row = {
            "id": t["id"], "symbol": t["symbol"], "entry_ts": t["entry_ts"],
            "entry_ts_epoch": e,
            "exit_ts": t.get("exit_ts"), "exit_ts_epoch": t.get("exit_ts_epoch"),
            "exit_reason": t.get("exit_reason"),
            "entry_price": t["entry_price"], "exit_price": t.get("exit_price"),
            "pnl_pct": t.get("pnl_pct"), "hold_sec": t.get("hold_sec"),
            "recv_lag_sec": t.get("recv_lag_sec"), "ledger_label": t.get("ledger_label"),
            "settled_at": t.get("settled_at"),
            "sim120": r3(pnl_at(t["entry_price"], sim120)) if sim120 else None,
            "actual": t.get("pnl_pct"),
            "bars_missing": path[120].get("filled_from"),
        }
        row["btc15"] = r3(closes.ret("KRW-BTC", e, 15))
        row["btc60"] = r3(closes.ret("KRW-BTC", e, 60))
        b15 = closes.breadth(e, 15)
        b60 = closes.breadth(e, 60)
        row["breadth15"] = b15
        row["breadth60"] = b60
        row["sym5"] = r3(closes.ret(t["symbol"], e, 5))
        row["sym15"] = r3(closes.ret(t["symbol"], e, 15))
        row["sym60"] = r3(closes.ret(t["symbol"], e, 60))
        row["rel15"] = r3(row["sym15"] - b15["median_ret"]) if (row["sym15"] is not None and b15) else None
        row["day_range"] = r3(day_range(t))
        row["day_pos"] = r3(day_pos(t), 4)
        row["turnover60"] = t.get("liquidity_turnover_60m") or (t.get("metrics") or {}).get("turnover_60m_krw")
        row["n_open"] = n_open_at(e)
        row["n_open_zvol"] = n_open_at(e, allzv)
        row["prior_same"] = prior_same(t)
        row["concurrent_1m"] = sum(1 for o in allg3
                                   if o.get("entry_ts_epoch") and abs(o["entry_ts_epoch"] - e) <= 60)
        row["path"] = path_stats(path, t["entry_price"], (t.get("hold_sec") or 7200) // 60)
        row["during"] = {}
        for k in (30, 60, 120):
            b = closes.breadth(e + k * 60, 15)
            row["during"]["m%d" % k] = {
                "btc15": r3(closes.ret("KRW-BTC", e + k * 60, 15)),
                "breadth15_up": b["up_share"] if b else None,
                "median15": b["median_ret"] if b else None}
        row["gate"] = gate_flags(t)
        return row, path

    P = sorted([t for t in allg3 if POP_LO <= t["entry_ts"] < POP_HI], key=lambda t: t["entry_ts"])
    today_rows, today_paths = [], {}
    for t in P:
        r, p = enrich(t)
        today_rows.append(r)
        today_paths[r["id"]] = p

    # 오늘 16건 호가만 별도(마이크로 수집은 11-27 20:47 개시 → 오늘만 유효)
    for r in today_rows:
        t = next(x for x in P if x["id"] == r["id"])
        m_in = micro_at(micro, mtsl, r["symbol"], t["entry_ts_epoch"])
        x_ep = t.get("exit_ts_epoch") or t["entry_ts_epoch"] + 7200
        m_out = micro_at(micro, mtsl, r["symbol"], x_ep)
        r["micro_entry"] = m_in
        r["micro_exit"] = m_out
        tb = bars.get(r["symbol"], t["entry_ts_epoch"], t["entry_ts_epoch"])
        r["turnover_entry_1m"] = (tb.get(t["entry_ts_epoch"]) or (None,) * 6)[5]
        r["sellable_at_entry"] = sellable(m_in, r["turnover_entry_1m"])
        r["sellable_at_exit"] = sellable(m_out, (bars.get(r["symbol"], x_ep, x_ep).get(x_ep) or (None,) * 6)[5])

    # ---------------- 최근 4일 590건(오늘 제외 표본) ----------------
    hist = [t for t in g3["closed"] if t.get("entry_ts") and t["entry_ts"][:10] < TODAY]
    hist_rows, hist_paths = [], {}
    for t in hist:
        r, p = enrich(t)
        hist_rows.append(r)
        hist_paths[r["id"]] = p

    # ---------------- 진입 차단 규칙 평가 ----------------
    def entry_rule_set(rows):
        return {
            "R2_btc60_ge0 (사전등록)": lambda r: r["gate"]["R2"],
            "R1_breadth60_ge40 (사전등록)": lambda r: r["gate"]["R1"],
            "R4_R1orR2 (사전등록)": lambda r: r["gate"]["R2"] or r["gate"]["R1"],
            "N1_breadth60_lt40 (냉각차단)": lambda r: r["breadth60"] and r["breadth60"]["up_share"] < 0.40,
            "N2_breadth15_lt40 (냉각차단)": lambda r: r["breadth15"] and r["breadth15"]["up_share"] < 0.40,
            "N3_dayrange_ge10": lambda r: r["day_range"] is not None and r["day_range"] >= 10.0,
            "N4_daypos_ge0.10": lambda r: r["day_pos"] is not None and r["day_pos"] >= 0.10,
            "N5_sym15_le_m2": lambda r: r["sym15"] is not None and r["sym15"] <= -2.0,
            "N6_rel15_le_m1": lambda r: r["rel15"] is not None and r["rel15"] <= -1.0,
            "N7_open_ge6": lambda r: r["n_open"] is not None and r["n_open"] >= 6,
            "N8_dup_same_symbol120": lambda r: bool(r["prior_same"]),
            "N9_turnover60_lt50m": lambda r: r["turnover60"] is not None and r["turnover60"] < 5e7,
            "N10_buy_ratio_lt4000": lambda r: (r.get("micro_entry") or {}).get("buy_ratio_bp") is not None
                                              and r["micro_entry"]["buy_ratio_bp"] < 4000,
        }

    def eval_entry(rows, rules):
        base = sum(r["actual"] for r in rows if r["actual"] is not None)
        out = {}
        for name, fn in rules.items():
            blk = [r for r in rows if r["actual"] is not None and fn(r)]
            if not blk:
                out[name] = {"n_blocked": 0}
                continue
            pn = [r["actual"] for r in blk]
            avoided = -sum(x for x in pn if x < 0)
            missed = sum(x for x in pn if x > 0)
            losers = sum(1 for x in pn if x < 0)
            savings = [-x for x in pn if x < 0]
            out[name] = {
                "n_blocked": len(pn),
                "block_rate": round(len(pn) / max(1, sum(1 for r in rows if r["actual"] is not None)), 3),
                "losses_blocked": losers,
                "wins_blocked": len(pn) - losers,
                "precision_loss": round(losers / len(pn), 3),
                "avoided_loss_pct": r3(avoided),
                "missed_gain_pct": r3(missed),
                "net_pct": r3(avoided - missed),
                "net_ex_top1": r3(avoided - missed - (max(savings) if savings else 0)),
                "net_ex_top3": r3(avoided - missed - sum(sorted(savings)[-3:])) if len(savings) > 3 else None,
                "share_of_session_loss": r3(avoided / -base, 3) if base < 0 else None,
                "blocked_ids": [r["id"] for r in blk],
            }
        return out, base

    today_entry, today_base = eval_entry(today_rows, entry_rule_set(today_rows))
    hist_entry, hist_base = eval_entry(hist_rows, entry_rule_set(hist_rows))

    # ---------------- 청산 규칙 평가 ----------------
    def exit_pack(rows, paths):
        tr = [{"id": r["id"], "entry_price": r["entry_price"], "actual": r["actual"],
               "hold_sec": r["hold_sec"]} for r in rows]
        return eval_exit_rules(tr, bars, paths)

    today_exit = exit_pack(today_rows, today_paths)
    hist_exit = exit_pack(hist_rows, hist_paths)

    # ---------------- 16건 ----------------
    ids16 = [t["id"] for t in A] + [t["id"] for t in B]
    by_id = {r["id"]: r for r in today_rows}
    e16 = [by_id[i] for i in ids16 if i in by_id]

    # 판정 기준(사전 고정):
    #  A. 진입 전 회피 가능 = (a) 사전 등록 게이트(R2/R1/R4)가 차단하고 그 게이트가 오늘 세션
    #     net>0 이며, 또는 (b) 신규 후보 규칙이 오늘 세션 net>0 + 정밀도≥0.8 + 차단율≤0.35 +
    #     오늘 제외 4일 표본에서도 net>0 + ex-top3>0 을 만족하고 그 거래를 차단.
    #  B. 진입 후 손실 축소 가능 = 오늘·4일 양쪽 net>0 이고 양쪽 ex-top3>0 인 청산 규칙이
    #     그 거래 손실의 30% 이상이면서 최소 1.0%p 이상을 줄인다(작은 손실의 미미한 개선 제외).
    #  C. 그 외 = 당시 데이터로 판단 불가.
    def viable_entry_rules():
        ok = {}
        for name, v in today_entry.items():
            if not v.get("n_blocked") or not (v.get("net_pct") or 0) > 0:
                continue
            prereg = "사전등록" in name
            hist = hist_entry.get(name, {})
            if prereg:
                ok[name] = {"basis": "prereg", "today": v, "hist": hist}
            elif (v.get("precision_loss", 0) >= 0.8 and v.get("block_rate", 1) <= 0.35
                  and (hist.get("net_pct") or -1) > 0 and (hist.get("net_ex_top3") or -1) > 0):
                ok[name] = {"basis": "new_robust", "today": v, "hist": hist}
        return ok

    def viable_exit_rules():
        ok = {}
        for name, v in today_exit.items():
            h = hist_exit.get(name, {})
            if (v.get("net_delta_pct") or 0) > 0 and (v.get("net_ex_top3") or 0) > 0 \
               and (h.get("net_delta_pct") or 0) > 0 and (h.get("net_ex_top3") or 0) > 0:
                ok[name] = {"today": v, "hist": h}
        return ok

    vent, vexit = viable_entry_rules(), viable_exit_rules()

    verdicts = []
    for r in e16:
        base = r["actual"]
        flags = [k for k in today_entry if today_entry[k].get("n_blocked")
                 and r["id"] in today_entry[k]["blocked_ids"]]
        applied = [k for k in flags if k in vent]
        best_x, best_d = None, 0.0
        for k in vexit:
            d = today_exit[k]["detail"].get(r["id"], {}).get("delta")
            if d is not None and d > best_d:
                best_x, best_d = k, d
        if base is not None and base < 0 and applied:
            verdict = "진입 전 회피 가능"
        elif base is not None and base < 0 and best_x and best_d >= max(1.0, 0.3 * (-base)):
            verdict = "진입 후 손실 축소 가능"
        else:
            verdict = "당시 데이터로 판단 불가"
        ev = today_exit[best_x]["detail"].get(r["id"]) if best_x else None
        verdicts.append({
            "id": r["id"], "symbol": r["symbol"], "entry_ts": r["entry_ts"],
            "exit_ts": r["exit_ts"], "hold_min": (r["hold_sec"] or 0) // 60,
            "pnl": r["pnl_pct"], "sim120": r["sim120"],
            "flags": flags, "applied": applied,
            "best_exit": best_x, "best_exit_delta": r3(best_d),
            "best_exit_evidence": ev,
            "best_exit_sellable": (sellable(micro_at(micro, mtsl, r["symbol"],
                                                    r["entry_ts_epoch"] + int(ev["k"]) * 60), None)
                                  if ev else None),
            "verdict": verdict,
        })

    # ---------------- 일별 견고성 ----------------
    all_rows = today_rows + hist_rows
    def day_of(r):
        return r["entry_ts"][:10]
    entry_by_day = {}
    for name, fn in entry_rule_set(all_rows).items():
        per = {}
        for r in all_rows:
            if r["actual"] is None:
                continue
            d = day_of(r)
            b = per.setdefault(d, {"n_blocked": 0, "net": 0.0})
            if fn(r):
                b["n_blocked"] += 1
                b["net"] = r3(b["net"] - r["actual"])
        entry_by_day[name] = per
    exit_by_day = {}
    for name, kind, param in EXIT_RULES:
        per = {}
        for r in all_rows:
            if r["actual"] is None:
                continue
            d = day_of(r)
            per.setdefault(d, {"n_triggered": 0, "net": 0.0})
            path = today_paths.get(r["id"]) or hist_paths.get(r["id"])
            if path is None:
                continue
            o_ = simulate_exit(path, r["entry_price"], kind, param)
            if o_ is None or o_[1] * 60 > (r.get("hold_sec") or 7200):
                continue
            per[d]["n_triggered"] += 1
            per[d]["net"] = r3(per[d]["net"] + (o_[0] - r["actual"]))
        exit_by_day[name] = per

    # ---------------- 동시 노출 상한(FIFO) 시뮬 ----------------
    def cap_sim(trades, cap, seed=True):
        """진입 시각 순 FIFO, 동시 보유 < cap 일 때만 진입. seed=True 면 시작 시점 기존 보유 포함."""
        seq = sorted([t for t in trades if t.get("entry_ts_epoch")],
                     key=lambda t: t["entry_ts_epoch"])
        holding = []          # (exit_epoch, id)
        # 12:00 이전 진입해 아직 살아 있는 포지션을 채워 넣는다
        t0 = seq[0]["entry_ts_epoch"] if seq else 0
        if seed:
            for t in allg3:
                if t.get("entry_ts_epoch") and t["entry_ts_epoch"] < t0 \
                   and (t.get("exit_ts_epoch") or 0) > t0:
                    holding.append((t.get("exit_ts_epoch") or t0, t["id"]))
        taken, skipped = [], []
        def _pnl(t):
            return t["actual"] if "actual" in t else t.get("pnl_pct")
        for t in seq:
            e = t["entry_ts_epoch"]
            holding = [(x, i) for x, i in holding if x > e]
            if cap is not None and len(holding) >= cap:
                skipped.append(t)
                continue
            taken.append(t)
            holding.append((t.get("exit_ts_epoch") or e + 7200, t["id"]))
        return {"cap": cap, "taken_n": len(taken), "skipped_n": len(skipped),
                "taken_sum": r3(sum(_pnl(t) or 0 for t in taken)),
                "skipped_sum": r3(sum(_pnl(t) or 0 for t in skipped)),
                "skipped_ids": [t["id"] for t in skipped]}

    today_caps = [cap_sim(today_rows, c, seed=True) for c in (None, 20, 10, 5, 3)]
    today_caps_fresh = [cap_sim(today_rows, c, seed=False) for c in (None, 20, 10, 5, 3)]
    # 표본 고정: 15:12 이전 진입분만(원장이 계속 자라므로 실행마다 집합이 달라지지 않게)
    fourday = [t for t in (g3["closed"] + g3["open"])
               if t.get("entry_ts") and t["entry_ts"] < POP_HI and t.get("pnl_pct") is not None]
    all_caps = [cap_sim(fourday, c) for c in (None, 20, 10, 5, 3)]

    # ---------------- 30분 시간 버킷 ----------------
    buckets = {}
    for r in today_rows:
        e = r["entry_ts_epoch"]
        k = datetime.fromtimestamp(e, KST).strftime("%H") + ":" + ("00" if datetime.fromtimestamp(e, KST).minute < 30 else "30")
        b = buckets.setdefault(k, {"n": 0, "sum_pnl": 0.0, "wins": 0,
                                   "br15": r["breadth15"]["up_share"] if r["breadth15"] else None,
                                   "btc60": r["btc60"]})
        b["n"] += 1
        b["sum_pnl"] = r3(b["sum_pnl"] + (r["actual"] or 0))
        b["wins"] += 1 if (r["actual"] or 0) > 0 else 0

    # 16건 가격 재현 대조(봉 open/close vs 원장 entry/exit)
    price_repro = []
    for r in e16:
        t = next(x for x in allg3 if x["id"] == r["id"])
        eb = bars.get(r["symbol"], t["entry_ts_epoch"], t["entry_ts_epoch"]).get(t["entry_ts_epoch"])
        xb = bars.get(r["symbol"], t.get("exit_ts_epoch") or 0, t.get("exit_ts_epoch") or 0).get(t.get("exit_ts_epoch") or 0)
        price_repro.append({
            "id": r["id"], "symbol": r["symbol"],
            "entry": r["entry_price"], "bar_open": eb[0] if eb else None,
            "exit": r["exit_price"], "bar_close": xb[3] if xb else None,
            "entry_match": bool(eb and abs(eb[0] - r["entry_price"]) < 1e-9),
            "exit_match": bool(xb and r["exit_price"] is not None and abs(xb[3] - r["exit_price"]) < 1e-9),
        })

    # 4일 최대 동시 보유
    evs = []
    for t in (g3["closed"] + g3["open"]):
        if t.get("entry_ts_epoch"):
            evs.append((t["entry_ts_epoch"], 1, t["id"]))
            evs.append((t.get("exit_ts_epoch") or (t["entry_ts_epoch"] + 7200), -1, t["id"]))
    evs.sort(key=lambda x: (x[0], x[1]))
    cur = mx = 0
    for _e, d, _i in evs:
        cur += d
        mx = max(mx, cur)
    max_open_4d = mx

    # 4일 최대 동시 보유
    evs = []
    for t in (g3["closed"] + g3["open"]):
        if t.get("entry_ts_epoch"):
            evs.append((t["entry_ts_epoch"], 1, t["id"]))
            evs.append((t.get("exit_ts_epoch") or (t["entry_ts_epoch"] + 7200), -1, t["id"]))
    evs.sort(key=lambda x: (x[0], x[1]))
    cur = mx = 0
    for _e, d, _i in evs:
        cur += d
        mx = max(mx, cur)
    max_open_4d = mx

    # ---------------- 청산 발동 시점 매도 가능성 ----------------
    trig_liq = {}
    for v in verdicts:
        ev = v.get("best_exit_evidence")
        if not ev:
            continue
        tt = next(x for x in allg3 if x["id"] == v["id"])["entry_ts_epoch"] + int(ev["k"]) * 60
        mr = micro_at(micro, mtsl, v["symbol"], tt)
        bb = bars.get(v["symbol"], tt - 300, tt)
        tv5 = sum((b[5] or 0) for b in bb.values())
        tv1 = (bb.get(tt) or (None,) * 6)[5]
        trig_liq[v["id"]] = {
            "ts": ev["ts"], "rule": v["best_exit"],
            "macro": {k: mr[k] for k in ("ts_hm", "lag_sec", "bid_depth5_krw",
                                         "spread_bp10", "buy_ratio_bp", "bar_top5_bp")} if mr else None,
            "depth_x_1mkrw": round((mr["bid_depth5_krw"] or 0) / 1e6, 1) if mr else None,
            "spread_bp": round(mr["spread_bp10"] / 10, 1) if mr else None,
            "turnover_1m_krw": tv1, "turnover_5m_krw": round(tv5, 0),
            "sellable": sellable(mr, tv1),
        }

    # ---------------- 저장용 정리 ----------------
    def slim(r, keep_path=False):
        x = {k: v for k, v in r.items() if k not in ("path", "during", "prior_same")}
        x["during"] = r["during"]
        if r["prior_same"]:
            x["prior_same"] = r["prior_same"]
        if keep_path:
            x["path"] = r["path"]
        return x

    out = {
        "as_of": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "sources": {
            "ledger": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json (mode=ro)",
            "candles": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db candles_1m (mode=ro)",
            "micro": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db micro_5m (mode=ro, 11-27 20:47 개시)",
            "prereg_gate": "scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json (09:34 등록)",
            "cost": "왕복 0.20% = 수수료 0.05%×2 + 슬리피지 0.05%×2",
        },
        "window_repro": {
            "A": {"n": len(A), "sum_pnl": r3(sum(t["pnl_pct"] for t in A)),
                  "target": {"n": 14, "sum_pnl": -48.683},
                  "ids": [{"id": t["id"], "symbol": t["symbol"], "entry": t["entry_ts"],
                           "exit": t["exit_ts"], "settled": t["settled_at"], "pnl": t["pnl_pct"]} for t in A]},
            "B": {"n": len(B), "sum_pnl": r3(sum(t["pnl_pct"] for t in B)),
                  "target": {"n": 2, "sum_pnl": -46.324},
                  "ids": [{"id": t["id"], "symbol": t["symbol"], "entry": t["entry_ts"],
                           "exit": t["exit_ts"], "settled": t["settled_at"], "pnl": t["pnl_pct"]} for t in B]},
            "C": {"n": len(C), "sum_pnl": r3(sum(t["pnl_pct"] for t in C))},
            "batches": dict(sorted(batch.items())),
            "total": {"n": len(A) + len(B) + len(C),
                      "sum_pnl": r3(sum(t["pnl_pct"] for t in A + B + C))},
            "snapshot_1438_to_1703": {"closed_delta": 1817 - 1744, "sum_delta": r3(-192.317 + 39.087)},
            "monitor_1703": {"closed": 1817, "sum_pnl_pct": -192.317},
            "ledger_now": {"gen3_n_closed": g3["stats"].get("n_closed"),
                           "gen3_sum_pnl_pct": g3["stats"].get("sum_pnl_pct"),
                           "zvol_n_closed": zv.get("stats", {}).get("n_closed"),
                           "zvol_sum_pnl_pct": zv.get("stats", {}).get("sum_pnl_pct"),
                           "gen3_stats_sum_plus_zvol": r3((g3["stats"].get("sum_pnl_pct") or 0)
                                                          + (zv.get("stats", {}).get("sum_pnl_pct") or 0))},
        },
        "population": {
            "today_window": [POP_LO, POP_HI],
            "today_n": len(today_rows),
            "today_wins": sum(1 for r in today_rows if (r["actual"] or 0) > 0),
            "today_losses": sum(1 for r in today_rows if (r["actual"] or 0) <= 0),
            "today_sum_sim": r3(today_base),
            "today_sum_ledger": r3(sum(r["pnl_pct"] for r in today_rows if r["pnl_pct"] is not None)),
            "hist_n": len(hist_rows),
            "hist_wins": sum(1 for r in hist_rows if (r["actual"] or 0) > 0),
            "hist_sum_sim": r3(hist_base),
            "repro_max_abs_diff": max((abs(r["sim120"] - r["pnl_pct"]) for r in today_rows
                                       if r["pnl_pct"] is not None and r["sim120"] is not None), default=None),
            "repro_n": sum(1 for r in today_rows if r["pnl_pct"] is not None and r["sim120"] is not None),
        },
        "entry_rules_today": {k: {kk: vv for kk, vv in v.items() if kk != "blocked_ids"} for k, v in today_entry.items()},
        "entry_rules_hist": {k: {kk: vv for kk, vv in v.items() if kk != "blocked_ids"} for k, v in hist_entry.items()},
        "exit_rules_today": {k: {kk: vv for kk, vv in v.items() if kk != "detail"} for k, v in today_exit.items()},
        "exit_rules_hist": {k: {kk: vv for kk, vv in v.items() if kk != "detail"} for k, v in hist_exit.items()},
        "exit_rules_today_detail": {k: v["detail"] for k, v in today_exit.items()},
        "viable_entry": {k: {"basis": v["basis"], "today": v["today"], "hist": v["hist"]} for k, v in vent.items()},
        "viable_exit": list(vexit),
        "trades_16": [slim(r, keep_path=True) for r in e16],
        "control_wins": [slim(r) for r in today_rows if (r["actual"] or 0) > 0],
        "control_losses_other": [slim(r) for r in today_rows
                                 if (r["actual"] or 0) <= 0 and r["id"] not in ids16],
        "verdicts": verdicts,
        "trigger_liquidity": trig_liq,
        "concurrency": {
            "n_open_at_entry_min": min(r["n_open"] for r in today_rows),
            "n_open_at_entry_median": sorted(r["n_open"] for r in today_rows)[len(today_rows) // 2],
            "n_open_at_entry_max": max(r["n_open"] for r in today_rows),
            "max_open_4day": max_open_4d,
            "cap_sim_today_seeded": today_caps,
            "cap_sim_today_fresh": today_caps_fresh,
            "cap_sim_4day": all_caps,
        },
        "time_buckets": dict(sorted(buckets.items())),
        "entry_rules_by_day": entry_by_day,
        "exit_rules_by_day": exit_by_day,
        "price_repro": price_repro,
    }
    EVAL.mkdir(parents=True, exist_ok=True)
    p = EVAL / "p106_gen3_loss16_attribution_20261128.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")

    # ---------------- 콘솔 요약 ----------------
    print("wrote", p)
    print("A", len(A), r3(sum(t['pnl_pct'] for t in A)), "| B", len(B), r3(sum(t['pnl_pct'] for t in B)),
          "| C", len(C), r3(sum(t['pnl_pct'] for t in C)), "| total", len(A + B + C),
          r3(sum(t['pnl_pct'] for t in A + B + C)))
    print("pop today", out["population"]["today_n"], out["population"]["today_sum_sim"],
          "hist", out["population"]["hist_n"], out["population"]["hist_sum_sim"],
          "repro_max_diff", out["population"]["repro_max_abs_diff"], out["population"]["repro_n"])
    print("\nENTRY today / hist")
    for k in today_entry:
        t, h = today_entry[k], hist_entry[k]
        print(" %-28s today n=%3s net=%8s prec=%5s | hist n=%3s net=%8s prec=%5s ex3=%8s"
              % (k, t.get("n_blocked"), t.get("net_pct"), t.get("precision_loss"),
                 h.get("n_blocked"), h.get("net_pct"), h.get("precision_loss"), h.get("net_ex_top3")))
    print("\nEXIT today / hist")
    for k in today_exit:
        t, h = today_exit[k], hist_exit[k]
        print(" %-12s today n=%3s net=%8s ex3=%8s | hist net=%8s ex3=%8s"
              % (k, t.get("n"), t.get("net_delta_pct"), t.get("net_ex_top3"),
                 h.get("net_delta_pct"), h.get("net_ex_top3")))
    print("\nviable entry", list(vent), "\nviable exit", list(vexit))
    print("\nVERDICTS")
    for v in verdicts:
        print(" %s %-10s %7s %-18s %s %s %s" % (v["id"], v["symbol"], v["pnl"], v["verdict"],
                                               v["applied"], v["best_exit"], v["best_exit_delta"]))


if __name__ == "__main__":
    main()
