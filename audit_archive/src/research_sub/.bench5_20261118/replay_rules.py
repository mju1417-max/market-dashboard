#!/usr/bin/env python3
"""급등 전 탐지 0건의 원인 분해 — 완전 데이터(지연 0) vs 실제 수신 지연.

읽기 전용(mode=ro). 3개 1분봉 DB에서 **결측 없는 60분/120분 구간**만 골라 기존 규칙
(UPBIT_S1/GEN2/GEN3, KR_S3, US_S3, US_GEN16)을 재현(replay)하고, 독립 추출한 +5% 급등
사건에 대해 ①완전 데이터(지연 0)와 ②실제 수집 지연을 각각 적용해 사전 포착률을 낸다.

규칙은 research/forward_tracker.py 의 평가기를 그대로 import 해서 쓴다
(단, 벡터화를 위해 조건식을 같은 정의로 다시 적었고, 아래 self-check 에서 무작위 표본에 대해
평가기 함수와 판정이 일치하는지 대조한다).

출력: replay_results.json + 콘솔 요약
"""
import bisect
import hashlib
import json
import sqlite3
import statistics
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))

from forward_tracker import (eval_s1, eval_s3, eval_upbit_gen2, eval_upbit_gen3,  # noqa: E402
                             eval_us_gen16, kst_midnight, session_state, EVALUATORS)

DBS = {
    "upbit": dict(path=WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
                  col="market", text=True, tp=True),
    "kr": dict(path=WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               col="symbol", text=False, tp=False),
    "us": dict(path=WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               col="symbol", text=False, tp=False),
}

TRACKS = {
    "UPBIT_S1": dict(mkt="upbit", rule="S1", session="24h", liq_min=5e7, liq="tp"),
    "UPBIT_GEN2": dict(mkt="upbit", rule="GEN2", session="24h", liq_min=1e7, liq="tp"),
    "UPBIT_GEN3": dict(mkt="upbit", rule="GEN3", session="24h", liq_min=1e7, liq="tp"),
    "KR_S3": dict(mkt="kr", rule="S3", session="kr", liq_min=5e7, liq="cv"),
    "US_S3": dict(mkt="us", rule="S3", session="us", liq_min=1e5, liq="cv"),
    "US_GEN16": dict(mkt="us", rule="GEN16", session="us", liq_min=1e6, liq="cv"),
}
RULES_OF_MARKET = {"upbit": ["S1", "GEN2", "GEN3"], "kr": ["S3"], "us": ["S3", "GEN16"]}
COOLDOWN = 1800
HOLD_WINDOW = 1800       # 사건 전 30분까지의 신호를 후보로 본다
LEADS = (5, 10, 15)


# --------------------------------------------------------------------- load
def load_market_all(mkt):
    """전 종목 배열을 메모리에 둔 dict (US 처럼 종목 간 집계가 필요할 때)."""
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    con.execute("PRAGMA query_only=1")
    cols = "ts_utc, open, high, low, close, volume" + (", trade_price" if cfg["tp"] else "")
    cur = con.execute("SELECT %s, %s FROM candles_1m ORDER BY 1, 2" % (cfg["col"], cols))
    sym = None
    buf = []
    out = {}
    for row in cur:
        s = row[0]
        if s != sym:
            if sym is not None and buf:
                out[sym] = _pack(cfg, buf)
            sym, buf = s, []
        buf.append(row[1:])
    if sym is not None and buf:
        out[sym] = _pack(cfg, buf)
    con.close()
    return out


def _pack(cfg, rows_):
    n = len(rows_)
    ts = np.empty(n, dtype=np.int64)
    o = np.empty(n, dtype=np.float32); h = np.empty(n, dtype=np.float32)
    l = np.empty(n, dtype=np.float32); c = np.empty(n, dtype=np.float32)
    v = np.empty(n, dtype=np.float32)
    tp = np.empty(n, dtype=np.float32)
    for i, r in enumerate(rows_):
        if cfg["text"]:
            ts[i] = int(datetime.strptime(str(r[0])[:19], "%Y-%m-%dT%H:%M:%S")
                        .replace(tzinfo=timezone.utc).timestamp())
        else:
            ts[i] = int(float(r[0]))
        o[i], h[i], l[i], c[i], v[i] = (float(r[1]), float(r[2]), float(r[3]),
                                        float(r[4]), float(r[5]))
        tp[i] = float(r[6]) if cfg["tp"] and len(r) > 6 else 0.0
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tp=tp)


def load_market(mkt):
    """종목 단위 제너레이터 (symbol, arrays)."""
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    con.execute("PRAGMA query_only=1")
    cols = "ts_utc, open, high, low, close, volume" + (", trade_price" if cfg["tp"] else "")
    cur = con.execute("SELECT %s, %s FROM candles_1m ORDER BY 1, 2" % (cfg["col"], cols))
    sym = None
    buf = []
    out = {}

    def pack(rows_):
        n = len(rows_)
        ts = np.empty(n, dtype=np.int64)
        o = np.empty(n, dtype=np.float32); h = np.empty(n, dtype=np.float32)
        l = np.empty(n, dtype=np.float32); c = np.empty(n, dtype=np.float32)
        v = np.empty(n, dtype=np.float32)
        tp = np.empty(n, dtype=np.float32)
        for i, r in enumerate(rows_):
            if cfg["text"]:
                ts[i] = int(datetime.strptime(str(r[0])[:19], "%Y-%m-%dT%H:%M:%S")
                            .replace(tzinfo=timezone.utc).timestamp())
            else:
                ts[i] = int(float(r[0]))
            o[i], h[i], l[i], c[i], v[i] = (float(r[1]), float(r[2]), float(r[3]),
                                            float(r[4]), float(r[5]))
            tp[i] = float(r[6]) if cfg["tp"] and len(r) > 6 else 0.0
        return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tp=tp)

    for row in cur:
        s = row[0]
        if s != sym:
            if sym is not None and buf:
                yield sym, pack(buf)
            sym, buf = s, []
        buf.append(row[1:])
    if sym is not None and buf:
        yield sym, pack(buf)
    con.close()


# ------------------------------------------------------------------- rules
def rule_mask(rule, a, need_dense=60):
    """벡터화 규칙. 반환: (idx 배열, 조건 통과 boolean) — idx는 후보 봉 인덱스."""
    ts, o, h, l, c, v, tp = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tp"]
    n = len(ts)
    if rule in ("S1", "S3", "GEN2", "GEN3"):
        if n < 62:
            return np.array([], dtype=np.int64), np.array([], dtype=bool)
        i = np.arange(60, n)
        dense = (ts[i] - ts[i - 60]) == 3600
        dense &= (c[i] > 0) & (c[i - 60] > 0)
        # 접두합으로 60봉 평균 거래량
        pv = np.concatenate([[0.0], np.cumsum(v)])
        vol60 = (pv[i] - pv[i - 60]) / 60.0
        ok = dense & (vol60 > 0)
        if rule == "S1":
            vol5 = (pv[i + 1] - pv[i - 4]) / 5.0
            ret5 = c[i] / c[i - 5] - 1.0
            greens = np.array([np.count_nonzero(c[k - 4:k + 1] > o[k - 4:k + 1]) for k in i])
            ok &= (vol5 >= 3.0 * vol60) & (ret5 >= 0.005) & (greens >= 3)
            return i[ok], None
        if rule == "S3":
            ret60 = c[i] / c[i - 60] - 1.0
            pull = c[i - 2] / c[i - 12] - 1.0
            reb = c[i] / c[i - 2] - 1.0
            vol2 = (v[i - 1] + v[i]) / 2.0
            ok &= (ret60 >= 0.03) & (pull <= -0.005) & (reb >= 0.006) & (vol2 >= 2.5 * vol60)
            return i[ok], None
        if rule == "GEN2":
            ret60 = c[i] / c[i - 60] - 1.0
            pv_c = np.concatenate([[0.0], np.cumsum(c * v)])
            to60 = pv_c[i + 1] - pv_c[i + 1 - 60]
            ok &= (ret60 <= -0.02) & (to60 >= 1e7) & (to60 <= 1e8)
            return i[ok], None
        if rule == "GEN3":
            day0 = np.array([kst_midnight(int(t)) for t in ts[i]])
            col = (ts[i] - day0) // 60
            ok &= col >= 60
            # 당일 누적 고/저 (관측봉 기준, 자정 이후)
            hi = np.empty(len(i)); lo = np.empty(len(i))
            j = 0
            while j < len(i):
                k = j
                d0 = day0[j]
                while k + 1 < len(i) and day0[k + 1] == d0:
                    k += 1
                hh = np.maximum.accumulate(h[i[j:k + 1]])
                ll = np.minimum.accumulate(l[i[j:k + 1]])
                hi[j:k + 1] = hh; lo[j:k + 1] = ll
                j = k + 1
            rng = hi - lo
            pos = np.where(rng > 0, (c[i] - lo) / np.maximum(rng, 1e-9), 1.0)
            ok &= (pos <= 0.15)
            ret60 = c[i] / c[i - 60] - 1.0          # 같은 KST 일자(위 dense 조건이 60분 연속)
            ok &= (ret60 <= -0.015)
            pv_c = np.concatenate([[0.0], np.cumsum(c * v)])
            to60 = pv_c[i + 1] - pv_c[i + 1 - 60]
            ok &= (to60 >= 1e7)
            return i[ok], None
    if rule == "GEN16":
        if n < 121:
            return np.array([], dtype=np.int64), None
        i = np.arange(120, n)
        dense = (ts[i] - ts[i - 119]) == 7140
        ok = dense.copy()
        atr = np.empty(len(i))
        for k, ii in enumerate(i):
            w = slice(ii - 59, ii + 1)
            atr[k] = np.mean((h[w] - l[w]) / c[w]) * 100.0
        ok &= atr >= 0.60
        pv_c = np.concatenate([[0.0], np.cumsum(c * v)])
        to_now = pv_c[i + 1] - pv_c[i + 1 - 60]
        to_prev = pv_c[i + 1 - 60] - pv_c[i + 1 - 120]
        ok &= (to_now >= 1e6) & (to_prev > 0) & (to_now >= to_prev)
        return i[ok], None
    return np.array([], dtype=np.int64), None


def liq_of(rule, a, idx):
    c, v, tp = a["c"], a["v"], a["tp"]
    if rule in ("S1", "GEN2", "GEN3"):
        pv = np.concatenate([[0.0], np.cumsum(tp if np.any(tp) else c * v)])
        return pv[idx] - pv[idx - 60]
    pv = np.concatenate([[0.0], np.cumsum(c * v)])
    return pv[idx] - pv[idx - 60]


def signals_for(a, rule, liq_min, session, sym):
    """신호 목록: [{ts, actionable}] (30분 쿨다운 적용, 시간 오름차순)."""
    idx, _ = rule_mask(rule, a)
    if len(idx) == 0:
        return []
    liq = liq_of(rule, a, idx)
    out = []
    last = None
    ts = a["ts"]
    for k, i in enumerate(idx):
        t = int(ts[i])
        if last is not None and t - last < COOLDOWN:
            continue
        ok_sess, _ = session_state(t, session)
        out.append({"ts": t, "actionable": bool(ok_sess and liq[k] >= liq_min), "liq": float(liq[k])})
        last = t
    return out


# --------------------------------------------------------- US regime (med60)
def regime_map(arrs, minutes_needed, cfg_liq=1e6, frac=0.10, min_syms=20):
    """US_GEN16 시장 med60 — forward_tracker.market_regime60 과 같은 정의로 필요한 분만 계산."""
    thr = cfg_liq * frac
    prep = {}
    for sym, a in arrs.items():
        ts = a["ts"]; c = a["c"]; turn = a["c"] * a["v"]
        prep[sym] = (ts, c, np.concatenate([[0.0], np.cumsum(turn)]))
    out = {}
    for t in minutes_needed:
        back = t - 3600
        rets = 0
        vals = []
        for sym, (ts, c, pf) in prep.items():
            j = bisect.bisect_right(ts, t) - 1
            if j < 0 or t - ts[j] > 3600:
                continue
            k = bisect.bisect_right(ts, back) - 1
            if k < 0 or back - ts[k] > 3600:
                continue
            a0 = bisect.bisect_right(ts, back)
            if pf[j + 1] - pf[a0] < thr:
                continue
            if c[k] <= 0 or c[j] <= 0:
                continue
            vals.append((c[j] / c[k] - 1.0) * 100.0)
        if len(vals) >= min_syms:
            out[t] = round(statistics.median(vals), 4)
            rets = len(vals)
    return out


# --------------------------------------------------------------- delay pool
def lag_pool(mkt, ref_epoch=None, limit_min=240.0):
    """fetch_log.last_fetched_at 기준 시장별 '마지막 수집 이후 경과(분)' 분포.

    limit_min 을 넘는 값(수집 대상에서 빠졌거나 오래된 종목)은 '활성 수집 주기'의 표본이
    아니므로 제외하고 그 수를 함께 돌려준다."""
    return _lag_pool(mkt, ref_epoch, limit_min)


def _lag_pool(mkt, ref_epoch=None, limit_min=240.0):
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    try:
        rows = [r[0] for r in con.execute("SELECT last_fetched_at FROM fetch_log")]
    except sqlite3.Error:
        rows = []
    con.close()
    if ref_epoch is None:
        ref_epoch = time.time()
    lags, all_lags = [], []
    for s in rows:
        if not s:
            continue
        try:
            d = datetime.fromisoformat(str(s))
        except ValueError:
            continue
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        lag = (datetime.fromtimestamp(ref_epoch, KST) - d).total_seconds() / 60.0
        if lag >= 0:
            all_lags.append(lag)
            if lag <= limit_min:
                lags.append(round(lag, 1))
    excluded = sum(1 for l in all_lags if l > limit_min)
    return lags, excluded


def lag_map(mkt, ref_epoch=None):
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    col = cfg["col"]
    try:
        rows = list(con.execute("SELECT %s, last_fetched_at FROM fetch_log" % col))
    except sqlite3.Error:
        rows = []
    con.close()
    ref = ref_epoch or time.time()
    out = {}
    for sym, s in rows:
        if not s:
            continue
        try:
            d = datetime.fromisoformat(str(s))
        except ValueError:
            continue
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        out[sym] = max(0.0, (datetime.fromtimestamp(ref, KST) - d).total_seconds() / 60.0)
    return out


def delay_of(sym, ts, pool):
    h = int(hashlib.md5(("%s|%d" % (sym, ts)).encode()).hexdigest()[:8], 16)
    return pool[h % len(pool)] * 60.0        # 초


# --------------------------------------------------------------------- main
def main():
    t_all = time.time()
    events = {m: json.loads((HERE / ("events_%s.json" % m)).read_text(encoding="utf-8"))
              for m in ("upbit", "kr", "us")}
    res = {"started_kst": datetime.now(KST).isoformat(), "markets": {}, "tracks": {},
           "selfcheck": {}, "generated_events": {}}

    # 시장별 처리
    for mkt in ("upbit", "kr", "us"):
        t0 = time.time()
        lag_ref = None
        if mkt == "kr":
            # 한국장 마지막 봉 시각(15:44)을 기준으로 fetch_log 경과를 잰다
            lag_ref = datetime(2026, 11, 18, 15, 44, tzinfo=KST).timestamp()
        pool, pool_excluded = lag_pool(mkt, lag_ref)
        lmap = lag_map(mkt, lag_ref)
        res["markets"][mkt] = {
            "lag_pool_n": len(pool),
            "lag_pool_excluded_over_240min": pool_excluded,
            "lag_median_min": round(statistics.median(pool), 1) if pool else None,
            "lag_p90_min": round(sorted(pool)[int(len(pool) * 0.9)], 1) if pool else None,
            "lag_max_min": round(max(pool), 1) if pool else None,
        }
        print("== %s lag pool n=%d med=%s p90=%s" % (mkt, len(pool),
              res["markets"][mkt]["lag_median_min"], res["markets"][mkt]["lag_p90_min"]), flush=True)

        arrs = None
        gen = None
        if mkt == "us":
            arrs = load_market_all("us")
        else:
            gen = load_market(mkt)

        sig = {tr: {} for tr, c in TRACKS.items() if c["mkt"] == mkt}
        cov = {"symbols": 0, "bars": 0, "bars_dense60": 0, "symbols_dense": 0}

        def consume(sym, a):
            cov["symbols"] += 1
            cov["bars"] += len(a["ts"])
            if len(a["ts"]) >= 61:
                dense_bars = int(np.count_nonzero((a["ts"][60:] - a["ts"][:-60]) == 3600))
            else:
                dense_bars = 0
            cov["bars_dense60"] += dense_bars
            if dense_bars:
                cov["symbols_dense"] += 1
            for rule in RULES_OF_MARKET[mkt]:
                tr = [t for t, c in TRACKS.items() if c["mkt"] == mkt and c["rule"] == rule][0]
                s = signals_for(a, rule, TRACKS[tr]["liq_min"], TRACKS[tr]["session"], sym)
                if s:
                    sig[tr][sym] = s

        if arrs is not None:
            for sym, a in arrs.items():
                consume(sym, a)
            # GEN16 은 시장 방향(med60)이 필요하다: 1차 후보의 분만 계산
            cand_minutes = set()
            for sym, a in arrs.items():
                idx, _ = rule_mask("GEN16", a)
                if len(idx):
                    for i in idx:
                        cand_minutes.add(int(a["ts"][i]) - int(a["ts"][i]) % 60)
            print("  GEN16 후보 분 %d → med60 계산" % len(cand_minutes), flush=True)
            reg = regime_map(arrs, sorted(cand_minutes))
            res["markets"]["us"]["gen16_candidate_minutes"] = len(cand_minutes)
            res["markets"]["us"]["gen16_regime_minutes"] = len(reg)
            sig["US_GEN16"] = {}
            for sym, a in arrs.items():
                idx, _ = rule_mask("GEN16", a)
                if not len(idx):
                    continue
                liq = liq_of("GEN16", a, idx)
                out = []
                last = None
                for k, i in enumerate(idx):
                    t = int(a["ts"][i])
                    med = reg.get(t - t % 60)
                    if med is None or med > -0.38:
                        continue
                    if last is not None and t - last < COOLDOWN:
                        continue
                    ok_sess, _ = session_state(t, "us")
                    out.append({"ts": t, "actionable": bool(ok_sess and liq[k] >= 1e6),
                                "liq": float(liq[k])})
                    last = t
                if out:
                    sig["US_GEN16"][sym] = out
        else:
            for sym, a in gen:
                consume(sym, a)

        # 커버리지/트랙 통계
        res["markets"][mkt].update({
            "coverage": cov,
            "bars_dense60_pct": round(100.0 * cov["bars_dense60"] / max(1, cov["bars"]), 1),
            "symbols": cov["symbols"],
            "symbols_dense": cov["symbols_dense"],
            "symbols_dense_pct": round(100.0 * cov["symbols_dense"] / max(1, cov["symbols"]), 1),
        })
        days = {"upbit": 3.75, "kr": 7.0, "us": 8.0}[mkt]
        for tr, bymb in sig.items():
            n = sum(len(v) for v in bymb.values())
            na = sum(1 for v in bymb.values() for x in v if x["actionable"])
            res["tracks"][tr] = {
                "market": mkt, "signals": n, "signals_actionable": na,
                "signals_per_day": round(n / days, 1),
                "signals_actionable_per_day": round(na / days, 1),
                "symbols_with_signals": len(bymb),
            }
        print("  signals:", {tr: res["tracks"][tr]["signals"] for tr in sig}, flush=True)

        # ---- 사건 매칭 -----------------------------------------------------
        ev = [e for e in events[mkt] if not e["noise"] and e["kind"] == "intraday"]
        # 사건 직전 15분이 결측 없이 존재하는가(=완전 데이터 구간에서 평가 가능한가)
        near = {}
        for sym in {e["symbol"] for e in ev}:
            a = None
            if arrs is not None:
                a = arrs.get(sym)
            if a is None and mkt != "us":
                a = _load_one(mkt, sym)
            near[sym] = a
        match = {}
        for tr, bymb in sig.items():
            idx = {}
            for sym, lst in bymb.items():
                for x in lst:
                    idx.setdefault(sym, []).append((x["ts"], x["actionable"]))
            judged = 0
            bar_any = {L: 0 for L in LEADS}
            bar_win = {L: 0 for L in LEADS}
            avail_any = {L: 0 for L in LEADS}
            avail_own = {L: 0 for L in LEADS}
            best5 = 0
            details_miss = []
            for e in ev:
                a = near.get(e["symbol"])
                if a is None:
                    continue
                ts = a["ts"]; look = int(e["ts_epoch"])
                if len(ts) == 0 or look < ts[0] or look > ts[-1] + 60:
                    continue
                j = int(np.searchsorted(ts, look - 60, side="right")) - 1
                if j < 15:
                    continue
                pre = [int(x) for x in ts[j - 14:j + 1]]
                if len(pre) < 15 or max(pre) != look - 60 or max(pre) - min(pre) != 840:
                    continue                      # 직전 15분이 결측 → 판정 불가
                judged += 1
                sigts = sorted(t for t, act in idx.get(e["symbol"], []) if act)
                leads = [(look - t) / 60.0 for t in sigts if look - HOLD_WINDOW <= t < look]
                for L in LEADS:
                    if any(l >= L for l in leads):
                        bar_any[L] += 1
                    if any(L >= l >= 0 for l in leads):
                        bar_win[L] += 1
                av, av_own = [], []
                own = lmap.get(e["symbol"])
                for t in sigts:
                    if look - HOLD_WINDOW <= t < look:
                        d = delay_of(e["symbol"], t, pool)
                        av.append((look - (t + d)) / 60.0)
                        if own is not None:
                            av_own.append((look - (t + own * 60.0)) / 60.0)
                for L in LEADS:
                    if any(l >= L for l in av):
                        avail_any[L] += 1
                    if any(l >= L for l in av_own):
                        avail_own[L] += 1
                if leads and max(leads) >= 5 and not any(l >= 5 for l in av):
                    if len(details_miss) < 5:
                        details_miss.append({"symbol": e["symbol"], "event_kst": e["ts_kst"],
                                             "max_lead_bar_min": round(max(leads), 1),
                                             "best_lead_avail_min": round(max(av), 1) if av else None})
            for L in LEADS:
                avail_own[L] += 0
            match[tr] = {"events_judgeable": judged,
                         "bar_lead_ge": bar_any, "bar_window": bar_win,
                         "avail_lead_ge": avail_any,
                         "avail_own_lag_lead_ge": avail_own,
                         "bar_hit_but_avail_miss": details_miss}
            print("  %s: judgeable %d bar>=5 %d avail>=5 %d" % (
                tr, judged, bar_any[5], avail_any[5]), flush=True)
        res["tracks_by_event"] = res.get("tracks_by_event", {})
        res["tracks_by_event"].update(match)

        # ---- 선택 편향: 판정 가능 vs 불가 사건 비교 -------------------------
        jud_events, unj_events = [], []
        for e in ev:
            a = near.get(e["symbol"])
            ok = False
            if a is not None and len(a["ts"]):
                ts = a["ts"]; look = int(e["ts_epoch"])
                if ts[0] <= look <= ts[-1] + 60:
                    j = int(np.searchsorted(ts, look - 60, side="right")) - 1
                    if j >= 15:
                        pre = [int(x) for x in ts[j - 14:j + 1]]
                        ok = (len(pre) == 15 and max(pre) == look - 60
                              and max(pre) - min(pre) == 840)
            (jud_events if ok else unj_events).append(e)
        def stat(lst):
            if not lst:
                return {"n": 0}
            r5 = sorted(x["r5_pct"] for x in lst)
            ret60 = [x["ret60_pct"] for x in lst if x.get("ret60_pct") is not None]
            pos = [x["sess_pos"] for x in lst if x.get("sess_pos") is not None]
            return {"n": len(lst),
                    "r5_median_pct": round(statistics.median(r5), 2),
                    "r5_p90_pct": round(r5[int(len(r5) * 0.9)], 2),
                    "ret60_ge2_share": round(100.0 * sum(1 for x in ret60 if x >= 2) / len(ret60), 1) if ret60 else None,
                    "sess_pos_ge07_share": round(100.0 * sum(1 for x in pos if x >= 0.7) / len(pos), 1) if pos else None,
                    "session_start10m_share": round(100.0 * sum(1 for x in lst if int(x["ts_kst"][11:13]) * 60 + int(x["ts_kst"][14:16]) - (0 if mkt == "upbit" else (540 if mkt == "kr" else 0)) < 10) / len(lst), 1)}
        res["selection_bias"] = res.get("selection_bias", {})
        res["selection_bias"][mkt] = {"judgeable": stat(jud_events), "not_judgeable": stat(unj_events),
                                      "events_total": len(ev)}
        print("  bias: judgeable %d / total %d" % (len(jud_events), len(ev)), flush=True)
        res["elapsed_%s_s" % mkt] = round(time.time() - t0, 1)
        del arrs

    # ---- 개장 갭 vs 거래소 세션 일치 점검 -----------------------------------
    gaps = {}
    for mkt in ("kr", "us"):
        ev = [e for e in events[mkt] if not e["noise"] and e["kind"] == "gap"]
        same_day = 0
        samples = []
        same_day_lag = []
        for e in ev:
            prev = e.get("prev_session_last_kst")
            if not prev:
                continue
            d1 = e["ts_kst"][:10]
            d2 = prev[:10]
            if d1 == d2:
                same_day += 1
                lap = (int(e["ts_kst"][11:13]) * 60 + int(e["ts_kst"][14:16])) - \
                      (int(prev[11:13]) * 60 + int(prev[14:16]))
                same_day_lag.append(lap)
                if len(samples) < 8:
                    samples.append({"symbol": e["symbol"], "ts": e["ts_kst"], "prev": prev,
                                    "minutes_since_prev": lap, "r5_pct": e["r5_pct"]})
        gaps[mkt] = {"gap_events": len(ev), "same_kst_day": same_day,
                     "same_day_pct": round(100.0 * same_day / max(1, len(ev)), 1),
                     "same_day_minutes_median": round(statistics.median(same_day_lag), 1) if same_day_lag else None,
                     "same_day_under_60min": sum(1 for x in same_day_lag if x <= 60),
                     "samples": samples}
        print("  gap %s: %s" % (mkt, gaps[mkt]["gap_events"]), flush=True)
    res["gap_vs_session"] = gaps

    res["finished_kst"] = datetime.now(KST).isoformat()
    res["elapsed_total_s"] = round(time.time() - t_all, 1)
    (HERE / "replay_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1),
                                              encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items() if k not in ("selection_bias",)}, ensure_ascii=False)[:4000])


def _load_one(mkt, sym):
    cfg = DBS[mkt]
    con = sqlite3.connect("file:%s?mode=ro" % cfg["path"], uri=True)
    cols = "ts_utc, open, high, low, close, volume" + (", trade_price" if cfg["tp"] else "")
    rows = list(con.execute("SELECT %s FROM candles_1m WHERE %s = ? ORDER BY ts_utc"
                            % (cols, cfg["col"]), (sym,)))
    con.close()
    if not rows:
        return None
    n = len(rows)
    ts = np.empty(n, dtype=np.int64)
    o = np.empty(n, dtype=np.float32); h = np.empty(n, dtype=np.float32)
    l = np.empty(n, dtype=np.float32); c = np.empty(n, dtype=np.float32)
    v = np.empty(n, dtype=np.float32)
    tp = np.empty(n, dtype=np.float32)
    for i, r in enumerate(rows):
        if cfg["text"]:
            ts[i] = int(datetime.strptime(str(r[0])[:19], "%Y-%m-%dT%H:%M:%S")
                        .replace(tzinfo=timezone.utc).timestamp())
        else:
            ts[i] = int(float(r[0]))
        o[i], h[i], l[i], c[i], v[i] = (float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]))
        tp[i] = float(r[6]) if cfg["tp"] and len(r) > 6 else 0.0
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tp=tp)


if __name__ == "__main__":
    main()
