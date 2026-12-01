#!/usr/bin/env python3
"""제83차 트랙A 1④ — KR 개장 5·15·30·60분 표(제때 수신 기준) + 15:20~15:30 동시호가/종가 확보 구분
+ 14:30 이후 관측 공백 측정과 비거래 A/B.
"""
import sqlite3, json, sys
from datetime import datetime, timezone, timedelta
from collections import defaultdict

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
DB = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
STATE = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
OUT = f"{ROOT}/research/.p83_track_a"
D = "2026-11-24"
OPEN = int(datetime(2026, 11, 24, 9, 0, tzinfo=KST).timestamp())
CLOSE = int(datetime(2026, 11, 24, 15, 30, tzinfo=KST).timestamp())

sys.path.insert(0, f"{ROOT}/research")
import kr_history  # noqa


def hm(ts):
    return datetime.fromtimestamp(ts, KST).strftime("%H:%M:%S")


def main():
    res = {"kind": "p83_kr_open_close", "generated_at": datetime.now(KST).isoformat(), "date": D}
    con = kr_history.connect_kr()     # 라이브+백업 통합(mode=ro, query_only)
    q = lambda s, p=(): con.execute(s, p).fetchall()
    one = lambda s, p=(): con.execute(s, p).fetchone()

    universe = [r[0] for r in q("select symbol from fetch_log where status='ok'")] if one(
        "select count(*) from sqlite_master where name='fetch_log' and type='table'") else []
    # fetch_log 는 라이브에만 있다(view 는 candles 만). 라이브 직접 확인
    lc = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    lc.execute("pragma query_only=ON")
    lc.execute("pragma temp_store=MEMORY")
    universe = [r[0] for r in lc.execute("select symbol from fetch_log where status='ok'")]
    res["universe"] = {"fetch_log_ok_symbols": len(universe)}

    # 1) 5·15·30·60분 표 — 제때 수신(received_at ≤ T) 기준
    rows = []
    for T in (5, 15, 30, 60):
        tend = OPEN + T * 60
        bars = lc.execute("""select c.symbol, c.ts_utc, r.received_at from candles_1m c
                             left join bar_receipts r on r.symbol=c.symbol and r.bar_ts=c.ts_utc
                             where c.ts_utc >= ? and c.ts_utc < ?""", (OPEN, tend)).fetchall()
        syms_any = {s for s, t, r in bars}
        syms_ontime = {s for s, t, r in bars if r is not None and r <= tend + 60}
        # 그 구간 전량 제때(받은 봉이 모두 T+60 이내)
        per = defaultdict(lambda: [0, 0])
        for s, t, r in bars:
            per[s][0] += 1
            if r is not None and r <= tend + 60:
                per[s][1] += 1
        all_ontime = {s for s, (n, ok) in per.items() if n > 0 and n == ok}
        hist = dict(lc.execute("""select symbol, count(*) from candles_1m where ts_utc < ?
                                  and ts_utc >= ? group by symbol""", (OPEN, OPEN - 5 * 86400)))
        got_hist60 = {s for s in syms_any if hist.get(s, 0) >= 60}
        got_hist240 = {s for s in syms_any if hist.get(s, 0) >= 240}
        delays = [r - t for s, t, r in bars if r is not None]
        delays.sort()
        bars_total = lc.execute("select count(*) from candles_1m where ts_utc >= ? and ts_utc < ?", (OPEN, tend)).fetchone()[0]
        rows.append({
            "minutes_after_open": T, "window_kst": f"09:00~{hm(tend)}",
            "bars_total": bars_total, "symbols_with_bar": len(syms_any),
            "symbols_ontime_at_least_one": len(syms_ontime),
            "symbols_all_bars_ontime": len(all_ontime),
            "ontime_bar_ratio": round(sum(1 for s, t, r in bars if r is not None and r <= tend + 60) / bars_total, 4) if bars_total else None,
            "symbols_with_hist_ge_60": len(got_hist60),
            "symbols_with_hist_ge_240": len(got_hist240),
            "delay_p50_s": delays[len(delays) // 2] if delays else None,
            "delay_p90_s": delays[int(len(delays) * 0.9)] if delays else None,
            "signal_symbols_so_far": None,
        })
    # 실제 평가 종목: 종목별 평가 로그가 없다 → 미측정으로 남기고, 대신 감지 신호를 센다
    pats = json.load(open(f"{STATE}/surge_patterns.json", encoding="utf-8"))
    surges = pats.get("surges") or []
    today = [s for s in surges if str(s.get("at", "")).startswith(D)]
    for r in rows:
        tend = OPEN + r["minutes_after_open"] * 60
        lim = datetime.fromtimestamp(tend, KST).isoformat()
        retained_from = min((str(s.get("detected_at", "")) for s in today), default="9999")
        if lim < retained_from:
            r["signal_symbols_so_far"] = None
            r["signals_so_far"] = None
            r["signals_note"] = "미측정 — surge_patterns.json 은 최근 300건만 보존(가장 이른 보존 %s)" % retained_from
        else:
            r["signal_symbols_so_far"] = len({s.get("code") for s in today if str(s.get("detected_at", "")) < lim})
            r["signals_so_far"] = sum(1 for s in today if str(s.get("detected_at", "")) < lim)
    res["open_table"] = rows
    res["open_table_definition"] = {
        "제때 수신": "bar_receipts.received_at ≤ 시점+60초 (그 봉이 그 시점에 이미 도착)",
        "실제 평가 종목": "미측정 — 종목별 평가 로그를 남기지 않는다(Python 파이프라인에서 기록 필요). 대신 감지 신호 수를 별도 표기",
        "이력 요건": "개장 전 5일 내 봉 수 ≥60 / ≥240",
    }

    # 2) 15:20~15:30 동시호가·종가 확보 (지난 세션 실측)
    close_rows = []
    for d in ("2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23"):
        def cnt(a, b):
            return con.execute("select count(*), count(distinct symbol) from candles_1m where ts_kst>=? and ts_kst<?",
                               (f"{d}T{a}:00", f"{d}T{b}:00")).fetchone()
        last = con.execute("select max(ts_kst) from candles_1m where ts_kst like ?", (d + "%",)).fetchone()[0]
        c1530 = con.execute("select count(*), count(distinct symbol) from candles_1m where ts_kst=?", (d + "T15:30:00",)).fetchone()
        # 15:30 종가봉이 있는 종목은 몇 % 인가 (그날 봉이 있는 종목 대비)
        tot_sym = con.execute("select count(distinct symbol) from candles_1m where ts_kst like ?", (d + "%",)).fetchone()[0]
        close_rows.append({
            "date": d, "bars_14_30_15_20": cnt("14:30", "15:20"),
            "bars_15_20_15_30_auction_window": cnt("15:20", "15:30"),
            "bars_at_15_30": {"rows": c1530[0], "symbols": c1530[1]},
            "bars_15_31_16_00": cnt("15:31", "16:00")[0],
            "last_ts_kst": last, "symbols_that_day": tot_sym,
            "close_bar_coverage_pct": round(c1530[1] / tot_sym * 100, 1) if tot_sym else None,
        })
    res["closing_auction"] = {
        "rows": close_rows,
        "verdict": ("동시호가 구간(15:20~15:29)에는 분봉이 **한 개도 없다**(전 세션 0). 15:30 종가봉은 "
                    "**일부 종목만** 있다(11-20 146종목 / 11-23 142종목 = 그날 종목의 약 5%). "
                    "따라서 15:20 이후 '마지막 관측가'를 공식 종가로 쓰면 안 되고, 15:30 봉이 있는 종목만 종가로 인정해야 한다."),
        "today_1530_yet": "오늘(11-24)은 15:30 이전이므로 미확인 — 장 마감 후 재측정 필요",
    }

    # 3) 14:30 이후 관측 공백 — 10분 버킷 커버리지
    cover = []
    for d in ("2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23"):
        b = []
        for h in range(14, 16):
            for m in (0, 10, 20, 30, 40, 50):
                lo = f"{d}T{h:02d}:{m:02d}:00"
                hi_ts = int(datetime.strptime(lo, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()) + 600
                n = con.execute("select count(*) from candles_1m where ts_utc >= ? and ts_utc < ?",
                                (int(datetime.strptime(lo, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()), hi_ts)).fetchone()[0]
                b.append({"bucket": f"{h:02d}:{m:02d}", "bars": n})
        cover.append({"date": d, "buckets": b})
    res["coverage_after_1430"] = cover

    # 4) 비거래 A/B — 14:30 이후 진입 금지 vs 허용 (후향, 표본내)
    def ab(day_list):
        A = {"n": 0, "sum": 0.0, "win": 0, "no_exit": 0}
        B = {"n": 0, "sum": 0.0, "win": 0, "no_exit": 0}
        for d in day_list:
            d0 = int(datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=KST).timestamp()) + 9 * 3600
            d1 = d0 + 6 * 3600 + 600
            rows = con.execute("""select symbol, ts_utc, close from candles_1m
                                  where ts_utc >= ? and ts_utc <= ? and close > 0
                                  order by symbol, ts_utc""", (d0, d1)).fetchall()
            series = {}
            for sym, t, c in rows:
                series.setdefault(sym, []).append((t, c))
            for sym, buf in series.items():
                for i in range(5, len(buf) - 6):
                    t, c = buf[i]
                    t5, c5 = buf[i - 5]
                    if not c5 or c5 < 1000 or t - t5 > 900:
                        continue
                    if c / c5 - 1 < 0.01:
                        continue
                    hh = datetime.fromtimestamp(t, KST).hour * 60 + datetime.fromtimestamp(t, KST).minute
                    tgt = A if hh >= 14 * 60 + 30 else B
                    tgt["n"] += 1
                    entry = buf[i + 1]
                    exit_ = buf[i + 6]
                    if exit_[0] - entry[0] > 600:
                        tgt["no_exit"] += 1
                        continue
                    r = exit_[1] / entry[1] - 1
                    tgt["sum"] += r
                    tgt["win"] += 1 if r > 0 else 0
        out = {}
        for k, v in (("after_1430", A), ("before_1430", B)):
            n_ex = v["n"] - v["no_exit"]
            out[k] = {"signals": v["n"], "exited": n_ex, "no_clean_exit": v["no_exit"],
                      "mean_pct": round(v["sum"] / n_ex * 100, 3) if n_ex else None,
                      "win_rate_pct": round(v["win"] / n_ex * 100, 1) if n_ex else None}
        if out["after_1430"]["mean_pct"] is not None and out["before_1430"]["mean_pct"] is not None:
            out["diff_pct_points"] = round(out["after_1430"]["mean_pct"] - out["before_1430"]["mean_pct"], 3)
        return out
    res["ab_after_1430"] = {
        "definition": "1분봉 5분 +1.0% 점프 신호, 다음 봉 종가 진입, +5봉 종가 청산(없으면 '청산 불가'로 분리), 비용 미반영, 후향·표본내",
        "days": ["2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24"],
        "result": ab(["2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24"]),
        "caveat": "거래비용·슬리피지 미반영. 14:30 이후는 청산할 봉이 모자라 '청산 불가' 비중이 크다 — 그 자체가 14:30 이후 진입을 피하는 근거다.",
    }

    # 5) US 달력·서머타임·조기폐장
    res["us_calendar"] = {
        "now_kst": datetime.now(KST).isoformat(),
        "us_clock": {
            "regular_session_kst": "23:30~06:00 (EST, 11-01 이후). 서머타임(EDT) 기간에는 22:30~05:00",
            "dst_transition_2026": ["2026-03-08 02:00 EST→EDT", "2026-11-01 02:00 EDT→EST"],
            "current_offset": "UTC-5 (EST) — 11-01 전환 이후",
        },
        "early_close_2026": [
            {"date": "2026-11-27", "reason": "추수감사절 다음날", "close_et": "13:00", "close_kst": "03:00(+1)"},
            {"date": "2026-12-24", "reason": "크리스마스 이브", "close_et": "13:00", "close_kst": "03:00(+1)"},
        ],
        "holidays_2026_remaining": ["2026-11-26 추수감사절", "2026-12-25 크리스마스"],
        "calendar_module": "research/krx_calendar.py 는 KR 전용. US 달력 모듈은 없음(수집기는 weekday 로만 판단)",
        "gap": "US 수집기는 요일(weekday<5)만 보고 공휴일·조기폐장을 모른다 → 휴장일에도 요청을 보내고 실패가 장애처럼 남는다. 11-26(목) 추수감사절과 11-27 조기폐장이 다음 위험.",
    }
    # 프리마켓 연구 상태
    usc = sqlite3.connect(f"file:{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db?mode=ro", uri=True)
    usc.execute("pragma temp_store=MEMORY")
    rows_us = usc.execute("select ts_utc, volume from candles_1m").fetchall()
    usc.close()
    from collections import Counter
    cpre, cpost, cvol0 = Counter(), Counter(), Counter()
    for t, v in rows_us:
        dt = datetime.fromtimestamp(t, timezone.utc) - timedelta(hours=5)
        m = dt.hour * 60 + dt.minute
        if 240 <= m < 570:
            cpre[dt.strftime("%Y-%m-%d")] += 1
            if not v:
                cvol0[dt.strftime("%Y-%m-%d")] += 1
        elif 960 <= m < 1200:
            cpost[dt.strftime("%Y-%m-%d")] += 1
    pre = [(d, cpre[d], cpost[d], cvol0[d]) for d in sorted(cpre)]
    res["us_premarket_status"] = {
        "note": "US 는 KST 00:00~09:00 이 프리마켓(04:00~09:30 ET). 거래량 0 봉 비중을 확인해 '체결 근거' 유무를 판정.",
        "premarket_by_et_date": [{"et_date": d, "pre_bars": n, "post_bars": po,
                                  "zero_volume_pre_bars": z,
                                  "zero_volume_pct": round(z / n * 100, 1) if n else None} for d, n, po, z in pre],
        "status": "연구 상태 유지 — 프리마켓 봉은 존재하지만 커버리지가 세션마다 크게 다르고(3천~5만봉) 체결 근거가 고르지 않다.",
    }
    con.close(); lc.close()
    p = f"{OUT}/kr_open_close_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:6000])
    print("WROTE", p)


if __name__ == "__main__":
    main()
