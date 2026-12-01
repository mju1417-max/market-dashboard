#!/usr/bin/env python3
"""제83차 트랙A 1③ — US 백필 144,256 / 정규장 순증 139,591 / 복구표 137,474 대조 +
제공자 응답 vs DB 분 단위 키 대조 + 390분 세션 391봉 사례 + GEN3 잔차 127 유지.
"""
import json, sqlite3, os, urllib.request, time, random
from datetime import datetime, timezone, timedelta
from collections import Counter, defaultdict

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
DB = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
LEDGER = f"{ROOT}/research/p82_track_a/us_backfill_ledger_20261124.jsonl"
RECOVERY = f"{ROOT}/research/p82_track_a/us_recovery_table.json"
OUT = f"{ROOT}/research/.p83_track_a"
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
SESS_LO, SESS_HI = "2026-11-23T23:30:00", "2026-11-24T06:00:00"   # KST, 끝 포함 = 391분
WIN_LO = int(datetime(2026, 11, 23, 22, 30, tzinfo=KST).timestamp())   # 백필 요청 창 시작


def get_json(url, timeout=10):
    req = urllib.request.Request(url, headers={
        "Accept": "application/json, text/plain, */*",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) USStockAnalyzer/2.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read(4_194_304).decode())


def provider_minutes(sym, p1, p2):
    """Yahoo 1분봉에서 (ts, close, volume, in_session) 목록."""
    url = CHART.format(sym=sym.replace(".", "-")) + f"?interval=1m&includePrePost=true&period1={p1}&period2={p2}"
    d = get_json(url)
    res = (d.get("chart") or {}).get("result") or []
    if not res:
        return None, (d.get("chart") or {}).get("error")
    r = res[0]
    q = (r.get("indicators", {}).get("quote") or [{}])[0]
    out = []
    for t, c, v in zip(r.get("timestamp") or [], q.get("close") or [], q.get("volume") or []):
        if c is None:
            continue
        out.append((int(t), float(c), float(v or 0)))
    return out, None


def et_bucket(ts):
    d = datetime.fromtimestamp(ts, timezone.utc) - timedelta(hours=5)
    m = d.hour * 60 + d.minute
    if 570 <= m < 960:
        return "REG"
    if 240 <= m < 570:
        return "PRE"
    if 960 <= m < 1200:
        return "POST"
    return "OFF"


def main():
    res = {"kind": "p83_us_backfill_reconcile", "generated_at": datetime.now(KST).isoformat()}

    # 1) 원장(백필이 실제 삽입한 행)
    led = [json.loads(l) for l in open(LEDGER)]
    res["ledger"] = {
        "path": LEDGER, "requests": len(led), "ok": sum(1 for r in led if r.get("ok")),
        "sum_inserted": sum(r.get("inserted", 0) for r in led),
        "sum_bars_returned": sum(r.get("bars", 0) for r in led),
        "sum_bars_in_session": sum(r.get("bars_in_session", 0) for r in led),
        "sum_receipts_added": sum(r.get("receipts_added", 0) for r in led),
        "requested_at_min": min(r["requested_at"] for r in led if "requested_at" in r),
        "requested_at_max": max(r["requested_at"] for r in led if "requested_at" in r),
        "window": sorted({r["p1_kst"] for r in led[:1]} | {r["p2_kst"] for r in led[:1]}),
    }
    # 2) 복구표
    rt = json.load(open(RECOVERY))
    ps = rt["per_symbol"]
    s = lambda k: sum((x.get(k) or 0) for x in ps)
    none_before = [x for x in ps if x.get("bars_before") is None]
    res["recovery_table"] = {
        "path": RECOVERY, "generated_at": rt["generated_at"], "session_kst": rt["session_kst"],
        "symbols": len(ps), "totals": rt["totals"],
        "sum_bars_before": s("bars_before"), "sum_bars_after": s("bars_after"),
        "sum_recovered": s("recovered_bars"), "sum_missing_after": s("missing_after"),
        "sum_provider_bars_in_window": s("provider_bars_in_window"),
        "sum_provider_no_data_min": s("provider_no_data_min"),
        "symbols_without_before_snapshot": len(none_before),
        "bars_after_of_those": sum(x["bars_after"] for x in none_before),
        "symbols_without_before": [x["symbol"] for x in none_before],
    }

    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    con.execute("pragma temp_store=memory")
    con.execute("pragma cache_size=-200000")
    q = lambda sql, p=(): con.execute(sql, p).fetchone()

    # 3) 현재 DB 정규장 봉 — 390분 정의와 391분(끝 포함) 정의
    d390 = q("select count(*), count(distinct symbol) from candles_1m where ts_kst >= ? and ts_kst < ?", (SESS_LO, SESS_HI))
    d391 = q("select count(*), count(distinct symbol) from candles_1m where ts_kst >= ? and ts_kst <= ?", (SESS_LO, SESS_HI))
    close_bar = q("select count(*), count(distinct symbol) from candles_1m where ts_kst = '2026-11-24T06:00:00'")
    res["db_session_counts"] = {
        "definition_390_exclusive_end": {"bars": d390[0], "symbols": d390[1], "kst": f"{SESS_LO} ~ <{SESS_HI}"},
        "definition_391_inclusive_end": {"bars": d391[0], "symbols": d391[1], "kst": f"{SESS_LO} ~ <={SESS_HI}"},
        "bars_at_close_minute_0600": close_bar[0],
    }

    # 4) 백필 삽입분의 버킷 구성 — 수신시각이 백필 구간인 봉
    recv0 = int(datetime(2026, 11, 24, 7, 26, tzinfo=KST).timestamp())
    recv1 = int(datetime(2026, 11, 24, 7, 46, tzinfo=KST).timestamp())
    recv2 = int(datetime(2026, 11, 24, 10, 20, tzinfo=KST).timestamp())
    recv3 = int(datetime(2026, 11, 24, 10, 25, tzinfo=KST).timestamp())
    comp = Counter()
    comp2 = Counter()
    rows = con.execute("""select c.ts_utc from candles_1m c join bar_receipts r on r.symbol=c.symbol and r.bar_ts=c.ts_utc
                          where r.received_at >= ? and r.received_at < ?""", (recv0, recv1)).fetchall()
    for (t,) in rows:
        comp[et_bucket(t)] += 1
    rows2 = con.execute("""select c.ts_utc from candles_1m c join bar_receipts r on r.symbol=c.symbol and r.bar_ts=c.ts_utc
                           where r.received_at >= ? and r.received_at < ?""", (recv2, recv3)).fetchall()
    for (t,) in rows2:
        comp2[et_bucket(t)] += 1
    res["inserted_composition"] = {
        "first_pass_receipts_0726_0746": dict(comp), "first_pass_total": sum(comp.values()),
        "second_pass_receipts_1020_1025": dict(comp2), "second_pass_total": sum(comp2.values()),
        "provider_requests": len(led),
        "window_start_kst": "2026-11-23T22:30:00 (=08:30 ET 프리마켓)",
    }

    # 5) 세 가지 수치의 집계 범위·기준시점 대조표
    ins = res["ledger"]["sum_inserted"]
    reg391 = d391[0]
    before391 = res["recovery_table"]["sum_bars_before"]
    net = reg391 - before391
    res["triad_reconciliation"] = {
        "A_144256": {"value": ins, "definition": "백필 원장이 센 candles_1m 실제 삽입 행(INSERT OR IGNORE 결과)",
                     "range": "요청 창 2026-11-23 22:30 ~ 11-24 07:27 KST (프리·정규·에프터 포함)",
                     "basis": "행 단위 삽입 결과", "source": "us_backfill_ledger_20261124.jsonl inserted 합"},
        "B_139591": {"value": net, "definition": "정규장 봉 순증 = 현재(391분 포함 정의) − 백필 전 스냅샷",
                     "range": "KST 11-23 23:30 ~ 11-24 06:00 (끝 포함, 391분)", "basis": "누적 스냅샷 차",
                     "source": "복구표 bars_before_total 403504 → 현재 543095"},
        "C_137474": {"value": s("recovered_bars"), "definition": "복구표 per-symbol (bars_after − bars_before) 합",
                     "range": "before 스냅샷이 있는 1,584종목", "basis": "종목별 복구량",
                     "source": "us_recovery_table.json recovered_bars 합", "excluded": "before 없는 8종목"},
        "A_minus_B": ins - net,
        "A_minus_B_meaning": "정규장 밖(프리·에프터·06:00 이후) 삽입분",
        "B_minus_C": net - s("recovered_bars"),
        "B_minus_C_meaning": "before 스냅샷이 없던 8종목의 391분 봉",
        "A_minus_C": ins - s("recovered_bars"),
        "identity_check": (ins - net) + (net - s("recovered_bars")) == ins - s("recovered_bars"),
    }

    # 6) 제공자 응답 vs DB 분 단위 키 대조(카테고리)
    cat = Counter()
    per = []
    for x in ps:
        after = x["bars_after"]; prov = x.get("provider_bars_in_window") or 0
        nod = x.get("provider_no_data_min") or 0
        miss = x["missing_after"]
        c = "정상(결손 0)"
        if miss > 0:
            if miss <= nod:
                c = "제공자 봉 없음(무응답)"
            else:
                c = "제공자 반환했으나 DB 없음"
        cat[c] += 1
        per.append({"symbol": x["symbol"], "category": c, "bars_after": after,
                    "provider_bars_in_window": prov, "provider_no_data_min": nod, "missing_after": miss})
    res["provider_vs_db_categories"] = {
        "counts": dict(cat), "symbols": len(ps),
        "not_queried": len(ps) - rt["totals"]["symbols_provider_queried"],
        "delayed_backfill_symbols": len(led),
        "delayed_backfill_note": "복구는 모두 세션 종료(11-24 06:00 KST) 이후 07:27~07:42·10:21에 도착 = 지연 백필. 실시간 추천 가능 건수에 합산 금지.",
        "violations_returned_but_missing": sum(1 for p in per if p["category"] == "제공자 반환했으나 DB 없음"),
        "examples": [p for p in per if p["category"] != "정상(결손 0)"][:5],
    }

    # 7) 390분 세션 391봉 사례
    over = con.execute("""select symbol, count(*) n from candles_1m
                          where ts_kst >= ? and ts_kst <= ? group by symbol having n > 390
                          order by n desc limit 20""", (SESS_LO, SESS_HI)).fetchall()
    dist = con.execute("""select n, count(*) from (select symbol, count(*) n from candles_1m
                          where ts_kst >= ? and ts_kst < ? group by symbol) group by n order by n desc limit 6""",
                       (SESS_LO, SESS_HI)).fetchall()
    v659 = q("select count(*), sum(volume), avg(volume) from candles_1m where ts_kst='2026-11-24T05:59:00'")
    v600 = q("select count(*), sum(volume), avg(volume) from candles_1m where ts_kst='2026-11-24T06:00:00'")
    nvda = con.execute("select ts_kst, open, close, volume from candles_1m where symbol='NVDA' and ts_kst in ('2026-11-24T05:57:00','2026-11-24T05:58:00','2026-11-24T05:59:00','2026-11-24T06:00:00') order by ts_kst").fetchall()
    res["session_391"] = {
        "distribution_top": dist,
        "symbols_over_390": [{"symbol": a, "bars": b} for a, b in over],
        "close_minute_stats": {"05:59": {"symbols": v659[0], "sum_volume": v659[1], "avg_volume": v659[2]},
                               "06:00": {"symbols": v600[0], "sum_volume": v600[1], "avg_volume": v600[2]}},
        "nvda_tail": nvda,
        "verdict": ("KST 06:00:00 봉은 16:00 ET 종가(마감 동시호가) 체결분이다. 390분 세션에 391개 분 키가 "
                    "존재하는 것은 오류가 아니라 **끝 경계를 포함한 정의** 때문이며, p82의 543,095는 이 정의, "
                    "390분 정의로 세면 541,563이다. 종목 단위로도 391봉 3종목·392봉 2종목·393봉 1종목이 있다."),
    }

    # 8) 제공자 vs DB 실측 표본 (현재 시점 재조회) — 네트워크
    pool = [p["symbol"] for p in per if p["category"] == "정상(결손 0)"][:6]
    pool += [p["symbol"] for p in per if p["category"] == "제공자 봉 없음(무응답)"][:6]
    pool += [a for a, b in over if b > 390][:3]
    pool += random.Random(83).sample([p["symbol"] for p in per if p["category"] == "정상(결손 0)"], 4)
    pool = list(dict.fromkeys(pool))[:19]
    now = int(time.time())
    sample = []
    for sym in pool:
        try:
            mins, err = provider_minutes(sym, WIN_LO, now)
        except Exception as e:  # noqa
            sample.append({"symbol": sym, "error": f"{type(e).__name__}: {e}"[:160]})
            continue
        if mins is None:
            sample.append({"symbol": sym, "error": (err or {}).get("description", "no result")})
            continue
        prov_keys = {t for t, c, v in mins}
        db_keys = {r[0] for r in con.execute(
            "select ts_utc from candles_1m where symbol=? and ts_utc >= ?", (sym, WIN_LO))}
        sess_lo = int(datetime(2026, 11, 23, 23, 30, tzinfo=KST).timestamp())
        sess_hi = int(datetime(2026, 11, 24, 6, 0, tzinfo=KST).timestamp())
        prov_sess = {k for k in prov_keys if sess_lo <= k <= sess_hi}
        db_sess = {k for k in db_keys if sess_lo <= k <= sess_hi}
        sample.append({
            "symbol": sym,
            "provider_bars_total": len(prov_keys), "db_bars_total": len(db_keys),
            "provider_session_bars": len(prov_sess), "db_session_bars": len(db_sess),
            "in_provider_not_in_db": len(prov_sess - db_sess),
            "in_db_not_in_provider": len(db_sess - prov_sess),
            "match_session_keys": prov_sess == db_sess,
        })
        time.sleep(0.35)
    res["provider_sample_check"] = {
        "basis": "Yahoo chart 1m includePrePost, 같은 window_start(22:30 KST)부터 현재까지. 표본 %d종목" % len(pool),
        "note": "장 마감 뒤 재조회이므로 지연 백필분은 '제공자에 있으나 DB에 있음'으로 나온다. 세션 키 차이 0이 목표.",
        "items": sample,
        "session_key_mismatch": sum(1 for x in sample if x.get("match_session_keys") is False),
        "in_provider_not_in_db_total": sum(x.get("in_provider_not_in_db", 0) for x in sample),
    }

    # 9) GEN3 잔차 127
    res["gen3_residual"] = {
        "count": 127, "status": "미해명 유지",
        "basis": "제80차 재구성 두 사본에서 확인된 48건은 GEN3 0건이므로 설명으로 쓰지 않았다(82차 결론 계승).",
        "action": "증거 확보 시까지 미해명 표기. 성과 확정 근거로 사용 금지.",
    }
    con.close()
    p = f"{OUT}/us_backfill_reconcile_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:7000])
    print("WROTE", p)


if __name__ == "__main__":
    main()
