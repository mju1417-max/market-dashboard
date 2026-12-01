#!/usr/bin/env python3
"""85차 트랙A 2항 — 11-24 22:03~11-25 04:00 전후 수집 공백 실측.

분류: ① 복구됨(현재 DB에 그 분의 봉이 있다) ② 제공자가 반환하지 않음(직접 조회로 확인)
      ③ 아직 조회하지 못함(직접 조회로는 값이 오는데 우리 DB에 없음)
시장 세션 구분: UP=연속시장, US=프리마켓~정규장(ET 04:00~20:00), KR=정상 장외(개장 전)
"""
import json, sqlite3, time, urllib.request, urllib.parse
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
DBS = {"UP": SA / "📈-업비트-모의투자-분석/state/upbit_1m.db",
       "US": SA / "🇺🇸-미국주식-패턴-분석/state/us_1m.db",
       "KR": SA / "🇰🇷-한국주식-패턴-분석/state/kr_1m.db"}
GAP_A = int(datetime(2026, 11, 24, 22, 0, tzinfo=KST).timestamp())
CUT = int(datetime(2026, 11, 25, 4, 0, tzinfo=KST).timestamp())
NOW = int(time.time())


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma busy_timeout=60000")
    c.execute("pragma cache_size=-200000")
    return c


def iso(ep):
    return datetime.fromtimestamp(ep, KST).strftime("%m-%d %H:%M") if ep else None


def market_gap(mk):
    c = ro(DBS[mk])
    col = "market" if mk == "UP" else "symbol"
    cab = "market" if mk == "UP" else "symbol"
    out = {"market": mk, "db": str(DBS[mk].relative_to(WS))}
    out["last_before_cut"] = c.execute(
        "select max(received_at) from bar_receipts where received_at < ?", (CUT,)).fetchone()[0]
    out["first_after_cut"] = c.execute(
        "select min(received_at) from bar_receipts where received_at >= ?", (CUT,)).fetchone()[0]
    out["last_receipt"] = c.execute("select max(received_at) from bar_receipts").fetchone()[0]
    out["first_receipt_window"] = c.execute(
        "select min(received_at) from bar_receipts where received_at >= ?", (GAP_A,)).fetchone()[0]
    out["last_before_cut_kst"] = iso(out["last_before_cut"])
    out["first_after_cut_kst"] = iso(out["first_after_cut"])
    out["last_receipt_kst"] = iso(out["last_receipt"])
    # 창 안 봉 수신 집계(시간별)
    rows = c.execute("""select (received_at/3600)*3600 h, count(*) from bar_receipts
                        where received_at >= ? group by h order by h""", (GAP_A,)).fetchall()
    out["receipts_by_hour_kst"] = {iso(h): n for h, n in rows}
    # 백필: 봉 시각과 최초 수신 시각의 차이가 5분을 넘는 봉
    b = c.execute("""select count(*), min(bar_ts), max(bar_ts),
                            sum(case when received_at - bar_ts > 300 then 1 else 0 end)
                       from bar_receipts where received_at >= ?""", (CUT,)).fetchone()
    out["after_resume"] = {"receipts": b[0], "min_bar_ts": b[1], "max_bar_ts": b[2],
                           "min_bar_kst": iso(b[1]), "max_bar_kst": iso(b[2]),
                           "backfilled_gt5m": b[3]}
    # 공백 구간의 '그 분 봉'이 지금 DB에 있는가 (봉 시각 기준 분 단위)
    g0, g1 = out["last_before_cut"], out["first_after_cut"]
    out["gap_start_kst"], out["gap_end_kst"] = iso(g0), iso(g1)
    out["gap_minutes"] = int((g1 - g0) / 60) if g0 and g1 else None
    n_min = c.execute(f"""select count(distinct ts_utc/60) from candles_1m
                          where ts_utc >= ? and ts_utc < ?""", (g0, g1)).fetchone()[0]
    out["gap_minutes_with_any_bar"] = n_min
    # 그 구간 봉의 '최초 수신 시각' 분포 → 백필 여부
    rr = c.execute("""select count(*), min(received_at), max(received_at) from bar_receipts
                      where bar_ts >= ? and bar_ts < ?""", (g0, g1)).fetchone()
    out["gap_receipts"] = {"n": rr[0], "first_received": iso(rr[1]), "last_received": iso(rr[2])}
    # 심볼 커버리지
    out["symbols_with_gap_bars"] = c.execute(
        f"select count(distinct {cab}) from candles_1m where ts_utc >= ? and ts_utc < ?",
        (g0, g1)).fetchone()[0]
    out["symbols_total"] = c.execute(f"select count(distinct {cab}) from candles_1m").fetchone()[0]
    c.close()
    return out


# ── 직접 조회(읽기 전용)로 '제공자가 그 구간을 지금 돌려주는가' 확인
def probe_upbit(symbols=("KRW-BTC", "KRW-ETH")):
    res = {}
    for sym in symbols:
        got = []
        to = CUT
        for _ in range(12):
            q = urllib.parse.urlencode({"market": sym, "to": datetime.fromtimestamp(to, KST)
                                        .strftime("%Y-%m-%dT%H:%M:%S"), "count": 200})
            url = "https://api.upbit.com/v1/candles/minutes/1?" + q
            try:
                with urllib.request.urlopen(url, timeout=10) as r:
                    data = json.loads(r.read().decode())
            except Exception as e:
                res[sym] = {"error": "%s: %s" % (type(e).__name__, str(e)[:80])}
                break
            if not data:
                break
            for d in data:
                ep = int(datetime.strptime(d["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                         .replace(tzinfo=timezone.utc).timestamp())
                if GAP_A <= ep < CUT:
                    got.append(ep)
            to = int(datetime.strptime(data[-1]["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                     .replace(tzinfo=timezone.utc).timestamp())
            if to <= GAP_A:
                break
        res.setdefault(sym, {})["minutes_in_gap"] = len(set(got))
        res.setdefault(sym, {})["range"] = [iso(min(got)) if got else None, iso(max(got)) if got else None]
    return res


def probe_yahoo(symbols=("AAPL", "MSFT")):
    res = {}
    for sym in symbols:
        url = ("https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1m&period1=%d&period2=%d"
               "&includePrePost=true" % (sym, GAP_A - 3600, CUT))
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=15) as r:
                data = json.loads(r.read().decode())
            ts = ((data.get("chart") or {}).get("result") or [{}])[0].get("timestamp") or []
            in_gap = [t for t in ts if GAP_A <= t < CUT]
            res[sym] = {"minutes_in_gap": len(in_gap),
                        "range": [iso(min(in_gap)) if in_gap else None, iso(max(in_gap)) if in_gap else None],
                        "total_returned": len(ts)}
        except Exception as e:
            res[sym] = {"error": "%s: %s" % (type(e).__name__, str(e)[:100])}
    return res


def heartbeat_gap(mk_dir):
    p = SA / mk_dir / "state" / "check_heartbeat.log"
    out = {"path": str(p.relative_to(WS)), "lines_since_0340": [], "consecutive_error": 0}
    if not p.exists():
        return out
    keep = []
    for line in p.read_text(encoding="utf-8", errors="replace").splitlines()[-400:]:
        keep.append(line)
    out["tail"] = keep[-14:]
    return out


if __name__ == "__main__":
    res = {"generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "gap_window_kst": [iso(GAP_A), iso(CUT)],
           "markets": {mk: market_gap(mk) for mk in ("UP", "US", "KR")},
           "probe_upbit": probe_upbit(), "probe_yahoo": probe_yahoo(),
           "heartbeat": {mk: heartbeat_gap(d) for mk, d in
                         (("UP", "📈-업비트-모의투자-분석"), ("US", "🇺🇸-미국주식-패턴-분석"),
                          ("KR", "🇰🇷-한국주식-패턴-분석"))}}
    (WS / "research/.p85_track_a/gap.json").write_text(json.dumps(res, ensure_ascii=False, indent=1),
                                                     encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1)[:6000])
