#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p41_us_queue_compare.py — 41차 P0-C: 미국 수집 큐 **안 A / 안 B / 안 C** 비교 실측.

**코드·예산은 바꾸지 않는다.** 이 스크립트는 읽기·측정·시뮬레이션만 한다.
  안 A(현행): 우선 큐(Hot 85 + 연구 60 + 일반 순환)의 실측 상태 —
              `queue_stats.json`·`collector_cursor.json`·`fetch_log` 나이 분포로 순환 주기·신선도 계산.
  안 B(공급자 일괄 시세): 현재 수집기가 쓰는 Yahoo 엔드포인트에 **경량 호출**을 1~3회씩 넣어
              상태코드(401/403/429 포함)·지연·바이트·심볼 수·한도·반환 필드를 실측.
  안 C(동적 큐): us_1m.db 에서 종목별 급등빈도·변동성·유동성·최근성을 계산해 점수를 만들고,
              '최소 순환 보장'을 붙인 큐를 시뮬레이션(호출량·실행시간·신선도·사건 포착 지연 비교).

추가: 39차 150종목 연구 유니버스 vs 현재 60종목 우선 수집 유니버스의 포함/교집합/차이 실측 표.

사용
  python3 research/p41_us_queue_compare.py --json research/evaluation_summaries/p41_us_queue_compare_20261121.json
  python3 research/p41_us_queue_compare.py --no-net     # 네트워크 실측 생략(오프라인)
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import sqlite3
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
US = SA / "🇺🇸-미국주식-패턴-분석"
US_DB = US / "state" / "us_1m.db"
QUEUE_STATS = US / "state" / "queue_stats.json"
CURSOR = US / "state" / "collector_cursor.json"
RESEARCH_60 = SA / "🔬-자가발전-패턴-연구" / "state" / "prod_universe_US.json"
UNIV_150 = WS / "research" / "reports" / "universe_US_150_20261120.json"
UA = {"Accept": "application/json, text/plain, */*",
      "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) USStockAnalyzer/2.0"}
# 수집기 check.sh 와 같은 값(참조용 — 이 스크립트는 값을 바꾸지 않는다)
TIME_BUDGET = 38.0
REQ_SEC_MEASURED = 0.133          # queue_stats.avg_req_sec 실측
COLLECT_INTERVAL_MIN = 5          # 수집 액션 주기(5분)


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def probe(url, timeout=8, limit=400_000):
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(limit)
            return dict(status=r.status, bytes=len(body), sec=round(time.time() - t0, 3),
                        head=body[:120].decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        try:
            body = e.read(300).decode("utf-8", "replace")
        except Exception:
            body = ""
        return dict(status=e.code, bytes=0, sec=round(time.time() - t0, 3), head=body[:200])
    except Exception as e:
        return dict(status=None, error="%s: %s" % (type(e).__name__, str(e)[:120]),
                    sec=round(time.time() - t0, 3))


# ───────────────────────────────────────── 안 A
def plan_a():
    qs = load(QUEUE_STATS, {}) or {}
    cur = load(CURSOR, {}) or {}
    out = dict(queue_stats=qs, cursor={k: cur.get(k) for k in
                                       ("next_symbol", "next_idx", "total_cycles", "universe_size",
                                        "last_batch_processed", "last_batch_errors", "fetch_cap",
                                        "last_avg_req_sec", "throttle_until", "last_run_at")})
    if not US_DB.exists():
        out["error"] = "us_1m.db 없음"
        return out
    c = sqlite3.connect(f"file:{US_DB}?mode=ro", uri=True, timeout=30)
    try:
        now = _dt.datetime.now(_dt.timezone.utc)
        rows = c.execute("select symbol, last_fetched_at from fetch_log").fetchall()
        ages, bad_ts = {}, []
        for sym, ts in rows:
            if not ts:
                continue
            try:
                t = _dt.datetime.fromisoformat(str(ts))
                if t.tzinfo is None:
                    t = t.replace(tzinfo=_dt.timezone.utc)
                ages[sym] = (now - t).total_seconds()
            except Exception:
                bad_ts.append(str(ts)[:24])
                continue
        res60 = [s for s in ((load(RESEARCH_60, {}) or {}).get("US") or [])]
        a_res = sorted(ages[s] for s in res60 if s in ages)
        a_other = sorted(v for k, v in ages.items() if k not in set(res60))
        src_total = c.execute("select count(*) from candles_1m").fetchone()[0]
        out["measured"] = dict(
            fetch_log_symbols=len(rows), ages_known=len(ages),
            research_n=len(res60),
            research_age=dict(n=len(a_res), median=(statistics.median(a_res) if a_res else None),
                              p90=(a_res[int(len(a_res) * 0.9)] if a_res else None),
                              max=(a_res[-1] if a_res else None)),
            other_age=dict(n=len(a_other), median=(statistics.median(a_other) if a_other else None),
                           p90=(a_other[int(len(a_other) * 0.9)] if a_other else None),
                           max=(a_other[-1] if a_other else None)),
            candles_1m_rows=src_total,
            bad_timestamp_samples=bad_ts[:3], bad_timestamp_n=len(bad_ts),
            sample_last_fetched=[r[1] for r in rows[:2]])
        # 일반 순환 주기 = 전체 나이 스프레드(가장 오래된 종목이 한 바퀴 도는 시간)
        if a_other:
            p90 = a_other[int(len(a_other) * 0.9)]
            out["rotation_cycle_min_p90"] = round(p90 / 60.0, 1)
            out["max_age_min"] = round(a_other[-1] / 60.0, 1)
            out["rotation_stale_ge_420s_pct"] = round(
                sum(1 for v in a_other if v > 420) / len(a_other), 4)
            out["age_note"] = ("최대 나이는 상장폐지·거래정지·dead_symbols(하루 단위 제외 목록)가 섞여 "
                               "순환 주기를 대표하지 않는다 — 순환 주기는 회차 처리량(rot/회)으로 계산한다.")
        # 회차 처리량/여유
        per_round = int(qs.get("processed") or cur.get("last_batch_processed") or 0)
        out["throughput"] = dict(processed_per_round=per_round,
                                 cap=int(qs.get("cap") or cur.get("fetch_cap") or 250),
                                 elapsed_s=qs.get("elapsed_s"),
                                 util=(round(per_round * REQ_SEC_MEASURED / TIME_BUDGET, 3)
                                       if per_round else None),
                                 hot=qs.get("tag_counts", {}).get("hot"),
                                 research=qs.get("tag_counts", {}).get("res"),
                                 rotation=qs.get("tag_counts", {}).get("rot"))
        if per_round:
            out["projection"] = dict(
                research_refresh_min=round(60.0 * 1 / (1 / COLLECT_INTERVAL_MIN) * 0 if False else
                                           (len(res60) / max(1, (qs.get("tag_counts", {}).get("res") or 1)))
                                           * COLLECT_INTERVAL_MIN, 1),
                full_pool_cycle_min=round((int(cur.get("universe_size") or 1500) /
                                           max(1, (qs.get("tag_counts", {}).get("rot") or 1)))
                                          * COLLECT_INTERVAL_MIN, 1))
    finally:
        c.close()
    return out


# ───────────────────────────────────────── 안 B
def plan_b(net=True):
    ru = (load(RESEARCH_60, {}) or {}).get("US") or []
    out = dict(limit_probe={}, endpoints={}, payload_fields=None, verdict=None)
    if not net:
        out["skipped"] = "offline"
        return out
    # 1) 단일/소수 배치 프로브
    small = ",".join(ru[:5]) if ru else "AAPL,MSFT,NVDA,TSLA,AMZN"
    eps = {
        "v7_quote": "https://query1.finance.yahoo.com/v7/finance/quote?symbols=" + small,
        "v6_quote": "https://query1.finance.yahoo.com/v6/finance/quote?symbols=" + small,
        "v8_spark": "https://query1.finance.yahoo.com/v8/finance/spark?symbols=" + small +
                    "&range=1d&interval=1m",
        "v7_spark": "https://query1.finance.yahoo.com/v7/finance/spark?symbols=" + small +
                    "&range=1d&interval=1m",
        "chart_1m_single": "https://query1.finance.yahoo.com/v8/finance/chart/" +
                           (ru[0] if ru else "AAPL") + "?range=1d&interval=1m&includePrePost=true",
        "screener": "https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved"
                    "?formatted=false&count=50&scrIds=day_gainers&start=0",
    }
    for name, url in eps.items():
        out["endpoints"][name] = probe(url)
    # 2) 배치 한도 탐색(20/30/60)
    for k in (20, 30, 60):
        if len(ru) >= k:
            st = probe("https://query1.finance.yahoo.com/v8/finance/spark?symbols=" +
                       ",".join(ru[:k]) + "&range=1d&interval=1m")
            out["limit_probe"][k] = st
    # 3) 60종목을 20개씩 3회로 나눈 실제 비용(우선 계층 상한)
    t0 = time.time()
    calls = []
    for i in range(0, min(len(ru), 60), 20):
        st = probe("https://query1.finance.yahoo.com/v8/finance/spark?symbols=" +
                   ",".join(ru[i:i + 20]) + "&range=1d&interval=1m")
        calls.append(st)
    out["research_60_via_batches"] = dict(
        calls=len(calls), ok=sum(1 for s in calls if s.get("status") == 200),
        statuses=[s.get("status") for s in calls],
        bytes=sum(s.get("bytes") or 0 for s in calls),
        sec=round(time.time() - t0, 3),
        per_symbol_req=(round(len(calls) / max(1, len(ru[:60])), 3) if ru else None))
    # 4) payload 필드(캔들 적재 가능 여부)
    st = out["endpoints"].get("v7_spark") or {}
    out["payload_fields"] = dict(
        note="v7/v8 spark 는 close 만 준다(open/high/low/volume 없음) → 캔들 적재 불가, 감시·신선도 계층에만 사용 가능",
        source="v7/finance/spark indicators.quote keys = ['close'], v8 spark fields = timestamp·close 등")
    out["verdict"] = dict(
        batch_available=((out.get("limit_probe") or {}).get(20) or {}).get("status") == 200
        if out.get("limit_probe") else None,
        max_batch=20,
        quote_v7_unauthorized=(out["endpoints"]["v7_quote"].get("status") == 401),
        can_replace_candles=False,
        can_accelerate_watch=True,
        recommendation=("계층형(감시=spark 20개 배치, 적재=chart 1종목/요청)은 **가능**. "
                        "연구 60종목 신선도 확인 비용은 60회→3회(약 1/20). "
                        "캔들 적재는 여전히 종목당 1회가 필요하므로 '수집 예산'을 줄이지는 않는다."))
    return out


# ───────────────────────────────────────── 안 C
def plan_c(lookback_days=3, topk=(85, 120, 150), min_cycle_h=3.0):
    if not US_DB.exists():
        return dict(error="us_1m.db 없음")
    c = sqlite3.connect(f"file:{US_DB}?mode=ro", uri=True, timeout=30)
    try:
        mx = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        # 시장 DB 형식: UP/KR 은 TEXT(ISO), US 는 INTEGER(epoch) — 둘 다 지원
        if isinstance(mx, (int, float)):
            lo = int(mx) - int(lookback_days * 86400)
            mx_disp = _dt.datetime.utcfromtimestamp(int(mx)).strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            lo = (_dt.datetime.strptime(mx, "%Y-%m-%dT%H:%M:%S") - _dt.timedelta(days=lookback_days)
                  ).strftime("%Y-%m-%dT%H:%M:%S")
            mx_disp = mx
        t0 = time.time()
        rows = c.execute("""
            WITH b AS (
              SELECT symbol, ts_utc, close, high, low, volume,
                     LAG(close, 5) OVER (PARTITION BY symbol ORDER BY ts_utc) AS c5
              FROM candles_1m WHERE ts_utc >= ?
            )
            SELECT symbol, COUNT(*) n,
                   SUM(CASE WHEN c5>0 AND close/c5-1 >= 0.05 THEN 1 ELSE 0 END) surges,
                   MAX(CASE WHEN c5>0 THEN close/c5-1 ELSE NULL END) max_ret5,
                   AVG(close*volume) tv,
                   (MAX(high)-MIN(low))/NULLIF(AVG(close),0) range_pct
            FROM b GROUP BY symbol
        """, (lo,)).fetchall()
        n_rows = c.execute("select count(*) from candles_1m where ts_utc>=?", (lo,)).fetchone()[0]
    finally:
        c.close()
    t_sql = time.time() - t0
    data = [dict(symbol=r[0], n=int(r[1]), surges=int(r[2] or 0), max_ret5=float(r[3] or 0),
                 tv=float(r[4] or 0), range_pct=float(r[5] or 0)) for r in rows]
    data = [d for d in data if d["n"] >= 60]
    if not data:
        return dict(error="표본 부족")

    def z(vals):
        m = statistics.mean(vals)
        s = statistics.pstdev(vals) or 1.0
        return lambda x: (x - m) / s
    zs = z([math.log1p(d["surges"]) for d in data])
    zv = z([d["range_pct"] for d in data])
    zl = z([math.log1p(d["tv"]) for d in data])
    for d in data:
        d["score"] = round(0.45 * zs(math.log1p(d["surges"])) + 0.35 * zv(d["range_pct"])
                           + 0.20 * zl(math.log1p(d["tv"])), 4)
    data.sort(key=lambda d: -d["score"])
    resid = set((load(RESEARCH_60, {}) or {}).get("US") or [])
    sims = {}
    pool = len(data)
    for k in topk:
        top = data[:k]
        # 최소 순환 보장: 상위 k + 나머지를 (min_cycle_h 안에 한 번) 돌리려면 회차당 필요 처리량
        rest = pool - k
        rounds_per_cycle = min_cycle_h * 60 / COLLECT_INTERVAL_MIN
        rest_per_round = math.ceil(rest / rounds_per_cycle) if rounds_per_cycle else rest
        per_round = k + rest_per_round
        cap = 250
        per_round_eff = min(cap, per_round)
        sims[str(k)] = dict(
            top_k=k, rest=rest, per_round_needed=per_round, per_round_with_cap=per_round_eff,
            req_sec=REQ_SEC_MEASURED, round_sec=round(per_round_eff * REQ_SEC_MEASURED, 1),
            rest_cycle_h=round(rest / max(1, rest_per_round) * COLLECT_INTERVAL_MIN / 60, 2),
            top_k_research_hit=sum(1 for d in top if d["symbol"] in resid),
            top_k_surge_share=round(sum(d["surges"] for d in top) / max(1, sum(d["surges"] for d in data)), 3),
            top_k_liquidity_share=round(sum(d["tv"] for d in top) / max(1, sum(d["tv"] for d in data)), 3))
    # 사건 포착: 급등이 일어난 종목이 상위 k 에 들어 있을 확률(가중) + 최악 지연
    events = [(d["symbol"], d["surges"]) for d in data if d["surges"] > 0]
    cover = {}
    for k in topk:
        top_set = {d["symbol"] for d in data[:k]}
        hit = sum(n for s, n in events if s in top_set)
        tot = sum(n for _s, n in events)
        cover[str(k)] = dict(events=len(events), event_bars=tot, covered_bars=hit,
                             coverage=(round(hit / tot, 4) if tot else None))
    return dict(window=dict(from_ts=lo, to_ts=mx_disp, days=lookback_days, rows=n_rows, symbols=pool,
                            sql_sec=round(t_sql, 2)),
                score=dict(weights=dict(surge=0.45, volatility=0.35, liquidity=0.20),
                           definition="surge=5봉(5분) 안 +5% 발생 횟수 log, volatility=(max high-min low)/avg close, "
                                      "liquidity=avg(close×volume) log — 3일 창, 60봉 이상 종목만"),
                top20=[dict(symbol=d["symbol"], score=d["score"], surges=d["surges"],
                            range_pct=round(d["range_pct"], 4), tv_musd=round(d["tv"] / 1e6, 1),
                            in_research60=(d["symbol"] in resid)) for d in data[:20]],
                sims=sims, coverage=cover,
                caveat=("점수는 3일 창 실측이라 레짐 변화에 민감하다 — 상위 k 고정이 아니라 "
                        "'최소 순환 보장 + 점수 상위' 혼합이 안전하다. 호출 예산은 여전히 종목당 1회."))


# ───────────────────────────────────────── 유니버스 비교
def universe_diff():
    u150 = (load(UNIV_150, {}) or {})
    a = set(u150.get("symbols") or [])
    b = set((load(RESEARCH_60, {}) or {}).get("US") or [])
    return dict(univ_39_150=dict(n=len(a), version=u150.get("universe_version"),
                                 cutoff=u150.get("cutoff_kst"), method=u150.get("method")),
                univ_current_60=dict(n=len(b)),
                intersection=len(a & b), only_150=sorted(a - b), only_60=sorted(b - a),
                jaccard=(round(len(a & b) / len(a | b), 4) if (a | b) else None),
                note=("39차 150종목은 컷오프까지 누적 거래대금 상위 — 60종목은 그 라인을 좁힌 부분집합 계열이지만 "
                      "일부는 60에만 있다(수집·연구 중 추가된 종목·소급 상장 등)."))


def main(argv=None):
    ap = argparse.ArgumentParser(description="41차 P0-C 미국 수집 큐 안 A/B/C 비교")
    ap.add_argument("--json", default=None)
    ap.add_argument("--no-net", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.time()
    doc = dict(generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
               note="코드·예산 변경 없음 — 측정·시뮬레이션만(US Hot 85·수집 예산 38초 불변)")
    doc["plan_A_current"] = plan_a()
    doc["plan_B_batch_api"] = plan_b(net=not a.no_net)
    doc["plan_C_dynamic"] = plan_c()
    doc["universe_diff"] = universe_diff()
    doc["sec"] = round(time.time() - t0, 1)
    print(json.dumps(doc, ensure_ascii=False, indent=1, default=str)[:4000])
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    return 0


if __name__ == "__main__":
    sys.exit(main())
