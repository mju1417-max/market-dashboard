#!/usr/bin/env python3
"""85차 정정 — UP 야간 공백 359분 '0분 vs 34분' 대조 실측(1회).

읽기 전용. 운영 state/ 는 읽기만 하고 아무것도 쓰지 않는다.
산출: research/evaluation_summaries/gpt_85th_gap_reconcile_20261125.json

측정 기준을 셋으로 나눈다.
  ① 당시 수집 공백   : bar_receipts 의 마지막/최초 수신 시각 차이
  ② 사후 복구(백필)  : 지금 candles_1m 에 그 구간 봉이 있는가(분 단위·종목별)
  ③ 아직 조회 못한 구간: 200봉 API 상한에 걸린 종목의 앞 구간
"""
from __future__ import annotations

import json
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))
OUT = WS / "research" / "evaluation_summaries" / "gpt_85th_gap_reconcile_20261125.json"
TRACK_A = WS / "research" / "evaluation_summaries" / "gpt_85th_track_a_20261125.json"

UP_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KR_DB = SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
US_DB = SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db"


def ro(path: Path):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    con.execute("pragma busy_timeout=10000")
    return con


def kst(ep):
    if not ep:
        return None
    return datetime.fromtimestamp(ep, KST).strftime("%m-%d %H:%M:%S")


def iso_kst(s):
    return datetime.fromisoformat(s).strftime("%m-%d %H:%M:%S")


def main() -> int:
    ta = json.loads(TRACK_A.read_text(encoding="utf-8")) if TRACK_A.exists() else {}
    up_gap = ((ta.get("gap") or {}).get("markets") or {}).get("UP") or {}
    g0 = up_gap.get("last_before_cut")          # 마지막 수신(공백 전) epoch
    g1 = up_gap.get("first_after_cut")          # 첫 수신(재개) epoch
    out = {
        "kind": "gpt_85th_gap_reconcile",
        "generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "source_track_a": str(TRACK_A.relative_to(WS)),
        "source_track_a_generated_kst": ta.get("gap", {}).get("generated_kst"),
        "gap_window": {"g0_epoch": g0, "g1_epoch": g1,
                       "g0_kst": kst(g0), "g1_kst": kst(g1),
                       "minutes": up_gap.get("gap_minutes")},
        "reported_values": {
            "track_a_json_gap_minutes_with_any_bar": up_gap.get("gap_minutes_with_any_bar"),
            "track_a_json_symbols_with_gap_bars": up_gap.get("symbols_with_gap_bars"),
            "track_a_markdown_recovered_minutes": 34,
            "track_a_markdown_recovered_bars": 1992,
            "track_a_markdown_recovered_symbols": "201/303",
            "track_a_markdown_unqueried_minutes": 325,
        },
        "type_root_cause": {},
        "up_recheck": {},
        "kr": {},
        "us": {},
    }

    # ── 형(root cause) 확인: candles_1m.ts_utc 의 저장 형식
    for mk, path in (("UP", UP_DB), ("KR", KR_DB), ("US", US_DB)):
        try:
            con = ro(path)
            typ, sample = con.execute("select typeof(ts_utc), ts_utc from candles_1m limit 1").fetchone()
            buggy = con.execute(
                "select count(distinct ts_utc/60) from candles_1m where ts_utc>=? and ts_utc<?",
                (g0, g1)).fetchone()[0] if g0 and g1 else None
            out["type_root_cause"][mk] = {"ts_utc_typeof": typ, "sample": str(sample),
                                          "buggy_query_rows_distinct": buggy}
            con.close()
        except Exception as exc:  # noqa: BLE001
            out["type_root_cause"][mk] = {"error": "%s" % type(exc).__name__}

    # ── UP 재측정(분 단위 봉 존재·종목별 커버리지)
    con = ro(UP_DB)
    # 공백은 g0(22:03:53) **다음 분**부터 g1(04:03:48) 이 속한 분까지다.
    lo = datetime.fromtimestamp((g0 // 60 + 1) * 60, KST).strftime("%Y-%m-%dT%H:%M:00")
    hi = datetime.fromtimestamp((g1 // 60) * 60, KST).strftime("%Y-%m-%dT%H:%M:00")
    n_min, n_bars, n_sym = con.execute(
        "select count(distinct ts_kst), count(*), count(distinct market) from candles_1m "
        "where ts_kst>=? and ts_kst<=?", (lo, hi)).fetchone()
    per = con.execute(
        "select market, count(*) c, min(ts_kst) mn, max(ts_kst) mx from candles_1m "
        "where ts_kst>=? and ts_kst<=? group by market order by c desc", (lo, hi)).fetchall()
    capped = [r for r in per if r[1] >= 200]
    under = [r for r in per if r[1] < 200]
    head_missing = []
    for _m, _c, mn, _mx in capped:
        t0 = datetime.fromisoformat(lo)
        t1 = datetime.fromisoformat(mn)
        head_missing.append(int((t1 - t0).total_seconds() // 60))
    rt = con.execute(
        "select sum(case when received_at - bar_ts <= 300 then 1 else 0 end), count(*), "
        "min(received_at), max(received_at) from bar_receipts where bar_ts>=? and bar_ts<?",
        (g0, g1)).fetchone()
    per_min_med = con.execute(
        "select count(*) c from candles_1m where ts_kst>=? and ts_kst<=? group by ts_kst", (lo, hi)).fetchall()
    # 같은 시장의 '정상 야간' 기준(공백 이후 6시간, 04:04~10:03) 분당 종목 수
    base = con.execute(
        "select count(*) c from candles_1m where ts_kst>='2026-11-25T04:04:00' and ts_kst<='2026-11-25T10:03:00' "
        "group by ts_kst").fetchall()
    special = {}
    for m in ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL"):
        row = con.execute("select count(*), min(ts_kst), max(ts_kst) from candles_1m where market=? "
                          "and ts_kst>=? and ts_kst<=?", (m, lo, hi)).fetchone()
        special[m] = {"bars": row[0], "first_kst": row[1], "last_kst": row[2]}
    out["up_recheck"] = {
        "measured_at_kst": out["generated_kst"],
        "window_kst": [lo, hi],
        "minutes_with_any_bar": n_min,
        "bars": n_bars,
        "symbols": n_sym,
        "bars_per_minute_median": statistics.median([r[0] for r in per_min_med]) if per_min_med else None,
        "baseline_after_0404_bars_per_minute_median": (statistics.median([r[0] for r in base]) if base else None),
        "capped_200_markets": len(capped),
        "capped_head_missing_minutes": {
            "median": statistics.median(head_missing) if head_missing else None,
            "min": min(head_missing) if head_missing else None,
            "max": max(head_missing) if head_missing else None},
        "under_cap_markets": len(under),
        "under_cap_bars_median": (statistics.median([r[1] for r in under]) if under else None),
        "realtime_bars_lag_le_300s": rt[0],
        "receipts_in_gap": rt[1],
        "receipts_first_kst": kst(rt[2]),
        "receipts_last_kst": kst(rt[3]),
        "special_symbols": special,
    }
    con.close()

    # ── KR: 개장 후 수집 실측(장부 채점과 별개)
    try:
        con = ro(KR_DB)
        mx = con.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        since = con.execute("select count(distinct ts_kst), count(*), count(distinct symbol) "
                            "from candles_1m where ts_kst>='2026-11-25T09:00:00'").fetchone()
        out["kr"] = {"db_latest_bar_kst": mx, "bars_since_open": since[1],
                     "minutes_since_open": since[0], "symbols_since_open": since[2],
                     "measured_at_kst": out["generated_kst"]}
        con.close()
    except Exception as exc:  # noqa: BLE001
        out["kr"] = {"error": "%s" % type(exc).__name__}

    # ── 3분류 요약(게시용)
    gm = up_gap.get("gap_minutes")
    out["classification"] = {
        "outage_minutes": gm,
        "outage_window_kst": [up_gap.get("gap_start_kst"), up_gap.get("gap_end_kst")],
        "backfilled_now": {
            "minutes_with_any_bar": n_min,
            "bars": n_bars,
            "symbols": n_sym,
            "note": "봉은 전량 04:03~04:28 최초 수신(실시간 아님·백필). 종목별로는 200봉 API 상한이 적용됐다.",
        },
        "unqueried_now": {
            "capped_200_markets": len(capped),
            "head_missing_minutes_median": out["up_recheck"]["capped_head_missing_minutes"]["median"],
            "head_missing_minutes_max": out["up_recheck"]["capped_head_missing_minutes"]["max"],
            "note": "200봉 상한에 걸린 종목은 공백 앞구간이 비어 있다(고유동성 종목일수록 길다).",
        },
        "provider_unreturned": "미확정 — Upbit 1분봉 API 의 to= 파라미터가 먹지 않아 그 구간 제공 여부를 확증하지 못했다.",
        "reported_0_cause": "candles_1m.ts_utc 가 TEXT(ISO)인데 epoch 정수와 비교해 조건이 성립하지 않음(UP만 TEXT, US·KR은 INTEGER).",
        "reported_34_status": "재현 불가 — 현재 같은 DB에서 분 단위로는 공백 창 전 구간에 봉이 있다. 원 조회 조건이 파일로 남아 있지 않다.",
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(out["classification"], ensure_ascii=False, indent=1))
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
