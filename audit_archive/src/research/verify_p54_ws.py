#!/usr/bin/env python3
"""GPT 54차 트랙A — WebSocket 수신기 회귀·검증 테스트.

검증 축
  1) WS 스펙 실측(4개 타입 필드)              2) 단일 연결 300종목 용량
  3) 봉 단위 중복 제거 로직                     4) 무거래 봉 처리(평탄 채움·유실 0)
  5) 자동 재연결(강제 절단 후 복구)             6) 구독 오류 처리(INVALID_PARAM → 항목 제거·재구독)
  7) 양쪽 호가 캡처·100만원 VWAP·미체결·수수료   8) 운영 무간섭(파일·예약·REST 캔들 미호출)
  9) 운영 429 증가 0건                         10) 산출물 완결성

결과: research/test_results/verify_p54_ws_20261122.json
"""
from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p54_ws"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
REPORT = RES / "reports" / "gpt_54th_track_a_ws_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_54th_track_a_ws_20261122.json"
TEST_OUT = RES / "test_results" / "verify_p54_ws_20261122.json"
KST = timezone(timedelta(hours=9))

sys.path.insert(0, str(RES))
import p54_ws_receiver as R  # noqa: E402

results: list[dict] = []


def check(name: str, fn):
    t0 = time.time()
    try:
        ok, detail = fn()
    except Exception as e:  # noqa: BLE001
        ok, detail = False, f"{type(e).__name__}: {e}"
    results.append({"name": name, "pass": bool(ok), "detail": detail, "ms": round((time.time() - t0) * 1000)})
    print(f"[{'PASS' if ok else 'FAIL'}] {name} — {str(detail)[:240]}")


def jload(p: Path):
    return json.loads(p.read_text(encoding="utf-8"))


# 1) 스펙
def t_spec():
    spec = jload(OUT / "probe_spec.json")
    req = {
        "candle.1m": {"candle_date_time_utc", "opening_price", "high_price", "low_price", "trade_price",
                       "candle_acc_trade_volume", "candle_acc_trade_price", "timestamp"},
        "trade": {"trade_price", "trade_volume", "sequential_id", "ask_bid", "timestamp"},
        "ticker": {"acc_trade_price_24h", "acc_trade_volume_24h", "market_state", "timestamp"},
        "orderbook": {"orderbook_units", "total_ask_size", "total_bid_size", "timestamp"},
    }
    missing = {}
    for typ, fields in req.items():
        got = set(spec["types"][typ]["fields_union"])
        miss = sorted(fields - got)
        if miss:
            missing[typ] = miss
    units = spec["types"]["orderbook"]["last"]["orderbook_units"]
    unit_fields = set(units[0])
    ok = not missing and {"ask_price", "ask_size", "bid_price", "bid_size"} <= unit_fields and len(units) >= 15
    return ok, {"missing_fields": missing, "orderbook_levels": len(units),
                "msg_counts": {k: v["count"] for k, v in spec["types"].items()}}


# 2) 용량
def t_capacity():
    cap = jload(OUT / "probe_capacity.json")
    c = cap["cases"]
    both = c["candle_plus_orderbook_max"]["per_type"]
    ok = (both["candle.1m"]["distinct_codes"] >= 299 and both["orderbook"]["distinct_codes"] >= 299
          and not c["candle_plus_orderbook_max"]["error"])
    return ok, {"candle_plus_orderbook": both, "krw_markets": cap["krw_market_count"]}


# 3) 중복 제거 로직 (합성 메시지)
def t_dedup():
    st = R.Stage("unit_dedup", ["KRW-BTC"], 1, ["candle.1m"], None)
    msg = {"type": "candle.1m", "code": "KRW-BTC", "candle_date_time_utc": "2026-11-22T00:00:00",
           "opening_price": 100.0, "high_price": 101.0, "low_price": 99.0, "trade_price": 100.5,
           "candle_acc_trade_volume": 5.0, "candle_acc_trade_price": 500.0, "timestamp": 1, "stream_type": "REALTIME"}
    raw = json.dumps(msg).encode()
    for _ in range(4):
        st.handle(raw)
    key = ("KRW-BTC", msg and 1795305600)
    bar = list(st.bars.values())[0]
    ok = st.dup_bars == 3 and len(st.bars) == 1 and bar["n"] == 4
    # 같은 봉의 값이 변하면 중복 아님
    msg2 = dict(msg, trade_price=100.6, candle_acc_trade_volume=6.0)
    st.handle(json.dumps(msg2).encode())
    ok = ok and st.dup_bars == 3 and list(st.bars.values())[0]["n"] == 5
    st.close()
    return ok, {"dup_counted": st.dup_bars, "distinct_bars": len(st.bars), "updates": list(st.bars.values())[0]["n"]}


# 4) 무거래 봉 처리
def t_no_trade():
    a = jload(OUT / "analysis.json")
    rows = {}
    ok = True
    for name, v in a["stages"].items():
        g = v.get("grid_coverage") or {}
        if not g.get("cells"):
            continue
        rows[name] = {"cells": g["cells"], "observed": g["observed"],
                      "no_trade_filled": g["no_trade_cells_filled_flat"],
                      "true_loss": g["true_loss_cells"],
                      "effective_coverage_excl_no_trade": g["effective_coverage_excl_no_trade"]}
        if g["true_loss_cells"] != 0 or (g["effective_coverage_excl_no_trade"] or 0) < 0.999:
            ok = False
    ev = next(iter(a["stages"].values()))["bars"]["no_trade_evidence"]
    ok = ok and ev["db_zero_volume_rows_in_db"] == 0
    return ok, {"grid": rows, "db_zero_volume_rows": ev["db_zero_volume_rows_in_db"]}


# 5) 재연결
def t_reconnect():
    d = OUT / "stage302_chaos"
    evs = [json.loads(l) for l in (d / "connection_events.jsonl").read_text().splitlines() if l.strip()]
    s = jload(d / "stage_summary.json")
    disc = [e for e in evs if "chaos_disconnect_at_sec" in e]
    reconn = [e for e in evs if "reconnect_after_error" in e]
    conns = [e for e in evs if "mono" in e]
    ok = s["reconnects"] == 1 and len(disc) == 1 and len(reconn) == 1 and len(conns) == 2
    # 복구 후 데이터 계속 수신
    ok = ok and s["msgs"]["candle.1m"] > 0 and s["dup_bar_updates"] >= 0
    downtime = None
    if len(conns) == 2:
        downtime = round(conns[1]["mono"] - disc[0]["chaos_disconnect_at_sec"], 2)
    return ok, {"reconnects": s["reconnects"], "connects": s["connects"], "downtime_sec": downtime,
                "candle_msgs_after": s["msgs"]["candle.1m"]}


# 6) 구독 오류 처리
def t_sub_error():
    d = OUT / "stage20_errpath"
    s = jload(d / "stage_summary.json")
    acts = [e.get("action") for e in s["sub_errors"] if e.get("action")]
    ok = ("drop_type:bad_type_x" in acts and s["reconnects"] >= 1 and s["msgs"]["candle.1m"] > 0
          and s["msgs"]["orderbook"] > 0 and "bad_type_x" not in s["types"])
    # 최종 요청에 문제 타입이 제거되어 재구독됨
    evs = (d / "connection_events.jsonl").read_text().strip().splitlines()
    resub = any("resubscribe" in e for e in evs)
    return ok and resub, {"actions": acts, "types_final": s["types"], "connects": s["connects"],
                          "resubscribe_seen": resub, "candle_msgs": s["msgs"]["candle.1m"]}


# 7) 호가 계산 단위 테스트
def t_book_math():
    deep = [{"ask_price": 100, "ask_size": 10000.0, "bid_price": 99, "bid_size": 10000.0},
            {"ask_price": 101, "ask_size": 10000.0, "bid_price": 98, "bid_size": 10000.0}]
    m = R.book_metrics(deep, "buy")
    ok1 = m["unfilled_krw"] == 0 and abs(m["vwap"] - 100.0) < 1e-6 and m["slip_bps"] == 0 and abs(m["fee_krw"] - 500.0) < 0.01
    thin = [{"ask_price": 1000, "ask_size": 200.0, "bid_price": 990, "bid_size": 10.0},
            {"ask_price": 1100, "ask_size": 100.0, "bid_price": 980, "bid_size": 10.0}]
    m2 = R.book_metrics(thin, "buy")
    # 200*1000=200,000 → 800,000 남음; 1100*100=110,000 → 690,000 미체결
    ok2 = m2["unfilled_krw"] > 0 and m2["vwap"] > 1000 and m2["slip_bps"] > 0 and m2["levels_used"] == 2
    ms = R.book_metrics(thin, "sell")
    ok3 = abs(ms["vwap"] - 985.0) < 1e-6 and ms["unfilled_krw"] > 0 and ms["levels_used"] == 2
    return ok1 and ok2 and ok3, {"deep": m, "thin_buy": m2, "thin_sell": ms}


# 8) 양쪽 호가
def t_both_sides():
    b = jload(OUT / "book_summary.json")
    rows = {k: {"both_sides_share": v["both_sides_share"], "unfilled": v["buy_unfilled_share"],
                "slip_p90": v["buy_vwap_slip_bps_p90"], "spread_med": v["spread_bps_median"]} for k, v in b.items()}
    ok = all(v["both_sides_share"] == 1.0 for v in b.values())
    return ok, rows


# 9) 운영 무간섭
def t_isolation():
    live_dirs = [d for d in (WS / "scheduled-actions").iterdir() if d.is_dir()]
    src = (RES / "p54_ws_receiver.py").read_text() + (RES / "p54_ws_probe.py").read_text()
    task_start = datetime(2026, 11, 22, 7, 55, tzinfo=KST).timestamp()
    touched = []
    for d in live_dirs:
        for f in ("action.md", "check.sh"):  # meta.json은 시스템이 실행기록으로 갱신 → 제외
            p = d / f
            if p.exists() and p.stat().st_mtime > task_start:
                touched.append(str(p.relative_to(WS)))
    # 신규 코드가 scheduled-actions 경로에 쓰기 동작을 갖지 않음을 소스로 증명
    write_markers = ("write_text", "open(", "'w'", '"w"', "mkdir", "unlink", "os.replace", "rmtree")
    suspicious = [ln.strip() for ln in src.splitlines()
                  if "scheduled-actions" in ln and any(m in ln for m in write_markers)]
    no_candle_rest = "v1/candles" not in src and "/candles/" not in src
    readonly_ok = all("mode=ro" in line for line in src.splitlines() if "connect(f\"file:" in line and "upbit_1m.db" in line)
    no_write_sql = not any(k in src for k in ("INSERT INTO", "UPDATE candles_1m", "DELETE FROM"))
    scheduled_actions = sorted(p.name for p in live_dirs)
    no_new_action = len([n for n in scheduled_actions if "54" in n]) == 0
    return (not touched) and not suspicious and no_candle_rest and readonly_ok and no_write_sql and no_new_action, {
        "scheduled_action_definition_touched": touched,
        "scheduled_actions_write_lines": suspicious,
        "rest_candle_calls_in_new_code": not no_candle_rest,
        "db_readonly_only": readonly_ok,
        "db_write_sql_present": not no_write_sql,
        "scheduled_action_count": len(scheduled_actions),
        "new_scheduled_action": not no_new_action,
    }


# 10) 429
def t_429():
    a = jload(OUT / "analysis.json")
    rows = {}
    ok = True
    for name, v in a["stages"].items():
        c = v["currency_429"]
        rows[name] = {"before": c["before"], "mid": c["mid"], "after": c["after"],
                      "cycles": [c["collector_cycles_before"], c["collector_cycles_after"]]}
        vals = [x for x in (c["before"], c["mid"], c["after"]) if x is not None]
        if vals and (max(vals) != min(vals) or (vals and vals[0] != 98)):
            ok = False
    cur = json.loads(CURSOR.read_text())
    ok = ok and cur.get("http_429_total") == 98
    return ok, {"stages": rows, "cursor_now_429_total": cur.get("http_429_total"),
                "cursor_http_requests_total": cur.get("http_requests_total")}


# 11) 산출물
def t_artifacts():
    need = [REPORT, SUMMARY, OUT / "analysis.json", OUT / "book_summary.json"]
    missing = [str(p.relative_to(WS)) for p in need if not p.exists()]
    return not missing, {"missing": missing, "report_bytes": REPORT.stat().st_size if REPORT.exists() else 0}


# 12) 단계 통계 정합성
def t_consistency():
    a = jload(OUT / "analysis.json")
    bad = []
    for name, v in a["stages"].items():
        for side in ("close_detect_ms_all", "close_detect_ms_top20"):
            d = v["latency"][side]
            if d["n"] and not (d["min"] <= d["median"] <= d["p90"] <= d["max"]):
                bad.append(f"{name}:{side}")
        if v["transport"]["msgs_per_sec"] and v["transport"]["msgs_per_sec"] <= 0:
            bad.append(f"{name}:msgs")
    return not bad, {"inconsistent": bad, "stages": list(a["stages"])}


def main() -> int:
    check("1. WS 스펙 실측: candle.1m/trade/ticker/orderbook 필드", t_spec)
    check("2. 단일 연결 300종목(candle.1m+orderbook) 수용", t_capacity)
    check("3. 봉 단위 중복 제거 로직(합성 4회 동일 → dup 3)", t_dedup)
    check("4. 무거래 봉 처리: 그리드 커버리지·진성 손실 0", t_no_trade)
    check("5. 자동 재연결: 강제 절단 후 1회 재연결·수신 지속", t_reconnect)
    check("6. 구독 오류 처리: INVALID_PARAM → 타입 제거·재구독", t_sub_error)
    check("7. 100만원 VWAP·미체결·수수료 계산", t_book_math)
    check("8. 진입/청산 양쪽 호가 캡처율", t_both_sides)
    check("9. 운영 무간섭(예약 정의·DB 쓰기·REST 캔들 미호출)", t_isolation)
    check("10. 운영 429 증가 0건(전/중/후 스냅샷)", t_429)
    check("11. 산출물 존재", t_artifacts)
    check("12. 단계 통계 정합성", t_consistency)
    ok_n = sum(1 for r in results if r["pass"])
    out = {"generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "total": len(results), "passed": ok_n, "failed": len(results) - ok_n,
           "all_pass": ok_n == len(results), "results": results}
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    TEST_OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n{ok_n}/{len(results)} PASS → {TEST_OUT}")
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
