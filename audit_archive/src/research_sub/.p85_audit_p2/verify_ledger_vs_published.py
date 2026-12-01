#!/usr/bin/env python3
"""제85차 감사 2단계 — 공개 게시물 ↔ 3시장 전진 원장 대조(같은 스냅샷 시각).

`monitor/latest.json` 08:35 게시물(자동 회차 산출)과, 그 스냅샷 시각에 가장 가까운
전진 장부(`forward_trades_*.json`)의 `stats` 를 트랙별로 맞춘다. 지어내지 않고
차이(잔차)를 그대로 남긴다.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))

DOC = Path(sys.argv[1]) if len(sys.argv) > 1 else R / ".p85_audit_p2" / "remote_latest_0840.json"
OUT = R / "test_results" / "verify_p85_audit_ledger_20261125.json"

LEDGERS = {
    "UPBIT_GEN3": SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json",
    "UP_ZVOL_GATE": SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_zvol.json",
    "UPBIT_GEN2": SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen2.json",
    "KR_S16": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json",
    "KR_VCP": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json",
    "US_GEN16": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json",
    "US_WAVE_RANK": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json",
}
MARKET_OF = {"UPBIT_GEN3": "upbit", "UP_ZVOL_GATE": "upbit", "UPBIT_GEN2": "upbit",
             "KR_S16": "kr", "KR_VCP": "kr", "US_GEN16": "us", "US_WAVE_RANK": "us"}


def epoch(ts: str):
    try:
        return datetime.fromisoformat(ts).timestamp()
    except Exception:
        return None


def main() -> int:
    doc = json.loads(DOC.read_text(encoding="utf-8"))
    snap = doc.get("generated_at")
    snap_ep = epoch(snap)
    rows, mismatches = {}, []
    sums = {"signals": 0, "closed": 0}
    for track, path in LEDGERS.items():
        led = json.loads(path.read_text(encoding="utf-8"))
        st = led.get("stats") or {}
        pub = (doc.get("forward_tracks") or {}).get(track) or {}
        last = led.get("last_run_at")
        skew = None
        if snap_ep and epoch(last):
            skew = round(snap_ep - epoch(last), 1)
        sig_pub, clo_pub = pub.get("signals"), pub.get("closed")
        sig_led, clo_led = st.get("signals_detected"), st.get("n_closed")
        rows[track] = {
            "market": MARKET_OF[track],
            "ledger_last_run_at": last,
            "published_signals": sig_pub, "ledger_signals": sig_led,
            "published_closed": clo_pub, "ledger_closed": clo_led,
            "signal_delta": (None if sig_pub is None or sig_led is None else sig_pub - sig_led),
            "closed_delta": (None if clo_pub is None or clo_led is None else clo_pub - clo_led),
            "seconds_between_publish_and_ledger_run": skew,
            "records_kept": {"closed": len(led.get("closed") or []), "open": len(led.get("open") or []),
                             "settled_dropped_n": st.get("settled_dropped_n")},
            "entries": st.get("entries"), "no_fill": st.get("no_fill"),
            "wins": st.get("wins"), "sum_pnl_pct": st.get("sum_pnl_pct"),
        }
        if st.get("signals_detected") is not None:
            sums["signals"] += int(st["signals_detected"])
        if st.get("n_closed") is not None:
            sums["closed"] += int(st["n_closed"])
        if rows[track]["signal_delta"] or rows[track]["closed_delta"]:
            mismatches.append(track)

    totals = doc.get("totals") or {}
    per_market = {}
    for mk in ("upbit", "kr", "us"):
        m = (doc.get("markets") or {}).get(mk) or {}
        per_market[mk] = {"forward_signals_observed": m.get("forward_signals_observed"),
                          "forward_closed": m.get("forward_closed"),
                          "research_updated_at": m.get("research_updated_at")}
    out = {
        "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "published_document": {"path": "monitor/latest.json", "generated_at": snap,
                               "bytes_local_copy": DOC.stat().st_size,
                               "audit_published_at": ((doc.get("audit") or {}).get("published_at"))},
        "published_totals": {"forward_tracks_signals_sum": totals.get("forward_tracks_signals_sum"),
                             "forward_tracks_closed_sum": totals.get("forward_tracks_closed_sum"),
                             "forward_signals_observed": totals.get("forward_signals_observed"),
                             "forward_closed": totals.get("forward_closed"),
                             "forward_research_consistent": totals.get("forward_research_consistent"),
                             "forward_totals_exact_match": totals.get("forward_totals_exact_match"),
                             "consistency_mode": totals.get("consistency_mode"),
                             "forward_research_delta": totals.get("forward_research_delta"),
                             "research_snapshot_generated_at": totals.get("research_snapshot_generated_at")},
        "ledger_sum": sums,
        "tracks": rows,
        "tracks_with_delta": mismatches,
        "per_market_in_document": per_market,
        "verdict": {
            "tracks_residual_zero": len(mismatches) == 0,
            "totals_tracks_match_ledger": (
                totals.get("forward_tracks_signals_sum") == sums["signals"]
                and totals.get("forward_tracks_closed_sum") == sums["closed"]),
            "note": ("tracks(실시간 장부) 는 게시 시점에 원장 파일에서 직접 읽는다 → 잔차 0 기대. "
                     "markets.*/totals.forward_signals_observed 는 연구 문서 캐시(최대 15분 TTL)라 "
                     "장부와 다를 수 있고, 그 차이는 문서의 consistency_mode 로 표시된다."),
        },
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({"ledger_sum": sums, "tracks_with_delta": mismatches,
                      "verdict": out["verdict"]}, ensure_ascii=False, indent=1))
    for t, r in rows.items():
        print(t, "pub", r["published_signals"], "/", r["published_closed"],
              "led", r["ledger_signals"], "/", r["ledger_closed"], "Δ", r["signal_delta"], r["closed_delta"],
              "skew", r["seconds_between_publish_and_ledger_run"])
    print("saved:", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
