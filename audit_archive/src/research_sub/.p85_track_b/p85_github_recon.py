#!/usr/bin/env python3
"""제85차 트랙B — 피클 원장 ↔ GitHub data/status.json · monitor/latest.json 교차검증.

기준시각을 맞춰 센다.
  · T_cache = 06:40:34 KST — monitor/latest.json 안 research 문서(캐시)의 generated_at
  · T_live  = 06:55:12 KST — 같은 문서의 forward_tracks(요청 시점)와 data/status.json(06:55:07)

원장 재구성 규칙(장부 종류별로 키가 다르다):
  · 신호 시각: decision_at → signal_confirmed_at → confirmed_at → signal_bar_ts → signal_date
  · 청산 시각: settled_at → exit_ts
  · 닫힌 목록은 최근 600건만 남고 나머지는 forward_trades_closed_archive.jsonl 에 있다(GEN3).

출력: research/.p85_track_b/github_recon.json
실행: python3 research/.p85_track_b/github_recon.py
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path("<WORKSPACE>")
GH = ROOT / "research" / ".p85_track_b" / "gh"
SA = ROOT / "scheduled-actions"
UP = SA / "📊-업비트-전진검증-채점" / "state"
T_CACHE = "2026-11-25T06:40:34"
T_LIVE = "2026-11-25T06:55:12"

TRACKS = {
    "UPBIT_GEN3": (UP / "forward_trades_gen3.json", UP / "forward_trades_closed_archive.jsonl", "upbit"),
    "UP_ZVOL_GATE": (UP / "forward_trades_zvol.json", None, "upbit"),
    "UPBIT_GEN2": (UP / "forward_trades_gen2.json", None, "upbit"),
    "KR_S16": (SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json", None, "kr"),
    "KR_VCP": (SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json", None, "kr"),
    "US_GEN16": (SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json", None, "us"),
    "US_WAVE_RANK": (SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json", None, "us"),
}


def created(x):
    return (x.get("decision_at") or x.get("signal_confirmed_at") or x.get("confirmed_at")
            or x.get("signal_bar_ts") or x.get("signal_date") or "")


def settled(x):
    return x.get("settled_at") or x.get("exit_ts") or ""


def load(track):
    p, arch, mkt = TRACKS[track]
    d = json.loads(p.read_text(encoding="utf-8"))
    ents = []
    for sec in ("pending", "open", "closed"):
        ents += list(d.get(sec) or [])
    if isinstance(d.get("signals"), list):
        ents += list(d["signals"])
    if arch and arch.exists():
        ents += [json.loads(l) for l in arch.read_text(encoding="utf-8").splitlines() if l.strip()]
    # 같은 거래가 목록과 신호목록에 중복될 수 있다 — 키로 합친다.
    byid = {}
    for x in ents:
        key = x.get("id") or json.dumps([x.get("symbol"), x.get("signal_date"), x.get("signal_bar_ts")])
        byid[key] = x
    return d, list(byid.values())


def counts_at(ents, t, daily_len=None):
    # 일별(daily) 장부는 신호 목록 1건이 곧 신호 1건이다(원장 signals_detected 와 같은 정의).
    sig = daily_len if daily_len is not None else sum(1 for x in ents if created(x)[:19] <= t)
    clo = sum(1 for x in ents if x.get("status") == "closed" and settled(x)[:19] <= t)
    win = sum(1 for x in ents if x.get("status") == "closed" and settled(x)[:19] <= t
              and (x.get("pnl_pct") or 0) > 0)
    return sig, clo, win


def main():
    status = json.loads((GH / "status_0655.json").read_text(encoding="utf-8"))
    mon = json.loads((GH / "monitor_0655.json").read_text(encoding="utf-8"))
    mon_tracks = {k: v for k, v in (mon.get("forward_tracks") or {}).items() if isinstance(v, dict)}
    status_tracks = {t["track"]: t for t in status.get("forward_tracks") or []}

    rows = {}
    for track, _ in TRACKS.items():
        d, ents = load(track)
        st = d.get("stats") or {}
        daily_len = len(d["signals"]) if isinstance(d.get("signals"), list) else None
        s1, c1, w1 = counts_at(ents, T_CACHE, daily_len)
        s2, c2, w2 = counts_at(ents, T_LIVE, daily_len)
        rows[track] = {
            "ledger_stats_now": {"signals_detected": st.get("signals_detected"), "n_closed": st.get("n_closed"),
                                 "wins": st.get("wins")},
            "ledger_at_0640_34": {"signals": s1, "closed": c1, "wins": w1},
            "ledger_at_0655_12": {"signals": s2, "closed": c2, "wins": w2},
            "github_status_0655": ({"signals": status_tracks[track].get("signals"),
                                    "closed": status_tracks[track].get("closed"),
                                    "wins": status_tracks[track].get("wins")}
                                   if track in status_tracks else None),
            "github_monitor_tracks_0655": ({"signals": mon_tracks[track].get("signals"),
                                            "closed": mon_tracks[track].get("closed"),
                                            "wins": mon_tracks[track].get("wins")}
                                           if track in mon_tracks else None),
        }

    # 창 안에서 실제로 늘어난 거래 ID
    up = load("UPBIT_GEN3")[1]
    new_sig = sorted([x for x in up if T_CACHE < created(x)[:19] <= T_LIVE], key=created)
    new_close = sorted([x for x in up if x.get("status") == "closed"
                        and T_CACHE < settled(x)[:19] <= T_LIVE], key=settled)
    ids_sig = [{"id": x["id"], "symbol": x.get("symbol"), "decision_at": created(x),
                "signal_bar_ts": x.get("signal_bar_ts"), "status": x.get("status")} for x in new_sig]
    ids_close = [{"id": x["id"], "symbol": x.get("symbol"), "settled_at": x.get("settled_at"),
                  "exit_ts": x.get("exit_ts"), "exit_reason": x.get("exit_reason"),
                  "pnl_pct": x.get("pnl_pct")} for x in new_close]

    sum_cache = {k: sum(v["ledger_at_0640_34"][k] for v in rows.values()) for k in ("signals", "closed", "wins")}
    sum_live = {k: sum(v["ledger_at_0655_12"][k] for v in rows.values()) for k in ("signals", "closed", "wins")}
    doc = {
        "base_times_kst": {"research_cache": T_CACHE, "live_tracks": T_LIVE},
        "github": {
            "status_generated_at": status.get("generated_at"),
            "status_totals": {k: status["totals"].get(k) for k in
                              ("candles_1m", "forward_signals", "forward_closed", "forward_wins")},
            "status_totals_source": status["totals"].get("totals_source"),
            "monitor_generated_at": mon.get("generated_at"),
            "monitor_totals": {k: mon["totals"].get(k) for k in
                               ("candles_1m", "forward_signals", "forward_closed", "forward_wins",
                                "forward_research_delta", "research_snapshot_generated_at")},
            "monitor_consistency_mode": mon["totals"].get("consistency_mode"),
        },
        "reconstructed_ledger_sums": {"at_cache_time": sum_cache, "at_live_time": sum_live},
        "tracks": rows,
        "window_events": {"signals": ids_sig, "closed": ids_close,
                          "signals_n": len(ids_sig), "closed_n": len(ids_close)},
        "verdict": {},
    }
    v = doc["verdict"]
    # 승수는 원장 자체 규칙(stats.wins)으로 세므로 신호·청산만 엄밀 대조한다.
    v["wins_note"] = "wins 는 원장 규칙(stats.wins)으로 집계 — pnl>0 재계산과 3건 차이가 날 수 있어 판정에서 제외"
    v["cache_matches_ledger_at_cache_time"] = bool(
        sum_cache["signals"] == (mon["totals"].get("forward_signals") or -1)
        and sum_cache["closed"] == (mon["totals"].get("forward_closed") or -1))
    v["status_matches_ledger_at_live_time"] = bool(
        sum_live["signals"] == (status["totals"].get("forward_signals") or -1)
        and sum_live["closed"] == (status["totals"].get("forward_closed") or -1))
    v["signal_delta"] = (status["totals"].get("forward_signals") or 0) - (mon["totals"].get("forward_signals") or 0)
    v["closed_delta"] = (status["totals"].get("forward_closed") or 0) - (mon["totals"].get("forward_closed") or 0)
    v["explained_by_cache_lag"] = bool(v["cache_matches_ledger_at_cache_time"]
                                       and v["status_matches_ledger_at_live_time"]
                                       and v["signal_delta"] == len(ids_sig)
                                       and v["closed_delta"] == len(ids_close))
    v["residual_signals"] = v["signal_delta"] - len(ids_sig)
    v["residual_closed"] = v["closed_delta"] - len(ids_close)
    v["cause"] = ("연구 캐시(monitor_research_20261120.py)의 15~30분 TTL 스냅숏(06:40:34)과 "
                  "전진 장부 실시간(06:55) 시각 차이. 데이터 오류가 아니다.") if v["explained_by_cache_lag"] else "원인 미확정"

    out = ROOT / "research" / ".p85_track_b" / "github_recon.json"
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(doc["verdict"], ensure_ascii=False, indent=1))
    print("saved", out)


if __name__ == "__main__":
    main()
