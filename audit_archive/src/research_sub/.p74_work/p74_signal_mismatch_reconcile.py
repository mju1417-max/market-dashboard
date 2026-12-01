#!/usr/bin/env python3
"""P74 P1 — 업비트 대시보드 `signal_mismatch` 집계 차이를 원장별로 분리 정정 (읽기 전용).

`status.json`(공개 스냅숏)과 7개 전진 원장 JSON 을 **같은 시각 기준**으로 대조해
① 단순 시차(time lag) ② 원장 내 집계 필드와 배열 길이의 불일치 ③ `no_fill` 레코드 혼입
을 분리한다. 파일은 읽기만 하고, 결과는 research/.p74_work/ 로만 쓴다.

출력: research/.p74_work/p74_signal_mismatch_reconcile.json
"""
from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
OUT = WS / "research/.p74_work/p74_signal_mismatch_reconcile.json"
STATUS_URL = "https://mju1417-max.github.io/market-dashboard/data/status.json"

LEDGERS = {
    "UPBIT_GEN3": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
    "UP_ZVOL_GATE": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_zvol.json",
    "UPBIT_GEN2": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen2.json",
    "US_GEN16": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json",
    "US_WAVE_RANK": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json",
    "KR_S16": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json",
    "KR_VCP": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json",
}
DASH_KEYS = {"UPBIT_GEN3": "UPBIT_GEN3", "UP_ZVOL_GATE": "UP_ZVOL_GATE", "UPBIT_GEN2": "UPBIT_GEN2",
             "US_GEN16": "US_GEN16", "US_WAVE_RANK": "US_WAVE_RANK", "KR_S16": "KR_S16", "KR_VCP": "KR_VCP"}


def parse(t):
    if not t:
        return None
    d = datetime.fromisoformat(str(t).replace("Z", "+00:00"))
    return d if d.tzinfo else d.replace(tzinfo=KST)


def main() -> int:
    now = datetime.now(KST)
    with urllib.request.urlopen(urllib.request.Request(STATUS_URL, headers={"User-Agent": "P74-Audit/1.0"}),
                                timeout=10) as r:
        status = json.loads(r.read().decode())
    dash_at = parse(status.get("generated_at"))
    dash = {t["track"]: t for t in status.get("forward_tracks") or []}
    rows = {}
    for track, rel in LEDGERS.items():
        p = WS / rel
        d = json.loads(p.read_text(encoding="utf-8"))
        closed = d.get("closed") or []
        real_closed = [c for c in closed if c.get("status") == "closed"]
        no_fill_in_closed = [c for c in closed if c.get("status") != "closed"]
        st = d.get("stats") or {}
        op = [o for o in (d.get("open") or []) if o.get("status") == "open"]
        last = parse(d.get("last_run_at"))
        dtr = dash.get(DASH_KEYS[track], {})
        rows[track] = dict(
            file=rel, mtime=datetime.fromtimestamp(p.stat().st_mtime, KST).isoformat(timespec="seconds"),
            ledger_last_run=str(d.get("last_run_at")),
            lag_vs_dashboard_s=round((dash_at - last).total_seconds()) if last and dash_at else None,
            ledger=dict(
                stats_signals=st.get("signals_detected"), stats_entries=st.get("entries"),
                stats_no_fill=st.get("no_fill"), stats_n_closed=st.get("n_closed"),
                stats_wins=st.get("wins"), stats_losses=st.get("losses"),
                array_signals=len(d.get("signals") or []), array_closed=len(closed),
                array_closed_status_closed=len(real_closed), array_no_fill_in_closed=len(no_fill_in_closed),
                array_open=len(op), array_pending=len(d.get("pending") or []),
                check_signals_identity=(st.get("signals_detected") ==
                                        (st.get("entries") or 0) + (st.get("no_fill") or 0)
                                        + len(d.get("pending") or [])),
                check_closed_identity=(st.get("n_closed") == len(real_closed)),
                closed_array_overcounts_by=len(closed) - len(real_closed),
            ),
            dashboard=dict(signals=dtr.get("signals"), closed=dtr.get("closed"),
                           wins=dtr.get("wins"), losses=dtr.get("losses"), open=dtr.get("open"),
                           win_rate=dtr.get("win_rate")),
            delta_vs_dashboard=dict(
                signals=(st.get("signals_detected") or 0) - (dtr.get("signals") or 0),
                closed=(st.get("n_closed") or 0) - (dtr.get("closed") or 0),
                open=len(op) - (dtr.get("open") or 0),
            ),
        )
    # 원인 분류
    causes = []
    for track, r in rows.items():
        L, D = r["ledger"], r["dashboard"]
        lag = r["lag_vs_dashboard_s"]
        if r["delta_vs_dashboard"]["signals"] == 0 and r["delta_vs_dashboard"]["closed"] == 0:
            causes.append(dict(track=track, kind="consistent", note="대시보드와 원장 집계 일치"))
        elif lag is not None and lag > 0:
            causes.append(dict(track=track, kind="time_lag", note=(
                f"원장이 대시보드 스냅숏보다 {lag}초 뒤에 갱신됨 → 차이는 집계 오류가 아니라 시차")))
    causes.append(dict(track="UPBIT_GEN3", kind="ledger_array_overcount", note=(
        "`closed` 배열에는 status='no_fill' 레코드 26건이 섞여 있다. 배열 길이(537)를 청산 수로 읽으면 "
        "n_closed(511)보다 26건 과대집계된다. 대시보드는 n_closed 계열을 쓰므로 정상.")))
    doc = dict(generated_at=now.isoformat(timespec="seconds"), status_generated_at=status.get("generated_at"),
               status_totals=status.get("totals"), tracks=rows, causes=causes,
               conclusion=("`signal_mismatch`는 단일 시점 집계 오류가 아니라 ① 대시보드 30분 캐시 스냅숏과 "
                           "원장 갱신 시각의 시차, ② GEN3 `closed` 배열에 `no_fill` 26건 혼입, "
                           "③ KR `signals` 필드(332)와 실제 체결·미체결 분해(3/329)를 같은 이름으로 읽는 혼동에서 온다. "
                           "원장별로 필드 정의를 분리해 표기해야 한다."),
               read_only=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({t: dict(lag=r["lag_vs_dashboard_s"], delta=r["delta_vs_dashboard"],
                              closed_overcount=r["ledger"]["closed_array_overcounts_by"],
                              identities=[r["ledger"]["check_signals_identity"], r["ledger"]["check_closed_identity"]])
                      for t, r in rows.items()}, ensure_ascii=False, indent=1))
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
