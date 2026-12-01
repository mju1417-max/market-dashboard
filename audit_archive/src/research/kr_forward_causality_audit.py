#!/usr/bin/env python3
"""research/kr_forward_causality_audit.py — KR_S16·KR_VCP 소급 체결의 인과성 감사·분리.

제30차 P0-A 작업 3.
  · 각 체결에 대해 `first_data_available_at`(그 신호의 입력 데이터가 실제로 공표된 시각),
    `first_decision_at`(트랙이 그 신호를 처음 인지한 시각), 실제 스캔 시각, 신호 봉 시각,
    체결 규칙 시각을 나란히 기록한다.
  · 체결 시각 이전에 시스템이 신호를 실제로 인지했다는 증거가 없으면 그 체결을
    `forward/live_paper` 성과에서 빼고 `recovery_backfill/replay` 버킷으로 옮긴다(삭제하지 않는다).
  · 트랙 시작 시점의 기존 보유(빙그레·바디텍메드·가비아)는 `origin_backdated` 로 표시해
    사후 재구성 진입과 구분한다(같은 시각 비교를 그대로 남긴다 — 숨기지 않는다).

사용
  python3 research/kr_forward_causality_audit.py            # 감사만(리포트 파일)
  python3 research/kr_forward_causality_audit.py --apply     # 장부 분리까지 적용
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
STATE = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RES))
import krx_calendar                                     # noqa: E402

TRACKS = {
    "KR_S16": dict(state=STATE / "forward_trades_kr_s16.json", db=STATE / "kr_s16_data.db",
                   fill_time="15:30", origin_signal_date="2026-11-17"),
    "KR_VCP": dict(state=STATE / "forward_trades_kr_vcp.json", db=STATE / "kr_vcp_data.db",
                   fill_time="09:00", origin_signal_date=None),
}


def now():
    return datetime.now(KST)


def load(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


def save_atomic(p, obj):
    p = Path(p)
    tmp = p.with_name(p.name + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)


def close_confirmed_at(signal_date):
    """일봉 종가가 확정되는 시각 — 장 마감(15:30) + 정산(16분) = 15:46 KST."""
    return signal_date + "T15:46:00+09:00"


def supply_available_at(signal_date):
    """수급(외인 순매수) 보수 가정 — 다음 거래일 09:00 KST(그 전에는 공표 증거가 없다)."""
    try:
        return krx_calendar.next_trading_day(signal_date) + "T09:00:00+09:00"
    except Exception:
        return signal_date + "T23:59:00+09:00"


def audit_track(name, cfg, apply=False):
    st_path = Path(cfg["state"])
    if not st_path.exists():
        return dict(track=name, error="state 없음")
    state = load(st_path)
    sigs = {(s.get("id") or "%s-%s" % (s.get("symbol"), s.get("signal_date"))): s
            for s in (state.get("signals") or [])}
    rows, replay = [], []
    for t in list(state.get("open") or []):
        key = t.get("id") or "%s-%s" % (t.get("symbol"), t.get("entry_date"))
        sig = sigs.get("%s-%s" % (t.get("symbol"), t.get("signal_date"))) or {}
        signal_date = t.get("signal_date")
        first_data = close_confirmed_at(signal_date)
        if "S16" in name:
            first_data = max(first_data, sig.get("supply_first_available_at") or supply_available_at(signal_date))
        first_decision = sig.get("created_at") or t.get("created_at")
        fill_at = "%sT%s:00+09:00" % (t.get("entry_date"), cfg["fill_time"])
        recognised = bool(first_decision) and str(first_decision) <= fill_at
        row = dict(
            trade_id=t.get("id"), symbol=t.get("symbol"), name=t.get("name"),
            signal_date=signal_date, entry_date=t.get("entry_date"), entry_price=t.get("entry_price"),
            signal_bar_at="%s 15:30 KST" % signal_date,
            first_data_available_at=first_data,
            first_decision_at=first_decision or "증거 없음",
            scan_at=(sig.get("created_at") or "증거 없음"),
            fill_rule_at=fill_at, latency_decision_to_fill_h=(
                round((datetime.fromisoformat(fill_at) - datetime.fromisoformat(str(first_decision))
                       ).total_seconds() / 3600.0, 1) if first_decision else None),
            late_fill_days=t.get("late_fill_days"),
            recognised_before_fill=recognised,
            verdict=("forward" if recognised else
                     ("origin_backdated" if signal_date == cfg.get("origin_signal_date") else "recovery_backfill")),
            evidence=("신호 기록 created_at=%s < 체결 %s" % (first_decision, fill_at) if recognised else
                      ("트랙 시작(%s) 때 만든 초기 보유 — 체결가(%s)는 시작 전 종가" %
                       (state.get("forward_started_at"), fill_at) if signal_date == cfg.get("origin_signal_date")
                       else "신호를 %s 에 처음 기록 — 체결 시각(%s)보다 늦다" % (first_decision, fill_at))))
        rows.append(row)
        if row["verdict"] == "recovery_backfill":
            replay.append(row)

    out = dict(track=name, state=str(st_path), at=now().isoformat(timespec="seconds"),
               forward_started_at=state.get("forward_started_at") or state.get("forward_started_date"),
               run_count=state.get("run_count"), rows=rows, replay=[r["trade_id"] for r in replay])
    if replay and apply:
        backup_dir = STATE / "archive"
        backup_dir.mkdir(exist_ok=True)
        bak = backup_dir / ("%s_pre_causality_%s.json" % (name.lower(), now().strftime("%Y%m%d_%H%M%S")))
        shutil.copy2(st_path, bak)
        out["backup"] = str(bak)
        state.setdefault("recovery_backfill", [])
        moved = []
        keep = []
        for t in state.get("open") or []:
            rid = t.get("id") or "%s-%s" % (t.get("symbol"), t.get("entry_date"))
            rec = next((r for r in replay if r["trade_id"] == rid), None)
            if not rec:
                keep.append(t)
                continue
            t2 = dict(t)
            t2.update(bucket="recovery_backfill", excluded_from_forward=True,
                      replay_reason="fill_before_first_decision", causality=rec,
                      moved_at=now().isoformat(timespec="seconds"))
            state["recovery_backfill"].append(t2)
            moved.append(rid)
            for s in state.get("signals") or []:
                if s.get("symbol") == t.get("symbol") and s.get("signal_date") == t.get("signal_date") \
                        and s.get("status") == "entered":
                    s["status"] = "recovery_backfill"
                    s["bucket"] = "recovery_backfill"
        state["open"] = keep
        # 기존 보유는 라벨만 남긴다(값·진입일은 바꾸지 않는다)
        for r in rows:
            if r["verdict"] == "origin_backdated":
                for t in state["open"]:
                    if (t.get("id") or "") == (r["trade_id"] or ""):
                        t["bucket"] = "forward_origin_backdated"
                        t["causality"] = r
        # 통계·자본곡선 재계산
        try:
            if name == "KR_S16":
                import forward_tracker_kr_s16 as trk
                conn = trk.connect(cfg["db"], rw=True)
                try:
                    trk.ensure_supply_columns(conn)
                    days = trk.trading_days(conn)
                    T = days[-1] if days else None
                    trk.rebuild_equity(conn, state, days, state.get("equity_start") or (state.get("signal_dates") or [None])[0], T)
                    trk.summarize(conn, state, days, T)
                finally:
                    conn.close()
            else:
                import forward_tracker_kr_vcp as trk
                conn = trk.db_open(cfg["db"])
                try:
                    days = trk.trading_dates(conn)
                    trk.recompute_stats(state, days[-1] if days else None)
                finally:
                    conn.close()
        except Exception as exc:
            out["stats_error"] = "%s: %s" % (type(exc).__name__, exc)
        state.setdefault("causality_audit", []).append(
            dict(at=now().isoformat(timespec="seconds"), moved=moved,
                 rule="체결 시각 이전 인지 증거 없음 → recovery_backfill"))
        save_atomic(st_path, state)
        out["applied"] = dict(moved=moved, open=len(state.get("open") or []),
                              recovery=len(state.get("recovery_backfill") or []),
                              stats=state.get("stats"))
    return out


def md_table(results):
    lines = ["| 트랙 | 종목 | 신호일 | 신호봉 | 데이터 공표 | 첫 인지 | 체결 규칙 | 판정 |",
             "|---|---|---|---|---|---|---|---|"]
    for r in results:
        for row in r.get("rows", []):
            lines.append("| %s | %s(%s) | %s | %s | %s | %s | %s | **%s** |" % (
                r["track"], row["name"], row["symbol"], row["signal_date"], row["signal_bar_at"],
                row["first_data_available_at"], row["first_decision_at"], row["fill_rule_at"],
                row["verdict"]))
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json-out", default=str(RES / "reports" / "kr_forward_causality_20261120.json"))
    a = ap.parse_args()
    results = [audit_track(name, cfg, apply=a.apply) for name, cfg in TRACKS.items()]
    md = md_table(results)
    payload = dict(ok=True, at=now().isoformat(timespec="seconds"), applied=a.apply,
                   tracks=results, table_md=md)
    Path(a.json_out).write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    print(md)
    print()
    for r in results:
        print("%s: 체결 %d건 · replay %d건 · %s" % (
            r["track"], len(r.get("rows") or []), len(r.get("replay") or []),
            ("적용: open %s / recovery %s" % (r["applied"]["open"], r["applied"]["recovery"]))
            if r.get("applied") else "감사만"))
    print("→ %s" % a.json_out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
