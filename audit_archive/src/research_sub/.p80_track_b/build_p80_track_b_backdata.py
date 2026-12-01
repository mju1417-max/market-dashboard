#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제80차 트랙B 백데이터 — 운영 증빙 + 원천/수신/대응 가격 대조 + 원장 재현.

읽기 전용: 예약 액션 state/p78_shadow.db(mode=ro), meta.json, runner.log, 시장 1분봉 DB(mode=ro).
쓰기: research/evaluation_summaries/gpt_80th_track_b_20261123.json 및 .p80_track_b/audit/*.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
ACTION = f"{WS}/scheduled-actions/🔬-p78-shadow-전진"
STATE = f"{ACTION}/state"
DB = f"{STATE}/p78_shadow.db"
RUNNER = f"{ACTION}/runner"
OUT = f"{WS}/research/evaluation_summaries/gpt_80th_track_b_20261123.json"
AUDIT_DIR = f"{WS}/research/.p80_track_b/audit"
KST = timezone(timedelta(hours=9))

sys.path.insert(0, RUNNER)
import p79_shadow as P          # noqa: E402


def ks(ts, with_sec=True):
    if ts is None:
        return None
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S" if with_sec else "%Y-%m-%d %H:%M")


def rocon():
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def operational(con):
    meta = json.load(open(f"{ACTION}/meta.json", encoding="utf-8"))
    reg = meta["registered_at"]
    reg_dt = datetime.fromisoformat(reg.replace("Z", "+00:00")).astimezone(KST)
    ticks = con.execute("SELECT tick_id,run_at,market,round_no,session_state,n_symbols,n_symbols_loaded,"
                        "n_bars,n_signals,n_settled,n_pending,mock_ts,errors,note,elapsed_ms "
                        "FROM ticks ORDER BY mock_ts").fetchall()
    by_round = {}
    for r in ticks:
        by_round.setdefault(r[3], {})[r[2]] = dict(
            tick_id=r[0], run_at=r[1], mock_ts=ks(r[11]), session_state=r[4], n_symbols=r[5],
            n_loaded=r[6], n_bars=r[7], n_signals=r[8], n_settled=r[9], n_pending=r[10],
            errors=r[12], note=r[13], elapsed_ms=r[14])
    rounds = []
    for rn in sorted(by_round):
        up = by_round[rn].get("UP", {})
        run_at = up.get("run_at")
        started = None
        if run_at:
            started = datetime.strptime(run_at, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
        kind = None
        if started is not None:
            pass
        rounds.append(dict(round=rn, kind=None, run_at=run_at,
                           started=started, gap_from_prev_sec=None, markets=by_round[rn]))
    for i, r in enumerate(rounds):
        if i and r["run_at"] and rounds[i - 1]["run_at"]:
            a = datetime.strptime(rounds[i - 1]["run_at"], "%Y-%m-%d %H:%M:%S")
            b = datetime.strptime(r["run_at"], "%Y-%m-%d %H:%M:%S")
            r["gap_from_prev_sec"] = int((b - a).total_seconds())
    for r in rounds:
        if r["started"] is None:
            r["kind"] = "unknown"
        elif r["started"] < reg_dt:
            r["kind"] = "manual_test"
        elif r["gap_from_prev_sec"] is not None and r["gap_from_prev_sec"] < 120:
            r["kind"] = "verification_run"       # check.sh 직접 실행 등 예약 간격을 지키지 않은 회차
        else:
            r["kind"] = "reserved"
        r.pop("started", None)
    sched = [r for r in rounds if r["kind"] == "reserved"]
    # 예약 실행 연속성: 간격이 6분 이내인 연쇄의 최대 길이
    best = run = 1
    for i in range(1, len(sched)):
        if sched[i]["gap_from_prev_sec"] is not None and sched[i]["gap_from_prev_sec"] <= 360:
            run += 1
            best = max(best, run)
        else:
            run = 1
    per_market = {}
    for mk in ("UP", "KR", "US"):
        rows = [r for r in ticks if r[2] == mk]
        ok_rows = [r for r in rows if not (r[12] or "").strip()]
        evaluated = [r for r in ok_rows if (r[7] or 0) > 0]
        per_market[mk] = dict(
            ticks=len(rows),
            last_tick_at=rows[-1][1] if rows else None,
            last_ok_at=ok_rows[-1][1] if ok_rows else None,
            last_evaluating_tick_at=evaluated[-1][1] if evaluated else None,
            last_session_state=rows[-1][4] if rows else None,
            max_symbols=max([r[5] or 0 for r in rows]) if rows else 0,
            total_bars=sum(r[7] or 0 for r in rows),
            total_signals=sum(r[8] or 0 for r in rows),
            total_settled=sum(r[9] or 0 for r in rows))
    fs = con.execute("SELECT sig_id,market,symbol,bar_start_ts,created_at,status FROM signals "
                     "ORDER BY rowid LIMIT 1").fetchone()
    fe = con.execute("SELECT s.sig_id,s.symbol,s.sim_entry_ts FROM signals s WHERE s.sim_entry_ts IS NOT NULL "
                     "ORDER BY s.sim_entry_ts LIMIT 1").fetchone()
    fx = con.execute("SELECT sig_id,exit_ts FROM exits ORDER BY settle_seq LIMIT 1").fetchone()
    return dict(
        registered_at=ks(reg_dt.timestamp()), created_at=meta.get("created_at"),
        schedule="interval 5m", meta_next_run_at=meta.get("next_run_at"),
        meta_last_started_run_at=meta.get("last_started_run_at"),
        total_rounds=len(rounds),
        manual_rounds=[r["round"] for r in rounds if r["kind"] == "manual_test"],
        verification_rounds=[r["round"] for r in rounds if r["kind"] == "verification_run"],
        reserved_rounds=[r["round"] for r in sched],
        reserved_consecutive_max=best,
        per_market=per_market,
        watch_scope=dict(UP="업비트 KRW 마켓 300종목(회차별 순환 스캔, 3시장 중 최대)",
                         KR="한국주식 (23:29 기준 CLOSED — 세션 밖, 종목 조회 0)",
                         US="미국주식 정규장 180종목(23:30 KST 개장 후 IN_SESSION)"),
        first_signal=dict(sig_id=fs[0], market=fs[1], symbol=fs[2], bar_start=ks(fs[3]),
                          created_at=fs[4], status=fs[5]) if fs else None,
        first_entry=dict(sig_id=fe[0], symbol=fe[1], sim_entry_ts=ks(fe[2])) if fe else None,
        first_exit=dict(sig_id=fx[0], exit_ts=ks(fx[1])) if fx else None,
        rounds=rounds,
        manual_vs_reserved_rule=("틱 run_at 이 meta.registered_at 이전이면 수동 시험, 등록 이후에도 직전 회차와 "
                                 "간격이 120초 미만이면 검증용 직접 실행(scheduled-action check 등), 나머지는 예약 실행"))
        # 최신 관측 시점(백데이터 생성 시점)도 함께 남긴다


def telegram(con):
    rows = con.execute("SELECT id,kind,market,sent_at,attempts FROM notified ORDER BY sent_at").fetchall()
    groups = {}
    for (i, k, m, s, a) in rows:
        if not s:
            continue
        groups.setdefault(s, []).append((i, k))
    msgs = []
    for s in sorted(groups):
        ids = groups[s]
        msgs.append(dict(sent_at=s, n_ids=len(ids),
                         n_signals=sum(1 for _, k in ids if k == "signal"),
                         n_exits=sum(1 for _, k in ids if k == "exit"),
                         n_expired=sum(1 for _, k in ids if k == "expired"),
                         ids=[i for i, _ in ids]))
    log_lines = []
    snap = f"{AUDIT_DIR}/runner_log_snapshot.txt"
    if os.path.exists(snap):
        for line in open(snap, encoding="utf-8", errors="replace"):
            if '"notify"' in line:
                try:
                    log_lines.append(json.loads(line.strip())["notify"])
                except Exception:
                    pass
    nlog = []
    try:
        nlog = con.execute("SELECT msg_id,ts,n_signals,n_exits,n_expired,api_ok,err FROM notify_log "
                           "ORDER BY rowid").fetchall()
    except sqlite3.Error:
        pass
    return dict(
        ledger_message_groups=len(msgs), ledger_messages=msgs,
        ledger_total_sent_ids=sum(m["n_ids"] for m in msgs),
        ledger_signal_ids=sum(m["n_signals"] for m in msgs),
        ledger_exit_ids=sum(m["n_exits"] for m in msgs),
        notify_log_rows=[dict(msg_id=r[0], ts=r[1], n_signals=r[2], n_exits=r[3], n_expired=r[4],
                              api_ok=r[5], err=r[6]) for r in nlog],
        log_notify_lines_last600=len(log_lines),
        log_sent_true=sum(1 for l in log_lines if l.get("sent")),
        log_sent_false=sum(1 for l in log_lines if not l.get("sent")),
        receipt_scope="api_ok=1 은 텔레그램 서버 접수 확인이며 단말 표시·수신 확인은 API 로 알 수 없음",
        log_window_note="state/runner.log 는 600줄 회전 → 22:42 이전 메시지는 원장 sent_at 으로만 재구성")


def price_audit(con):
    out = []
    sc = {r[1] for r in con.execute("PRAGMA table_info(signals)")}
    ec = {r[1] for r in con.execute("PRAGMA table_info(exits)")}
    fb_col = "s.fill_basis" if "fill_basis" in sc else "NULL"
    bnd_col = "e.boundary" if "boundary" in ec else "NULL"
    rows = con.execute(
        "SELECT s.sig_id,s.market,s.symbol,s.bar_start_ts,s.bar_confirm_ts,s.first_received_ts,"
        "s.calc_done_ts,s.sim_entry_ts,s.entry_receipt_ts,s.entry_px,s.signal_close,s.status,"
        f"{fb_col},e.reason,e.exit_ts,e.exit_px,e.hold_min,e.net_pct,e.net_after_cost,{bnd_col} "
        "FROM signals s LEFT JOIN exits e ON e.sig_id=s.sig_id "
        "WHERE s.gate='OK' ORDER BY COALESCE(e.hold_min, 1e9), s.sim_entry_ts").fetchall()
    noti = {r[0]: r[1] for r in con.execute("SELECT id,sent_at FROM notified")}
    for r in rows:
        (sig, mk, sym, bstart, bconf, rcv, cdone, ent, ent_rcp, epx, sclose, st, fb,
         reason, xts, xpx, hold, net, netc, bnd) = r
        src_bar = (int(ent) // 60) * 60 if ent else None
        out.append(dict(
            sig_id=sig, market=mk, symbol=sym, status=st,
            signal_created_bar=ks(bstart), signal_bar_confirm=ks(bconf),
            signal_received=ks(rcv), calc_done=ks(cdone),
            signal_notify_at=noti.get(sig),
            entry_price_source_bar=ks(src_bar),
            entry_receipt_ts=ks(ent_rcp), sim_entry_ts=ks(ent),
            entry_delay_sec=(int(ent) - int(cdone)) if ent else None,
            notify_to_entry_sec=(int(ent) - int(datetime.strptime(noti[sig], "%Y-%m-%d %H:%M:%S")
                                              .replace(tzinfo=KST).timestamp())) if (ent and noti.get(sig)) else None,
            signal_bar_close=sclose, entry_px=epx,
            entry_vs_bar_close_pct=(round((float(epx) / float(sclose) - 1) * 100, 4)
                                    if (epx and sclose) else None),
            exit_reason=reason, exit_ts=ks(xts), exit_px=xpx, hold_min=hold,
            net_pct=round(net, 4) if net is not None else None,
            net_after_cost_pct=round(netc, 4) if netc is not None else None,
            boundary_settle=bool(bnd),
            exit_notify_at=noti.get("exit:" + sig),
            fill_basis=fb or P.FILL_BASIS,
            fill_basis_note=P.FILL_BASIS_DOC))
    return out


def replay(con):
    """기존 확정 청산 4건을 수정 러너로 되짚어 사유·청산가가 그대로 재현되는지 확인."""
    out = []
    ec = {r[1] for r in con.execute("PRAGMA table_info(exits)")}
    bnd_col = "e.boundary" if "boundary" in ec else "NULL"
    for sig, mk, sym, ent, epx, tp, sl, xts, xpx, reason, bnd in con.execute(
            "SELECT s.sig_id,s.market,s.symbol,s.sim_entry_ts,s.entry_px,s.tp_px,s.sl_px,"
            f"e.exit_ts,e.exit_px,e.reason,{bnd_col} FROM exits e JOIN signals s ON s.sig_id=e.sig_id "
            "ORDER BY e.settle_seq"):
        store, _, _ = P.load_bundle(mk, P.MARKET_MODE[mk], int(xts), symbols=[sym], fresh=False)
        d = store.get(sym)
        if d is None:
            out.append(dict(sig_id=sig, ok=False, note="bars_unavailable"))
            continue
        sess_end = P.effective_session_end(mk, int(ent), int(xts), {})
        res = P.settle_one(d, int(ent), float(epx), float(tp), float(sl), int(xts), sess_end)
        same = (res.get("reason") == reason and abs(float(res.get("exit_px", 0)) - float(xpx)) < 1e-9)
        out.append(dict(sig_id=sig, symbol=sym, recorded_reason=reason, replayed_reason=res.get("reason"),
                        recorded_exit_px=xpx, replayed_exit_px=res.get("exit_px"),
                        recorded_exit_ts=ks(xts), replayed_exit_ts=ks(res.get("exit_ts")),
                        boundary=int(res.get("boundary", 0)), same=same))
    return out


def main():
    con = rocon()
    payload = dict(
        title="제80차 트랙B 백데이터 — Shadow 보완·재시도·운영증빙",
        generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        policy=dict(name=P.BOUNDARY_POLICY, doc=P.BOUNDARY_POLICY_DOC, fill_basis=P.FILL_BASIS,
                    fill_basis_doc=P.FILL_BASIS_DOC,
                    constants=dict(MAX_HOLD_SEC=P.MAX_HOLD_SEC, TP_PCT=P.TP_PCT, SL_PCT=P.SL_PCT,
                                   ENTRY_VALID_SEC=P.ENTRY_VALID_SEC)),
        operational=operational(con),
        telegram=telegram(con),
        price_basis_audit=price_audit(con),
        ledger_replay=replay(con),
        ledger_counts=dict(
            ticks=con.execute("SELECT COUNT(*) FROM ticks").fetchone()[0],
            signals=con.execute("SELECT COUNT(*) FROM signals").fetchone()[0],
            signals_by_status=[dict(status=r[0], n=r[1]) for r in con.execute(
                "SELECT status,COUNT(*) FROM signals GROUP BY status")],
            exits=con.execute("SELECT COUNT(*) FROM exits").fetchone()[0],
            notified=con.execute("SELECT COUNT(*) FROM notified").fetchone()[0],
            notified_queued=con.execute("SELECT COUNT(*) FROM notified WHERE sent_at IS NULL").fetchone()[0]),
    )
    con.close()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1, default=str)
    print("wrote", OUT)
    print(json.dumps({k: payload[k] for k in ("ledger_counts",)}, ensure_ascii=False, default=str))
    print("replay:", json.dumps(payload["ledger_replay"], ensure_ascii=False, default=str)[:1200])


if __name__ == "__main__":
    main()
