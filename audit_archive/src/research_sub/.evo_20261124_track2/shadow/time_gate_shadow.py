#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C — UP 진입 시간대 게이트 **실시간 5분 비거래 Shadow** 파이프라인.

동결 규칙 v1(`tg_engine.RULE`) — 과거 재생(`replay_up_gate.py`)과 **같은 함수**를 쓴다.
  A팔 = 기존 정책 / B팔 = 매일 KST 09:00:00 이상 ~ 13:00:00 미만 진입 배제
  게이트 기준 = entry_gate_ts = 실제 진입이 가능한 첫 1분봉 시작 시각
  두 팔 독립: 3슬롯 · 현금 100 · 종목별 30분 쿨다운 · 신호 중복 방지 · 120분 만기 · 왕복 0.20%

경계
  · 신호는 **기존 GEN3 전진 원장**(`📊-업비트-전진검증-채점/state/forward_trades_gen3.json`)을
    읽기 전용으로 읽는다 → 두 팔이 정말 **같은 신호 스트림**을 쓴다(신호 생성 코드 중복 없음).
  · 1분봉 DB도 읽기 전용(mode=ro + PRAGMA query_only). 쓰기는 자기 state/ 안에서만.
  · 실주문·실거래·예산·동결 전략 수정 0. 알림 문구는 항상 `전진검증 중 · 비거래`.

CLI
  tick   --state DIR [--source PATH] [--db PATH] [--dry-run] [--no-alert] [--now EPOCH]
  status --state DIR
  selftest
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tg_engine as E  # noqa: E402

WS = "<WORKSPACE>"
SRC_DEFAULT = f"{WS}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
DB_DEFAULT = f"{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = 9 * 3600
OBSERVE_GRACE = 900          # 체결 관측 유예(초). 체결가는 여전히 decision+300 이내 봉만 쓴다.
SOURCE_STALE_SEC = 1500      # GEN3 원장이 이보다 오래되면 원천 이상(경보)
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS accounts(arm TEXT PRIMARY KEY, cash REAL, e0 REAL, updated_at INTEGER);
CREATE TABLE IF NOT EXISTS signals(id TEXT PRIMARY KEY, symbol TEXT, signal_ts INTEGER,
    decision_epoch INTEGER, gate_ts INTEGER, gate_allow INTEGER, src_id TEXT, seen_at INTEGER);
CREATE TABLE IF NOT EXISTS orders(arm TEXT, signal_id TEXT, symbol TEXT, state TEXT,
    notional REAL, qty REAL, entry_ts INTEGER, entry_px REAL, exit_due INTEGER, exit_ts INTEGER,
    exit_px REAL, net REAL, reason TEXT, created_at INTEGER, settled_at INTEGER, fail_reason TEXT,
    notice_msg_id INTEGER, PRIMARY KEY(arm, signal_id));
CREATE TABLE IF NOT EXISTS blocks(signal_id TEXT PRIMARY KEY, symbol TEXT, gate_ts INTEGER,
    cf_entry_ts INTEGER, cf_entry_px REAL, cf_exit_ts INTEGER, cf_exit_px REAL, cf_net REAL,
    measured_at INTEGER);
CREATE TABLE IF NOT EXISTS ticks(tick_id TEXT PRIMARY KEY, run_at INTEGER, n_new INTEGER,
    n_fill_a INTEGER, n_fill_b INTEGER, n_settled INTEGER, n_blocked INTEGER, n_pending INTEGER,
    n_expired INTEGER, source_age_sec INTEGER, equity_a REAL, equity_b REAL, notes TEXT);
CREATE TABLE IF NOT EXISTS notify(id TEXT PRIMARY KEY, kind TEXT, body TEXT, created_at INTEGER,
    sent_at INTEGER, chat_id TEXT, message_id INTEGER, api_ok INTEGER, err TEXT, ids TEXT);
"""


# ── 유틸 ────────────────────────────────────────────────────────────────────
def kst_str(epoch):
    import datetime
    return datetime.datetime.fromtimestamp(int(epoch), datetime.timezone(datetime.timedelta(seconds=KST))).strftime("%Y-%m-%dT%H:%M:%S")


def parse_kst(text):
    if not text:
        return None
    import datetime
    try:
        return int(datetime.datetime.fromisoformat(str(text)).replace(
            tzinfo=datetime.timezone(datetime.timedelta(seconds=KST))).timestamp())
    except Exception:
        return None


def open_db(state_dir):
    os.makedirs(state_dir, exist_ok=True)
    con = sqlite3.connect(os.path.join(state_dir, "time_gate_shadow.db"), timeout=20)
    con.executescript(SCHEMA)
    for arm in ("A", "B"):
        con.execute("INSERT OR IGNORE INTO accounts(arm, cash, e0, updated_at) VALUES(?,?,?,?)",
                    (arm, E.RULE["equity0"], E.RULE["equity0"], 0))
    con.commit()
    return con


def meta_get(con, key, default=None):
    r = con.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return r[0] if r else default


def meta_set(con, key, value):
    con.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?,?)", (key, str(value)))


def ro_connect(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    return con


def bars_window(con, symbol, t_from, t_to):
    """[t_from, t_to] 구간의 관측봉 (ts, o, h, l, c, volume). ts_utc TEXT → epoch."""
    # ts_utc 는 'YYYY-MM-DDTHH:MM:SS'(UTC) 텍스트 — 같은 형식으로 비교해야 인덱스를 쓴다
    a = kst_to_utc_text(t_from)
    b = kst_to_utc_text(t_to)
    rows = con.execute(
        "SELECT CAST(strftime('%s', ts_utc) AS INTEGER) ts, open, high, low, close, volume "
        "FROM candles_1m WHERE market=? AND ts_utc >= ? AND ts_utc <= ? ORDER BY ts_utc",
        (symbol, a, b)).fetchall()
    if not rows:
        return None
    return np.array([[r[0], r[1], r[2], r[3], r[4], r[5]] for r in rows], float)


def kst_to_utc_text(epoch):
    import datetime
    return datetime.datetime.fromtimestamp(int(epoch), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def source_signals(doc):
    out = []
    for k in ("closed", "open", "pending"):
        for t in doc.get(k) or []:
            if t.get("decision_epoch") and t.get("symbol"):
                out.append(t)
    return out


# ── 정산 ────────────────────────────────────────────────────────────────────
def settle(con, db, now, out):
    rows = con.execute(
        "SELECT arm, signal_id, symbol, notional, entry_ts, entry_px, exit_due FROM orders "
        "WHERE state='OPEN' AND exit_due <= ?", (now,)).fetchall()
    for arm, sid, sym, notional, e_ts, e_px, due in rows:
        b = bars_window(db, sym, e_ts, due)
        exit_ts = exit_px = None
        if b is not None:
            cand = b[b[:, 0] <= due]
            if cand.size:
                exit_ts, exit_px = int(cand[-1, 0]), float(cand[-1, 4])
        if exit_px is None:
            if now < due + 3600:
                continue                      # 자료 말단 — 다음 회차 재시도
            con.execute("UPDATE orders SET state='NO_PRICE', settled_at=?, fail_reason=? "
                        "WHERE arm=? AND signal_id=?",
                        (now, "만기 후 60분 내 관측봉 없음", arm, sid))
            out["no_price"].append((arm, sid))
            continue
        net = E.net_pnl_pct(e_px, exit_px)
        con.execute("UPDATE orders SET state='CLOSED', exit_ts=?, exit_px=?, net=?, settled_at=?, "
                    "reason=? WHERE arm=? AND signal_id=?",
                    (exit_ts, exit_px, round(net, 4), now,
                     "120분 만기" if due - exit_ts <= 300 else "120분 만기(데이터 공백 %dm)" % ((due - exit_ts) // 60),
                     arm, sid))
        con.execute("UPDATE accounts SET cash = cash + ?, updated_at=? WHERE arm=?",
                    (notional * (1.0 + net / 100.0), now, arm))
        out["settled"].append(dict(arm=arm, signal_id=sid, symbol=sym, net=round(net, 4),
                                   exit_ts=exit_ts, exit_px=exit_px))


def measure_blocks(con, db, now):
    """차단 신호의 대조 결과(놓친 이익/피한 손실)를 사후 측정."""
    rows = con.execute("SELECT signal_id, symbol, gate_ts FROM blocks WHERE cf_net IS NULL").fetchall()
    n = 0
    for sid, sym, gts in rows:
        if now < gts + E.RULE["hold_sec"] + 60:
            continue
        b = bars_window(db, sym, gts, gts + E.RULE["hold_sec"] + 1800)
        if b is None:
            continue
        ts, o, c = b[:, 0], b[:, 1], b[:, 4]
        entry_ts, entry_px, _ = E.fill_from_bars(ts, o, c, gts)
        if entry_ts is None:
            con.execute("UPDATE blocks SET cf_net=0.0, measured_at=? WHERE signal_id=?", (now, sid))
            continue
        ex_ts, ex_px, _ = E.exit_from_bars(ts, c, entry_ts)
        if ex_px is None:
            continue
        net = E.net_pnl_pct(entry_px, ex_px)
        con.execute("UPDATE blocks SET cf_entry_ts=?, cf_entry_px=?, cf_exit_ts=?, cf_exit_px=?, "
                    "cf_net=?, measured_at=? WHERE signal_id=?",
                    (entry_ts, entry_px, ex_ts, ex_px, round(net, 4), now, sid))
        n += 1
    return n


# ── 신호 처리 ───────────────────────────────────────────────────────────────
def arm_state(con, arm):
    cash = con.execute("SELECT cash FROM accounts WHERE arm=?", (arm,)).fetchone()[0]
    open_pos = con.execute("SELECT symbol, entry_ts, exit_due, notional FROM orders "
                           "WHERE arm=? AND state='OPEN'", (arm,)).fetchall()
    return cash, open_pos


def try_enter(con, db, arm, sid, sym, decision, gate_ts, now, out):
    """한 팔에서 신호 1건의 체결 시도. 반환: 'OPEN'|'PENDING'|'EXPIRED'|'SKIP_*'."""
    if con.execute("SELECT 1 FROM orders WHERE arm=? AND signal_id=?", (arm, sid)).fetchone():
        return "DUPLICATE"
    if now > decision + E.RULE["expiry_sec"] + OBSERVE_GRACE:
        # 늦게 도착한 신호를 과거 가격으로 소급 체결하지 않는다(관측 유예 초과)
        con.execute("INSERT OR REPLACE INTO orders(arm, signal_id, symbol, state, created_at, fail_reason) "
                    "VALUES(?,?,?,?,?,?)", (arm, sid, sym, "EXPIRED_NO_FILL", now, "관측 유예(900초) 초과"))
        return "EXPIRED_NO_FILL"
    cash, open_pos = arm_state(con, arm)
    # 슬롯·쿨다운은 **진입 시각 기준**으로 판정한다
    live = [p for p in open_pos if p[2] > gate_ts]
    last = con.execute("SELECT MAX(entry_ts) FROM orders WHERE arm=? AND symbol=? AND state IN ('OPEN','CLOSED')",
                       (arm, sym)).fetchone()[0]
    b = bars_window(db, sym, gate_ts, decision + E.RULE["expiry_sec"] + 120)
    entry_ts = entry_px = None
    if b is not None:
        ts, o, c = b[:, 0], b[:, 1], b[:, 4]
        entry_ts, entry_px, why = E.fill_from_bars(ts, o, c, decision)
        if entry_ts is not None and entry_ts + 60 > now:
            entry_ts = entry_px = None            # 아직 완성되지 않은 봉
    if entry_ts is None:
        state = "PENDING" if now <= decision + E.RULE["expiry_sec"] + OBSERVE_GRACE else "EXPIRED_NO_FILL"
        if state == "EXPIRED_NO_FILL":
            con.execute("INSERT OR REPLACE INTO orders(arm, signal_id, symbol, state, created_at, fail_reason) "
                        "VALUES(?,?,?,?,?,?)",
                        (arm, sid, sym, state, now, "decision+300초 안에 체결 봉 없음"))
        return state
    if last is not None and entry_ts - last < E.RULE["cooldown_sec"]:
        con.execute("INSERT OR REPLACE INTO orders(arm, signal_id, symbol, state, created_at, fail_reason) "
                    "VALUES(?,?,?,?,?,?)", (arm, sid, sym, "SKIP_COOLDOWN", now, "종목 30분 쿨다운"))
        return "SKIP_COOLDOWN"
    if len(live) >= E.RULE["slots"]:
        con.execute("INSERT OR REPLACE INTO orders(arm, signal_id, symbol, state, created_at, fail_reason) "
                    "VALUES(?,?,?,?,?,?)", (arm, sid, sym, "SKIP_SLOT", now, "3슬롯 사용 중"))
        return "SKIP_SLOT"
    equity_cost = cash + sum(p[3] for p in live)
    notional = min(cash, equity_cost / E.RULE["slots"])
    if notional <= 1e-9:
        con.execute("INSERT OR REPLACE INTO orders(arm, signal_id, symbol, state, created_at, fail_reason) "
                    "VALUES(?,?,?,?,?,?)", (arm, sid, sym, "SKIP_NO_CASH", now, "가용현금 없음"))
        return "SKIP_NO_CASH"
    con.execute("INSERT OR REPLACE INTO orders(arm, signal_id, symbol, state, notional, qty, entry_ts, "
                "entry_px, exit_due, created_at, reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (arm, sid, sym, "OPEN", notional, notional / entry_px, entry_ts, entry_px,
                 entry_ts + E.RULE["hold_sec"], now, "120분 만기"))
    con.execute("UPDATE accounts SET cash = cash - ?, updated_at=? WHERE arm=?", (notional, now, arm))
    out["fills"].append(dict(arm=arm, signal_id=sid, symbol=sym, entry_ts=entry_ts,
                             entry_px=entry_px, notional=round(notional, 4),
                             gate_ts=gate_ts, decision=decision))
    return "OPEN"


def signal_id(t):
    return "TGSH-%d-%s" % (int(t["signal_bar_epoch"] if t.get("signal_bar_epoch") is not None
                                else t["decision_epoch"]), t["symbol"])


# ── 알림 ────────────────────────────────────────────────────────────────────
def send_telegram(text, attempts=3):
    """(ok, chat_id, message_id, err). 토큰은 어떤 출력에도 남기지 않는다.
    전달 경로가 간헐적으로 404를 돌려주는 실측이 있어(2026-11-24) 짧게 재시도한다."""
    for i in range(max(1, attempts)):
        ok, chat, mid, err = _send_once(text)
        if ok:
            return ok, chat, mid, err
        if i + 1 < attempts:
            time.sleep(1.2 * (i + 1))
    return ok, chat, mid, err


def _send_once(text):
    try:
        sys.path.insert(0, f"{WS}/research")
        import telegram_reporter as T  # noqa: E402
        tg = T.Telegram()
        if not tg.ready:
            return False, None, None, tg.reason or "config_missing"
        import re
        import urllib.request
        # 2026-11-24 실측: parse_mode=HTML + 한글 본문이 간헐적으로 HTTP 404를 받았다(같은 요청이 200/404 교대,
        # 무HTML은 항상 200). 알림은 태그를 벗긴 순수 텍스트로 보낸다(내용·표기는 그대로).
        plain = re.sub(r"</?b>", "", text)[:4000]
        body = json.dumps({"chat_id": tg.chat_id, "text": plain,
                           "disable_web_page_preview": True},
                          ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"https://api.telegram.org/bot/{tg.token}/sendMessage", data=body, method="POST",
            headers={"Content-Type": "application/json; charset=utf-8"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read(200000).decode("utf-8", "replace"))
        if resp.status == 200 and payload.get("ok"):
            mid = (payload.get("result") or {}).get("message_id")
            return True, str(tg.chat_id), mid, None
        return False, None, None, "api_ok_false"
    except Exception as exc:  # noqa: BLE001 — 알림 실패가 tick을 죽이지 않는다
        msg = "%s: %s" % (type(exc).__name__, str(exc)[:160])
        try:                      # 토큰이 예외 메시지에 실리지 않게 가린다
            tok = str(getattr(locals().get("tg", None), "token", "") or "")
            if tok:
                msg = msg.replace(tok, "***")
        except Exception:
            pass
        return False, None, None, msg


def build_message(now, out, eq_a, eq_b):
    L = ["[전진검증 중 · 비거래] UP 시간대 게이트 Shadow (5분)",
         "%s KST · 규칙 %s" % (kst_str(now), E.RULE["version"])]
    L.append("A(기존) 평가 %+.2f%% · B(09~13 차단) 평가 %+.2f%%" % (eq_a, eq_b))
    L.append("신규 신호 %d · A체결 %d · B체결 %d · 차단 %d" %
             (out["n_new"], len([f for f in out["fills"] if f["arm"] == "A"]),
              len([f for f in out["fills"] if f["arm"] == "B"]), out["n_blocked"]))
    for f in out["fills"][:6]:
        tag = "A" if f["arm"] == "A" else "B"
        L.append("· [%s] %s %s 진입 %.8g · %s" % (tag, f["signal_id"], kst_str(f["entry_ts"])[11:16],
                                                  f["entry_px"], ("차단시간(대조)" if E.in_block_window(f["gate_ts"]) else "허용")))
    if len(out["fills"]) > 6:
        L.append("· 외 %d건" % (len(out['fills']) - 6))
    for s in out["settled"][:5]:
        L.append("· [%s] 청산 %s %+.2f%%" % (s["arm"], s["signal_id"], s["net"]))
    if out["n_blocked"]:
        L.append("· 차단 신호 %d건 대조 기록" % out["n_blocked"])
    L += ["", "⚠ 분봉 기반 모의체결(BAR_MOCK) · 실주문·실거래 0",
          "⚠ 신규 성과 입증 전까지 '전진검증 중 · 비거래'로만 표기"]
    return "\n".join(L)


# ── tick ────────────────────────────────────────────────────────────────────
def tick(state_dir, source=SRC_DEFAULT, db=DB_DEFAULT, now=None, dry_run=False, alert=True,
         max_sec=35.0):
    now = int(time.time()) if now is None else int(now)
    t0 = time.time()
    con = open_db(state_dir)
    out = dict(tick_id="tick-%d" % now, n_new=0, n_blocked=0, fills=[], settled=[], no_price=[],
               pending=0, expired=0, errors=[], sent=None)
    doc = json.load(open(source))
    src_last = parse_kst(doc.get("last_run_at"))
    src_age = (now - src_last) if src_last else None
    if src_age is not None and src_age > SOURCE_STALE_SEC:
        out["errors"].append("source_stale_%ds" % src_age)
    sigs = sorted(source_signals(doc), key=lambda t: (int(t["decision_epoch"]), t["symbol"]))
    cursor = meta_get(con, "cursor")
    if cursor is None:
        # 최초: 지금 이후 신호만 받는다(과거 신호를 소급 체결하지 않는다)
        base = max([int(t["decision_epoch"]) for t in sigs], default=now - 600)
        cursor = max(base, now - 600)
        meta_set(con, "init_at", now)
        out["baseline_cursor"] = cursor
    cursor = int(cursor)
    dcon = ro_connect(db)
    try:
        # ① 정산 먼저(슬롯이 비워져야 뒤 신호 구성이 재현된다)
        settle(con, dcon, now, out)
        # ② 새 신호
        new = []
        cursor_start = cursor
        for t in sigs:
            dec = int(t["decision_epoch"])
            if dec <= cursor_start:
                continue
            sid = signal_id(t)
            gts = E.entry_gate_ts(dec)
            allow, _ = E.gate_decision(gts)
            con.execute("INSERT OR IGNORE INTO signals(id, symbol, signal_ts, decision_epoch, gate_ts, "
                        "gate_allow, src_id, seen_at) VALUES(?,?,?,?,?,?,?,?)",
                        (sid, t["symbol"], int(t.get("signal_bar_epoch") or 0), dec, gts, 1 if allow else 0,
                         str(t.get("id")), now))
            if con.execute("SELECT changes()").fetchone()[0]:
                new.append((sid, t, gts, allow))
                cursor = max(cursor, dec)
        out["n_new"] = len(new)
        meta_set(con, "cursor", cursor)
        # ③ 팔별 체결 시도
        for sid, t, gts, allow in new:
            for arm in ("A", "B"):
                if arm == "B" and not allow:
                    con.execute("INSERT OR IGNORE INTO blocks(signal_id, symbol, gate_ts) VALUES(?,?,?)",
                                (sid, t["symbol"], gts))
                    out["n_blocked"] += 1
                    continue
                st = try_enter(con, dcon, arm, sid, t["symbol"], int(t["decision_epoch"]), gts, now, out)
                if st == "PENDING":
                    out["pending"] += 1
                elif st == "EXPIRED_NO_FILL":
                    out["expired"] += 1
        # ③-b PENDING 재시도(이전 회차에서 남은 것)
        for arm, sid, sym, dec, gts in con.execute(
                "SELECT o.arm, o.signal_id, o.symbol, s.decision_epoch, s.gate_ts FROM orders o "
                "JOIN signals s ON s.id=o.signal_id WHERE o.state='PENDING'").fetchall():
            st = try_enter(con, dcon, arm, sid, sym, dec, gts, now, out)
            if st not in ("PENDING", "DUPLICATE"):
                if st == "EXPIRED_NO_FILL":
                    out["expired"] += 1
                else:
                    con.execute("DELETE FROM orders WHERE arm=? AND signal_id=? AND state='PENDING'", (arm, sid))
        # ④ 차단 대조 측정
        out["blocks_measured"] = measure_blocks(con, dcon, now)
    finally:
        dcon.close()
    # ⑤ 회계
    def equity(arm):
        cash = con.execute("SELECT cash FROM accounts WHERE arm=?", (arm,)).fetchone()[0]
        marked = con.execute("SELECT notional, entry_px FROM orders WHERE arm=? AND state='OPEN'",
                             (arm,)).fetchall()
        return float(cash + sum(m[0] for m in marked))
    eq_a, eq_b = equity_pct(con, "A"), equity_pct(con, "B")
    con.execute("INSERT OR REPLACE INTO ticks(tick_id, run_at, n_new, n_fill_a, n_fill_b, n_settled, "
                "n_blocked, n_pending, n_expired, source_age_sec, equity_a, equity_b, notes) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (out["tick_id"], now, out["n_new"], len([f for f in out["fills"] if f["arm"] == "A"]),
                 len([f for f in out["fills"] if f["arm"] == "B"]), len(out["settled"]), out["n_blocked"],
                 out["pending"], out["expired"], src_age, eq_a, eq_b, ";".join(out["errors"])))
    # ⑥ 알림(새 이벤트가 있을 때만, 중복 방지 PK)
    n_new_ev = len(out["fills"]) + len(out["settled"])
    if alert and not dry_run and (n_new_ev > 0 or out["n_blocked"] > 0):
        body = build_message(now, out, eq_a, eq_b)
        nid = out["tick_id"]
        con.execute("INSERT OR IGNORE INTO notify(id, kind, body, created_at, ids) VALUES(?,?,?,?,?)",
                    (nid, "tick", body, now, ",".join(f["signal_id"] for f in out["fills"])))
        if con.execute("SELECT sent_at FROM notify WHERE id=?", (nid,)).fetchone()[0] is None:
            ok, chat, mid, err = send_telegram(body)
            con.execute("UPDATE notify SET api_ok=?, chat_id=?, message_id=?, err=?, sent_at=? WHERE id=?",
                        (1 if ok else 0, chat, mid, err, now if ok else None, nid))
            if ok and mid is not None:
                # 추천 ID ↔ 메시지 ID 연결(규약): 이번 회차 체결을 그 메시지에 묶는다
                for f in out["fills"]:
                    con.execute("UPDATE orders SET notice_msg_id=? WHERE arm=? AND signal_id=?",
                                (int(mid), f["arm"], f["signal_id"]))
            out["sent"] = dict(ok=ok, message_id=mid, err=err)
    # ⑦ 이전 회차 미발송 큐 재시도(발송 실패가 사라지지 않게)
    if alert and not dry_run:
        for nid, body in con.execute(
                "SELECT id, body FROM notify WHERE sent_at IS NULL AND id<>? ORDER BY created_at LIMIT 3",
                (out["tick_id"],)).fetchall():
            ok, chat, mid, err = send_telegram(body)
            con.execute("UPDATE notify SET api_ok=?, chat_id=?, message_id=?, err=?, sent_at=? WHERE id=?",
                        (1 if ok else 0, chat, mid, err, now if ok else None, nid))
            if ok:
                out.setdefault("retried", []).append(dict(id=nid, message_id=mid))
    con.commit()
    out["equity_pct"] = dict(A=eq_a, B=eq_b)
    out["elapsed_sec"] = round(time.time() - t0, 1)
    con.close()
    return out


def equity_pct(con, arm):
    """현금 + 보유 취득원가 기준 평가(청산 전이므로 보수적으로 원가 평가) — %."""
    cash = con.execute("SELECT cash FROM accounts WHERE arm=?", (arm,)).fetchone()[0]
    open_notional = con.execute("SELECT COALESCE(SUM(notional),0) FROM orders WHERE arm=? AND state='OPEN'",
                                (arm,)).fetchone()[0]
    return round((cash + open_notional) / E.RULE["equity0"] * 100.0 - 100.0, 4)


def status(state_dir):
    con = open_db(state_dir)
    out = dict(rule=E.RULE["version"], label=E.RULE["label"],
               init_at=meta_get(con, "init_at"), cursor=meta_get(con, "cursor"),
               accounts=[dict(zip(("arm", "cash", "e0"), r)) for r in
                         con.execute("SELECT arm, cash, e0 FROM accounts").fetchall()])
    for arm in ("A", "B"):
        rows = con.execute("SELECT state, COUNT(*), COALESCE(SUM(net),0) FROM orders WHERE arm=? "
                           "GROUP BY state", (arm,)).fetchall()
        out["arm_" + arm] = {r[0]: dict(n=r[1], sum_net=round(r[2], 3)) for r in rows}
        out["arm_" + arm]["equity_pct"] = equity_pct(con, arm)
    out["blocks"] = dict(n=con.execute("SELECT COUNT(*) FROM blocks").fetchone()[0],
                         measured=con.execute("SELECT COUNT(*) FROM blocks WHERE cf_net IS NOT NULL").fetchone()[0],
                         sum_cf_net=round(con.execute("SELECT COALESCE(SUM(cf_net),0) FROM blocks").fetchone()[0], 3))
    out["ticks"] = con.execute("SELECT COUNT(*), MIN(run_at), MAX(run_at) FROM ticks").fetchone()
    out["notify"] = dict(n=con.execute("SELECT COUNT(*) FROM notify").fetchone()[0],
                         sent=con.execute("SELECT COUNT(*) FROM notify WHERE api_ok=1").fetchone()[0],
                         queued=con.execute("SELECT COUNT(*) FROM notify WHERE sent_at IS NULL").fetchone()[0])
    out["last_ticks"] = [dict(zip(("tick_id", "run_at", "n_new", "n_fill_a", "n_fill_b", "n_settled",
                                   "n_blocked", "n_pending", "n_expired", "src_age", "eq_a", "eq_b"),
                                  r)) for r in con.execute(
        "SELECT tick_id, run_at, n_new, n_fill_a, n_fill_b, n_settled, n_blocked, n_pending, n_expired, "
        "source_age_sec, equity_a, equity_b FROM ticks ORDER BY run_at DESC LIMIT 8").fetchall()]
    con.close()
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def selftest():
    """경계·체결·청산 단위 시험(합성 봉). 실패하면 exit 1."""
    import datetime
    def kst(y, mo, d, h, mi, s=0):
        return int(datetime.datetime(y, mo, d, h, mi, s,
                                     tzinfo=datetime.timezone(datetime.timedelta(seconds=KST))).timestamp())
    cases = []
    # 08:59 신호(봉 08:58, 확정 08:59) → decision 08:59:00 → 게이트 08:59 → A/B 허용
    d1 = kst(2026, 11, 23, 8, 59, 0)
    cases.append(("08:59 발생 → 09:00 진입가능", E.entry_gate_ts(d1) == kst(2026, 11, 23, 8, 59),
                  E.gate_decision(E.entry_gate_ts(d1))[0] is True))
    # 08:59:30 확정 → 09:00 실행가능 → 차단
    d2 = kst(2026, 11, 23, 8, 59, 30)
    cases.append(("08:59:30 확정 → 09:00 실행 → B차단", E.entry_gate_ts(d2) == kst(2026, 11, 23, 9, 0),
                  E.gate_decision(E.entry_gate_ts(d2))[0] is False))
    # 09:00:00 정각 → 차단 / 12:59:59 → 차단 / 13:00:00 → 허용
    for label, t, want in (("09:00:00", kst(2026, 11, 23, 9, 0), False),
                           ("12:59:59", kst(2026, 11, 23, 12, 59, 59), False),
                           ("13:00:00", kst(2026, 11, 23, 13, 0), True),
                           ("08:59:59", kst(2026, 11, 23, 8, 59, 59), True)):
        ok, _ = E.gate_decision(t)
        cases.append(("경계 %s" % label, ok is want, True))
    # 체결: decision 05:20:02 → 05:21 봉 시가
    ts = np.arange(kst(2026, 11, 23, 5, 18), kst(2026, 11, 23, 5, 30), 60, dtype=float)
    o = np.linspace(100, 111, ts.size)
    c = o + 0.5
    et, ep, why = E.fill_from_bars(ts, o, c, kst(2026, 11, 23, 5, 20, 2))
    cases.append(("체결=decision 이후 첫 봉 시가",
                  bool(et == kst(2026, 11, 23, 5, 21) and abs(ep - float(o[3])) < 1e-9), True))
    # 300초 초과 → EXPIRED
    et2, _, why2 = E.fill_from_bars(ts[:3], o[:3], c[:3], kst(2026, 11, 23, 5, 20, 2))
    cases.append(("300초 내 봉 없음 → EXPIRED_NO_FILL", et2 is None and why2 == "EXPIRED_NO_FILL", True))
    # 청산: 만기 시점 이전 마지막 봉 종가
    ex_ts, ex_px, _ = E.exit_from_bars(ts, c, kst(2026, 11, 23, 5, 21))
    cases.append(("청산=만기 이전 마지막 관측봉(05:29)",
                  bool(ex_ts == kst(2026, 11, 23, 5, 29)), True))
    # 비용: 왕복 0.2%
    net = E.net_pnl_pct(100.0, 100.0)
    cases.append(("비용 왕복 0.20%%", bool(abs(net + 0.1999) < 0.01), True))
    bad = [c for c in cases if not (c[1] is True and c[2] is True)]
    print(json.dumps(dict(n=len(cases), n_pass=len(cases) - len(bad), n_fail=len(bad),
                          cases=[dict(name=c[0], ok=(c[1] is True and c[2] is True)) for c in cases]),
                     ensure_ascii=False, indent=1))
    return 1 if bad else 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("tick")
    t.add_argument("--state", required=True)
    t.add_argument("--source", default=SRC_DEFAULT)
    t.add_argument("--db", default=DB_DEFAULT)
    t.add_argument("--now", type=int, default=None)
    t.add_argument("--dry-run", action="store_true")
    t.add_argument("--no-alert", action="store_true")
    t.add_argument("--max-sec", type=float, default=35.0)
    s = sub.add_parser("status")
    s.add_argument("--state", required=True)
    sub.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd == "selftest":
        sys.exit(selftest())
    if a.cmd == "status":
        status(a.state)
        return
    out = tick(a.state, a.source, a.db, a.now, a.dry_run, not a.no_alert, a.max_sec)
    print(json.dumps(out, ensure_ascii=False))
    if out["errors"]:
        sys.exit(2)


if __name__ == "__main__":
    main()
