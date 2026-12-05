#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""텔레그램 이벤트 durable v2 어댑터 (격리 후보 · 운영 미적용).

`durable_events.py` v2(GPT reliability v2, `research/reliability_v2_isolated/`)의
SQLite 저널을 텔레그램 리포터에 붙이는 얇은 어댑터다. 저널 자체는 손대지 않는다.

이 모듈이 바꾸는 것
  1. **이벤트 정체성**: `(market, track, epoch, trade_id, kind)` 구조 키.
     → 같은 종목의 다른 포지션(청산 후 재진입)이 구분되고, 축출 상한(600/4,000)에
       걸려도 다시 나오지 않는다.
  2. **발송 계약**: 메시지가 실제로 그린 이벤트 키 집합을 `claim`(payload 포함)으로
     먼저 기록하고, 전송 결과를 `accepted/rejected/uncertain` 으로 남긴다.
     · accepted  → 다시 나오지 않는다.
     · rejected  → 서버가 응답한 명확한 거부(HTTP 4xx/5xx, ok=false). 다음 회차 재시도.
     · uncertain → 요청이 나간 뒤 응답을 못 받음(타임아웃). **자동 재전송 금지.**
       provider(텔레그램)에는 멱등 키가 없으므로 재전송은 중복, 미전송은 유실이다.
       어느 쪽도 추정하지 않고 `uncertain` 으로 남겨 사람이 확인하게 한다.
  3. **계정(사유)**: 알림 제외(SHADOW_NO_ALERT)·중복 억제·04시 보관으로 뺀 사건은
     `absorbed/filtered` + 증거 문자열로 남긴다(나중에 다시 나오지 않음, 유실 아님).
  4. **재시작**: `recover()` 는 이전 송신자가 락으로 끝난 뒤에만 부른다. in-flight 는
     `uncertain` 이 된다(자동 재전송 없음).

경계
  · 격리 전용. 운영 `research/telegram_reporter.py` 는 이 모듈을 아직 import 하지 않는다.
  · 저널 파일은 `state_dir/tg_events/` 아래에만 만든다(운영 state 파일과 섞이지 않음).
  · 네트워크를 쓰지 않는다(전송은 호출자가 넘긴 `tg.send`).
"""
from __future__ import annotations

import json
import math
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
VERSION = 2
MAX_TEXT = 3900
JOURNAL_DIR = "tg_events"
LOCK_NAME = "sender.lock"


class AdapterError(RuntimeError):
    pass


class NotConfigured(AdapterError):
    pass


class SenderBusy(AdapterError):
    """다른 프로세스가 이미 발송 중(락 점유)."""


def _load_durable_events():
    """durable_events.py v2 를 찾아 import 한다(격리 폴더 → research/ 순)."""
    here = Path(__file__).resolve().parent
    cands = [here, here / "reliability_v2_isolated",
             here.parent / "reliability_v2_isolated", here.parent]
    for d in cands:
        if (d / "durable_events.py").exists():
            p = str(d)
            if p not in sys.path:
                sys.path.insert(0, p)
            import durable_events  # noqa: PLC0415
            return durable_events
    raise ImportError("durable_events.py 를 찾지 못함(격리 폴더 또는 research/)")


DE = _load_durable_events()

_STATE = {"dir": None, "journal": None, "market": None, "lock_fh": None, "diag": {}}


# ────────────────────────────────────────────────────────────── 수명주기
def configured() -> bool:
    return _STATE.get("journal") is not None


def configure(state_dir, market: str) -> dict:
    """저널을 열고 시장 단위 발송 락을 잡는다(비블로킹). 이미 열려 있으면 재사용."""
    d = Path(state_dir).resolve()
    if configured() and _STATE["dir"] == d and _STATE["market"] == market:
        return _STATE
    close()
    jdir = d / JOURNAL_DIR
    jdir.mkdir(parents=True, exist_ok=True)
    fh = open(jdir / ("%s.%s" % (market, LOCK_NAME)), "a+")
    try:
        import fcntl
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        fh.close()
        raise SenderBusy("lock busy: %s" % type(exc).__name__)
    journal = DE.Journal(str(jdir / ("events_%s.db" % market)))
    journal.db.execute("CREATE INDEX IF NOT EXISTS ev_scope2 ON events(market,track,epoch)")
    _STATE.update(dir=d, journal=journal, market=market, lock_fh=fh, diag={})
    journal.recover()                     # 앞선 송신자는 락으로 끝났다고 본다(재전송 안 함)
    return _STATE


def close() -> None:
    j = _STATE.get("journal")
    if j is not None:
        try:
            j.close()
        except Exception:
            pass
    fh = _STATE.get("lock_fh")
    if fh is not None:
        try:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        fh.close()
    _STATE.update(dir=None, journal=None, market=None, lock_fh=None)


def _J():
    j = _STATE.get("journal")
    if j is None:
        raise NotConfigured("configure() 를 먼저 부른다")
    return j


def counts() -> dict:
    return _J().counts()


def pending_counts() -> dict:
    rows = _J().db.execute(
        "SELECT track, count(*) FROM events WHERE state='pending' GROUP BY track").fetchall()
    return {t: n for t, n in rows}


def uncertain_count() -> int:
    return counts().get("uncertain", 0)


def write_diag(path_dir=None) -> None:
    d = Path(path_dir or _STATE["dir"])
    payload = {"at": datetime.now(KST).isoformat(timespec="seconds"), "version": VERSION,
               "market": _STATE.get("market"), "counts": counts(),
               "pending": pending_counts(), "diag": _STATE.get("diag") or {}}
    (d / JOURNAL_DIR / "diag.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")


# ────────────────────────────────────────────────────────────── 값 정규화
def _finite(v):
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


def _iso(value) -> str:
    """장부 시각 → offset 붙은 ISO. 못 읽으면 ValueError(사건 시각 없는 이벤트는 거부)."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value.strip():
        raw = value.strip().replace("Z", "+00:00")
        if len(raw) == 10:
            raw += "T00:00:00"
        try:
            dt = datetime.fromisoformat(raw[:32])
        except ValueError:
            raise ValueError("bad time: %r" % (value,))
    else:
        raise ValueError("missing time")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    return dt.astimezone(KST).isoformat()


def _epoch(track) -> str:
    ep = track.get("ledger_epoch")
    if ep:
        return str(ep)
    return "%s|%s" % (track.get("forward_started_at") or "", track.get("version") or "")


def _at_of(rec):
    return rec.get("settled_at") or rec.get("exit_ts") or rec.get("bar_close_at")


def _trade_id(rec, kind):
    tid = rec.get("id") or rec.get("trade_id") or rec.get("signal_id")
    if tid:
        return str(tid)
    # id 가 없으면 (종목, 시각)로 대체 — 같은 사건은 같은 키가 된다.
    return "%s|%s" % (rec.get("symbol"), _at_of(rec) if kind == "close" else rec.get("entry_ts"))


def _close_event(market, track, epoch, rec):
    return {
        "kind": "close", "market": market, "track": track, "epoch": epoch,
        "trade_id": _trade_id(rec, "close"),
        "symbol": rec.get("symbol"), "name": rec.get("name"),
        "pnl_pct": _finite(rec.get("pnl_pct")),
        "exit_reason": rec.get("exit_reason") or rec.get("reason"),
        "exit_ts": rec.get("exit_ts"),
        "cost_pct": rec.get("roundtrip_cost_pct") or rec.get("cost_pct"),
        # 발송 원장의 추천 연결(rec_ledger)을 유지하려면 신호 시각·전략이 필요하다.
        "signal_bar_epoch": rec.get("signal_bar_epoch"),
        "signal_bar_ts": rec.get("signal_bar_ts"),
        "strategy": rec.get("strategy") or track,
        "id": rec.get("id"),
        "at": _iso(_at_of(rec)),
    }


def _open_event(market, track, epoch, pos):
    return {
        "kind": "open", "market": market, "track": track, "epoch": epoch,
        "trade_id": _trade_id(pos, "open"),
        "symbol": pos.get("symbol"), "name": pos.get("name"),
        "price": _finite(pos.get("entry_price") or pos.get("net_entry_price")),
        "entry_ts": pos.get("entry_ts"),
        "signal_bar_epoch": pos.get("signal_bar_epoch"),
        "signal_bar_ts": pos.get("signal_bar_ts"),
        "strategy": pos.get("strategy") or track,
        "id": pos.get("id"),
        "at": _iso(pos.get("entry_ts")),
    }


def _key(ev) -> str:
    return DE.canon([ev["market"], ev["track"], ev["epoch"], str(ev["trade_id"]), ev["kind"]])


def _from_body(full) -> dict:
    ev = dict(full)
    ev["key"] = _key(ev)
    return ev


def _settled(tr):
    return [r for r in (tr.get("settled") or [])
            if isinstance(r, dict) and r.get("status", "closed") == "closed" and _at_of(r)]


# ────────────────────────────────────────────────────────────── 동기화
def sync(tracks, *, max_per_track: int = 200) -> tuple[list[dict], dict]:
    """장부 → 저널 ingest → 아직 전달 안 된 이벤트(시각 순).

    첫 관측 트랙은 **명시적 기준선**으로만 넣는다(과거 청산을 몰아 보내지 않는다).
    기준선 창이 장부 전체보다 작으면(closed 600 상한) diag 에 그 사실을 남긴다.
    """
    journal = _J()
    diag = {"baseline": [], "rebaseline": [], "blocked": [], "corrections": 0,
            "window_short": {}, "new": 0, "duplicate": 0, "tracks": 0}
    for tr in tracks or []:
        market = tr.get("market") or _STATE.get("market")
        name = str(tr.get("track") or "?")
        if not market:
            diag["blocked"].append({"track": name, "reason": "no_market"})
            continue
        epoch = _epoch(tr)
        scope = (str(market), name, epoch)
        window = _settled(tr)
        n_closed = tr.get("n_closed")
        if n_closed is not None and int(n_closed) > len(window):
            diag["window_short"][name] = {"window": len(window), "n_closed": int(n_closed)}
        try:
            exists = journal.db.execute(
                "SELECT 1 FROM scope WHERE market=? AND track=? AND epoch=?", scope).fetchone()
            other = journal.db.execute(
                "SELECT epoch FROM scope WHERE market=? AND track=? AND epoch<>?", scope).fetchone()
            if not exists:
                rows = [_close_event(market, name, epoch, r) for r in window]
                if rows:
                    journal.ingest(scope, rows, baseline=True)
                else:
                    journal.ingest(scope, [], baseline=True)
                opens = [_open_event(market, name, epoch, p) for p in (tr.get("open") or [])
                         if isinstance(p, dict) and p.get("id")]
                if opens:
                    journal.ingest(scope, opens)
                    for ev in opens:
                        journal.db.execute(
                            "UPDATE events SET state='baseline' WHERE key=? AND state='pending'",
                            (_key(ev),))
                diag["rebaseline" if other else "baseline"].append(name)
                continue
            rows = [_close_event(market, name, epoch, r) for r in window]
            counted = journal.ingest(scope, rows)
            diag["new"] += counted.get("new", 0)
            diag["duplicate"] += counted.get("duplicate", 0)
            diag["corrections"] += counted.get("correction", 0)
            opens = [_open_event(market, name, epoch, p) for p in (tr.get("open") or [])
                     if isinstance(p, dict) and p.get("id")]
            if opens:
                journal.ingest(scope, opens)
        except ValueError as exc:
            diag["blocked"].append({"track": name, "reason": "invalid_event", "detail": str(exc)})
            continue
        except Exception as exc:  # 저널 오류는 그 트랙만 막고 나머지는 계속
            diag["blocked"].append({"track": name, "reason": type(exc).__name__,
                                    "detail": str(exc)[:200]})
            continue
        diag["tracks"] += 1

    pending = journal.db.execute(
        "SELECT key, body FROM events WHERE state='pending' ORDER BY at, key").fetchall()
    by_track: dict[str, list] = {}
    for k, b in pending:
        ev = _from_body(json.loads(b))
        by_track.setdefault(ev["track"], []).append(ev)
    picked = []
    for tname, evs in by_track.items():
        picked.extend(evs[:max_per_track])
    picked.sort(key=lambda e: (e.get("at") or "", e.get("key") or ""))
    _STATE["diag"] = diag
    return picked, diag


def pending_keys(keys) -> list[str]:
    keys = list(keys or [])
    if not keys:
        return []
    out = []
    for k in keys:
        row = _J().db.execute("SELECT state FROM events WHERE key=?", (k,)).fetchone()
        if row and row[0] == "pending":
            out.append(k)
    return out


def all_pending() -> list[dict]:
    rows = _J().db.execute(
        "SELECT key, body FROM events WHERE state='pending' ORDER BY at, key").fetchall()
    return [_from_body(json.loads(b)) for _k, b in rows]


# ────────────────────────────────────────────────────────────── 발송 계약
def claim(keys, payload) -> str:
    return _J().claim(list(keys), payload)


def resolve(batch_id, result, evidence) -> None:
    _J().resolve(batch_id, result, evidence)


def account(keys, kind, evidence) -> int:
    keys = list(keys or [])
    if not keys:
        return 0
    _J().account(keys, kind, evidence)
    return len(keys)


def classify_failure(reason) -> str:
    """전송 실패 문자열 → rejected(재시도 가능) / uncertain(재전송 금지).

    텔레그램 응답을 받았으면(HTTP 4xx·5xx, ok=false) 서버가 거부한 것이므로 재시도해도 안전하다.
    응답 없이 끊겼으면(timeout) 나갔는지 알 수 없으므로 uncertain 이다.
    """
    r = str(reason or "")
    low = r.lower()
    if low.startswith("http ") or "api 응답 ok=false" in low:
        return "rejected"
    if "timeout" in low or "timed out" in low or "socket" in low or "connection reset" in low:
        return "uncertain"
    return "rejected"


def deliver(events, text, tg, *, refs=None, evidence="tg accepted") -> tuple[bool, str | None]:
    """이벤트 묶음 1개 메시지: claim → 전송 → accepted/rejected/uncertain."""
    keys = [e["key"] for e in events]
    if not keys:
        return True, None
    pend = pending_keys(keys)
    if not pend:
        return True, "already_accounted"          # 다른 회차가 먼저 처리(중복 발송 금지)
    if len(pend) != len(keys):
        return False, "claim_conflict"             # 일부가 pending 이 아님 — 화면을 다시 만든다
    bid = claim(keys, text)
    ok = bool(tg.send(text, refs=refs))
    if ok:
        resolve(bid, "accepted", evidence)
        return True, None
    reason = getattr(tg, "reason", None)
    resolve(bid, classify_failure(reason), "send failed: %s" % str(reason)[:200])
    return False, reason


# ────────────────────────────────────────────────────────────── 렌더 조각
def chunk(events, head, render, *, max_text=MAX_TEXT, per_message=8):
    """운영 `event_lines(limit=8)` 규칙을 여러 메시지로 확장한다. 조각마다 키 집합을 돌려준다."""
    events = list(events or [])
    if not events:
        return []
    lines = [render(ev) for ev in events]
    room = max(40, max_text - len(head) - 24)
    lines = [ln if len(ln) <= room else ln[: room - 1] + "…" for ln in lines]
    units = lambda s: len(s.encode("utf-16-le")) // 2      # 텔레그램 4096 단위와 같은 계산
    groups, cur, cur_keys = [], [], []
    for line, ev in zip(lines, events):
        if cur and (len(cur) >= per_message or
                    units(head) + sum(units(x) + 1 for x in cur) + units(line) + 1 > max_text):
            groups.append((cur, cur_keys))
            cur, cur_keys = [], []
        cur.append(line)
        cur_keys.append(ev["key"])
    if cur:
        groups.append((cur, cur_keys))
    out = []
    total = len(groups)
    for idx, (lines_i, keys_i) in enumerate(groups, 1):
        h = head if total == 1 else "%s (%d/%d)" % (head, idx, total)
        out.append({"text": "\n".join([h] + lines_i), "keys": keys_i})
    return out
