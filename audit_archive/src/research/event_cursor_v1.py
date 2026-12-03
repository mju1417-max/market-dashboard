"""RESEARCH-REPORT-V1: 청산·진입 이벤트 커서 v1 (순수 모듈, 발송·원장 쓰기 없음).

문제(운영 `research/telegram_reporter.py` new_events):
    prev_n = snapshot["tracks"][track]["closed_n"]      # 지난 회차 창 크기
    if len(settled) > prev_n:
        events = settled[prev_n:]                        # 위치 슬라이스
장부 `closed` 는 `CLOSED_KEEP=600` 고정 창이다. 창이 꽉 차면 새 청산 1건이 들어올 때
가장 오래된 1건이 빠져 `len(settled)` 가 늘지 않는다 → `len > prev_n` 이 거짓 →
새 청산이 **영원히** 보고되지 않는다(실측: GEN3 11-24~12-03 신규 2,885건 중 2,842건 누락).

대체 규약:
- 이벤트 동일성은 위치가 아니라 안정 키 `(market, track, epoch, trade_id, kind)`.
- 후보는 ① 현재 창의 정산 레코드 ② 절단 아카이브(창 밖으로 밀려난 정산 레코드) 두 곳에서
  모으고, `settled_at`(없으면 `exit_ts`) 시각순으로 낸다 → 창이 밀려나도, 리포터가 몇 시간
  멈춰 있었어도 놓치지 않는다.
- 커서는 **전달이 확인된 이벤트만** 전진한다(`commit`). 실패하면 다음 회차에 같은 배치가
  다시 나온다(중복 없이, 유실 없이).
- 원장 epoch(`forward_started_at`+`version`)가 바뀌면(=초기화·복구로 ID가 재시작) 새 기준선만
  잡고 과거를 몰아 보내지 않는다. 같은 epoch 에서 과거 행의 값이 바뀌면(수정) 청산 이벤트를
  다시 내지 않고 `corrections` 진단으로만 알린다.
- HTML 은 값 단위로 **한 번만** escape 한다(`esc`). 길이는 `MAX_TEXT` 로 나눠 여러 메시지로
  보낸다.
"""
from __future__ import annotations

import copy
import html
from datetime import datetime, timedelta, timezone

VERSION = 1
KIND_CLOSE = "close"
KIND_OPEN = "open"
MAX_TEXT = 3900                 # 텔레그램 상한 4096, 여유
SEEN_KEEP = 4000                # 트랙별 기억하는 최근 ID 수
RECONCILE_DAYS = 7              # 아카이브 대조 범위(일)
KST = timezone(timedelta(hours=9))


# ────────────────────────────────────────────────────────────── 값 정규화
def _dt(value):
    """ISO 문자열을 시각으로. naive 는 원장 관례대로 KST 로 해석한다.

    (장부 행은 `exit_ts="2026-12-03T21:36:00"` 처럼 오프셋이 없는 경우가 대부분이고,
     모두 KST 벽시계다. 구간 손익(as_of) 주장에는 쓰지 않고 이벤트 정렬·비교에만 쓴다.)
    """
    if not isinstance(value, str) or not value:
        return None
    try:
        d = datetime.fromisoformat(value)
    except (ValueError, OverflowError):
        return None
    return d if d.tzinfo is not None and d.utcoffset() is not None else d.replace(tzinfo=KST)


def settled_at(rec):
    """정산 시각: settled_at 우선, 없으면 exit_ts."""
    return _dt(rec.get("settled_at")) or _dt(rec.get("exit_ts"))


def is_settled(rec):
    """운영 load_tracks 와 같은 확정 조건(status=closed + exit_ts)."""
    return rec.get("status") == "closed" and bool(rec.get("exit_ts"))


def is_no_fill(rec):
    return rec.get("status") == "no_fill"


def track_epoch(track):
    """원장 epoch — 초기화·복구로 ID가 재시작하면 값이 달라져야 한다."""
    epoch = track.get("ledger_epoch")
    if epoch:
        return str(epoch)
    started = track.get("forward_started_at") or ""
    version = track.get("version") or track.get("strategy_version") or ""
    return f"{started}|{version}"


def event_key(market, track, epoch, trade_id, kind):
    return f"{market}|{track}|{epoch}|{trade_id}|{kind}"


def esc(value):
    """텔레그램 HTML 경계에서 값 하나를 한 번만 escape."""
    return html.escape("" if value is None else str(value), quote=False)


# ────────────────────────────────────────────────────────────── 상태
def empty_state():
    return {"version": VERSION, "tracks": {}}


def _track_state(state, name):
    return (state.get("tracks") or {}).get(name) or {}


def _remember(st, trade_id, settle_iso, fingerprint=None):
    seen = st.setdefault("seen", [])
    if trade_id in seen:
        seen.remove(trade_id)
    seen.append(trade_id)
    if len(seen) > SEEN_KEEP:
        del seen[: len(seen) - SEEN_KEEP]
    if settle_iso and (not st.get("last_settled_at") or settle_iso > st["last_settled_at"]):
        st["last_settled_at"] = settle_iso
    if fingerprint is not None:
        fp = st.setdefault("fingerprint", {})
        fp[trade_id] = fingerprint
        if len(fp) > 400:
            for k in list(fp)[: len(fp) - 400]:
                fp.pop(k, None)


def _baseline(st, market, name, epoch, candidates, now_iso):
    st.clear()
    st.update({"market": market, "epoch": epoch, "seen": [], "fingerprint": {},
               "last_settled_at": None, "baseline_at": now_iso})
    for rec, settle in candidates:
        _remember(st, rec.get("id"), settle.isoformat() if settle else None,
                  (rec.get("exit_ts"), rec.get("pnl_pct"), rec.get("exit_reason")))
    st["baseline_n"] = len(st["seen"])


def _close_event(market, track, epoch, rec, settle):
    return {
        "kind": KIND_CLOSE,
        "key": event_key(market, track, epoch, rec.get("id"), KIND_CLOSE),
        "trade_id": rec.get("id"),
        "market": market,
        "track": track,
        "symbol": rec.get("symbol"),
        "name": rec.get("name"),
        "pnl_pct": rec.get("pnl_pct"),
        "exit_reason": rec.get("exit_reason"),
        "exit_ts": rec.get("exit_ts"),
        "settled_at": settle.isoformat() if settle else None,
    }


def _open_event(market, track, epoch, pos):
    return {
        "kind": KIND_OPEN,
        "key": event_key(market, track, epoch, pos.get("id"), KIND_OPEN),
        "trade_id": pos.get("id"),
        "market": market,
        "track": track,
        "symbol": pos.get("symbol"),
        "name": pos.get("name"),
        "price": pos.get("entry_price") or pos.get("net_entry_price"),
        "entry_ts": pos.get("entry_ts"),
    }


# ────────────────────────────────────────────────────────────── 탐지
def detect(state, tracks, archives=None, now=None, max_events=200, reconcile_days=RECONCILE_DAYS):
    """새 청산·진입 이벤트를 뽑는다.

    state      : 이전 커서 상태(빈 dict 허용)
    tracks     : `load_tracks` 형태의 트랙 리스트.
                 각 트랙은 market/track/settled/open 과 (권장) ledger_epoch 를 갖는다.
    archives   : {track_name: [절단 아카이브 레코드...]} — 창 밖으로 밀려난 행. 없으면 {}.
    반환       : (batch, baseline_state, diag)
                 batch['events'] 는 **아직 전달 확인되지 않은** 이벤트다.
                 baseline_state 는 기준선만 반영된 상태(전달 전 저장해도 안전).
    """
    now = now or datetime.now(KST)
    now_iso = now.isoformat(timespec="seconds")
    base_state = copy.deepcopy(state or empty_state())
    base_state.setdefault("version", VERSION)
    base_state.setdefault("tracks", {})
    archives = archives or {}
    diag = {"baseline": [], "reset": [], "corrections": [], "truncated": 0, "dedup": 0,
            "archived_used": 0}
    events, opens = [], []

    for tr in tracks:
        market = tr.get("market")
        name = str(tr.get("track") or "?")
        epoch = track_epoch(tr)
        window = [r for r in (tr.get("settled") or []) if isinstance(r, dict) and r.get("id")]
        archived = [r for r in (archives.get(name) or [])
                    if isinstance(r, dict) and r.get("id") and is_settled(r)]
        st = base_state["tracks"].get(name)

        if not isinstance(st, dict) or st.get("epoch") != epoch:
            cands = [(r, settled_at(r)) for r in window] + \
                    [(r, settled_at(r)) for r in archived[-SEEN_KEEP:]]
            first = not isinstance(st, dict)
            st = {}
            base_state["tracks"][name] = st
            _baseline(st, market, name, epoch, cands, now_iso)
            st["seen_open"] = [p.get("id") for p in (tr.get("open") or [])
                               if isinstance(p, dict) and p.get("id")][-SEEN_KEEP:]
            diag["baseline" if first else "reset"].append(name)
            continue

        seen = set(st.get("seen") or [])
        fp = st.get("fingerprint") or {}
        batch_ids = set()
        cands = []

        # 수정 감지: 이미 본 행의 값이 바뀐 경우(청산 이벤트로 다시 내지 않는다)
        for rec in window:
            old = fp.get(rec.get("id"))
            if old is not None:
                cur = (rec.get("exit_ts"), rec.get("pnl_pct"), rec.get("exit_reason"))
                if tuple(old) != tuple(cur):
                    diag["corrections"].append({"track": name, "trade_id": rec.get("id"),
                                                "before": list(old), "after": list(cur)})

        for src, recs in (("window", window), ("archive", archived)):
            for rec in recs:
                rid = rec.get("id")
                if not rid or rid in seen or rid in batch_ids:
                    continue
                t = settled_at(rec)
                if t is None:
                    continue
                cands.append((t, rid, src, rec))
                batch_ids.add(rid)

        cands.sort(key=lambda x: (x[0], str(x[1])))
        if len(cands) > max_events:
            diag["truncated"] += len(cands) - max_events
            cands = cands[:max_events]
        for t, _rid, src, rec in cands:
            events.append(_close_event(market, name, epoch, rec, t))
            if src == "archive":
                diag["archived_used"] += 1

        # 진입(포지션) — ID 집합 차집합. 위치·창 크기와 무관.
        seen_open = set(st.get("seen_open") or [])
        cur_open = [p for p in (tr.get("open") or []) if isinstance(p, dict) and p.get("id")]
        if st.get("seen_open") is None:
            st["seen_open"] = [p["id"] for p in cur_open][-SEEN_KEEP:]
            st["open_baseline"] = True
        else:
            for pos in cur_open:
                pid = pos.get("id")
                if pid and pid not in seen_open:
                    opens.append(_open_event(market, name, epoch, pos))
            st["seen_open"] = ([p["id"] for p in cur_open][-SEEN_KEEP:])

    opens.sort(key=lambda e: (e.get("entry_ts") or "", str(e.get("key"))))
    no_fill = sum(1 for tr in tracks for r in (tr.get("settled") or []) if is_no_fill(r))
    diag["no_fill_rows"] = no_fill
    return {"events": events, "opens": opens}, base_state, diag


def commit(batch_state, delivered, when=None):
    """전달이 확인된 이벤트만 커서에 반영한 새 상태를 돌려준다.

    delivered : 방금 실제로 전달(발송 접수 또는 내부 원장 기록)된 이벤트 리스트.
    전달 실패면 `[]` 또는 실패한 부분만 빼고 넘긴다 → 다음 회차에 남은 것이 다시 나온다.
    """
    state = copy.deepcopy(batch_state or empty_state())
    state.setdefault("tracks", {})
    when = when or datetime.now(KST)
    for ev in delivered:
        st = state["tracks"].get(ev["track"])
        if st is None:
            st = state["tracks"][ev["track"]] = {"market": ev["market"], "epoch": ev["epoch"],
                                                 "seen": [], "fingerprint": {}}
        if ev.get("kind") != KIND_CLOSE:
            continue
        _remember(st, ev.get("trade_id"), ev.get("settled_at"),
                  (ev.get("exit_ts"), ev.get("pnl_pct"), ev.get("exit_reason")))
    state["committed_at"] = when.isoformat(timespec="seconds")
    return state


# ────────────────────────────────────────────────────────────── 렌더
def _fsign(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return "미확인"
    return f"{x:+.2f}"


def _price(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return "미확인"
    return f"{x:,.8g}"


def event_line(ev):
    """이벤트 한 줄 — 값은 여기서 한 번만 escape 한다."""
    label = str(ev.get("name") or ev.get("symbol") or "?")
    sym = ev.get("symbol")
    label = f"{label} ({sym})" if ev.get("name") and sym else label
    if len(label) > 60:
        label = label[:59] + "…"
    if ev.get("kind") == KIND_CLOSE:
        return (f'🔻 {esc(ev.get("track"))} 청산 <b>{esc(label)}</b> '
                f'{_fsign(ev.get("pnl_pct"))}% ({esc(ev.get("exit_reason") or "-")})')
    return (f'🔺 {esc(ev.get("track"))} 진입 <b>{esc(label)}</b> '
            f'@{_price(ev.get("price"))}')


def build_messages(events, head, max_text=MAX_TEXT, per_message=8, tail_note=None):
    """이벤트를 텔레그램 상한 이하 메시지 여러 개로 나눈다.

    head : 첫 메시지 머리. 이후 메시지는 `(2/3)` 같은 표기를 붙인다.
    반환 : 텍스트 리스트(빈 이벤트면 []). 각 조각은 max_text 이하이고 태그가 닫혀 있다.
    """
    events = list(events or [])
    if not events:
        return []
    lines = [event_line(ev) for ev in events]
    room = max(40, max_text - len(head) - 20)
    for i, line in enumerate(lines):
        if len(line) > room:                      # 한 줄이 상한을 넘으면 태그 없는 평문으로 줄인다
            plain = line.replace("<b>", "").replace("</b>", "")
            lines[i] = plain[: room - 1] + "…"
    chunks, cur, cur_len = [], [], len(head) + 1
    for i, line in enumerate(lines):
        add = len(line) + 1
        over_count = len(cur) >= per_message
        over_len = cur_len + add > max_text
        if cur and (over_count or over_len):
            chunks.append(cur)
            cur, cur_len = [], len(head) + 1
        cur.append(line)
        cur_len += add
    if cur:
        chunks.append(cur)
    total = len(chunks)
    out = []
    for idx, chunk in enumerate(chunks, 1):
        h = head if total == 1 else f"{head} ({idx}/{total})"
        body = "\n".join([h] + chunk)
        if idx == total and tail_note:
            body += "\n" + tail_note
        out.append(body)
    return out
