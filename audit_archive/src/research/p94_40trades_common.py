#!/usr/bin/env python3
"""94차 추가 40건 원장 해부 — 공통 로더 (읽기 전용).

전진검증 장부(UP)는 state/forward_trades_{track}.json 의 closed(최근 600건) +
state/forward_trades_closed_archive.jsonl(창 밖으로 밀려난 확정행) 두 곳에 나뉘어 있다.
이 모듈은 두 곳을 id 기준으로 합쳐 '한 시점의 장부 상태'를 재구성한다.

경계: 어떤 파일도 쓰지 않는다. DB 는 mode=ro 만 연다.
"""
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FT_STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
KST = timezone(timedelta(hours=9))

# GPT 12:19 감사가 고정한 두 컷 (research 캐시 스냅숏)
CUT_PREV = "2026-11-27T09:00:20"   # 93차 감사 시점 research 캐시 (신호 1,578 · 청산 1,473)
CUT_AUDIT = "2026-11-27T11:30:17"  # 12:19 감사가 본 research 캐시 (청산 1,513 · 승리 663)


def _load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def upsert(rows, row):
    rid = row["id"]
    # 같은 id 면 더 많은 필드를 가진 쪽(파일 쪽)을 남긴다.
    old = rows.get(rid)
    if old is None or len(row) > len(old):
        rows[rid] = row


def load_up_ledger():
    """UP 전진검증 장부 전체(id 기준 유일)와 트랙별 stats 를 돌려준다."""
    rows, stats = {}, {}
    for t in ("gen2", "gen3", "zvol"):
        p = os.path.join(FT_STATE, f"forward_trades_{t}.json")
        if not os.path.exists(p):
            continue
        d = _load(p)
        stats[d.get("track") or t] = d.get("stats") or {}
        for c in d.get("closed") or []:
            upsert(rows, c)
        # open/pending 은 청산 대상이 아니므로 별도 반환
        stats.setdefault("_open", {})[d.get("track") or t] = len(d.get("open") or [])
    ap = os.path.join(FT_STATE, "forward_trades_closed_archive.jsonl")
    n_arch = 0
    with open(ap, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            n_arch += 1
            upsert(rows, d)
    closed = {k: v for k, v in rows.items() if v.get("status") == "closed"}
    others = {k: v for k, v in rows.items() if v.get("status") != "closed"}
    return {"rows": rows, "closed": closed, "non_closed": others, "stats": stats,
            "archive_lines": n_arch}


def settled_at(row):
    return row.get("settled_at") or ""


def cohort(closed, lo, hi):
    out = []
    for v in closed.values():
        s = settled_at(v)
        if (lo is None or s > lo) and (hi is None or s <= hi):
            out.append(v)
    out.sort(key=lambda r: settled_at(r))
    return out


def gross_pnl(row):
    """비용 차감 전 손익(%). entry_price → exit_price 단순 수익률."""
    ep, xp = row.get("entry_price"), row.get("exit_price")
    if not ep or not xp:
        return None
    return (xp / ep - 1.0) * 100.0


def net_from_prices(row):
    """net_entry_price 를 쓴 재계산 순손익(%). 매도측 비용은 종목별 roundtrip_cost_pct 로 역산."""
    ne, xp = row.get("net_entry_price"), row.get("exit_price")
    rt = row.get("roundtrip_cost_pct")
    if not ne or not xp or rt is None:
        return None
    # net_entry = entry*(1+fee_buy).  왕복비용 rt = fee_buy+fee_sell (여기선 좌우 동일 가정)
    fee = (rt / 100.0) / 2.0
    return ((xp * (1 - fee)) / ne - 1.0) * 100.0


def candle_conn(prefer_replica=True):
    src = os.path.join(UP_STATE, "upbit_1m.db")
    rep = os.path.join(UP_STATE, "upbit_1m.replica.db")
    path = src
    if prefer_replica and os.path.exists(rep):
        # 복제본이 30분 이내면 사용(수집기와 잠금 충돌 방지)
        if datetime.now().timestamp() - os.path.getmtime(rep) < 1800:
            path = rep
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    conn.execute("PRAGMA query_only=1")
    conn.row_factory = None
    return conn, os.path.basename(path)


def kst_dt(s):
    """'2026-11-27T09:06:00' 또는 '+09:00' 붙은 문자열 → naive KST datetime."""
    if not s:
        return None
    s = s.replace("+09:00", "")
    if "." in s:
        s = s.split(".")[0]
    return datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")


def utc_key(dt_kst):
    """candles_1m.ts_utc 는 'YYYY-MM-DDTHH:MM:SS' UTC 문자열."""
    return (dt_kst - timedelta(hours=9)).strftime("%Y-%m-%dT%H:%M:%S")
