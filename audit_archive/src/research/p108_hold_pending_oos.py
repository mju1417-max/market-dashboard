#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P2-2 — 개발구간 적자 승격 후보를 `hold_pending_oos` 로 분리한다(2026-12-02).

왜
  P108 승격 게이트는 개발구간(DEV)의 **표본 수**만 봤고 **평균 손익의 부호**는 보지 않았다.
  그래서 개발구간 평균이 -1.07%·-0.55%·-0.17% 인 후보 3개가 3일 OOS 양수만으로 승격됐다.
  이 후보들은 "아직 검증된 것"이 아니라 "독립 미래 표본을 더 기다리는 것"이므로
  `promoted` 와 같은 자리에 두면 안 된다(자동 실전·추천 승격 차단).

무엇을 하나
  · `p108_engine.db` 에 `p108_holds` 표를 만들고, 승격 원장(p108_promotions)의
    dev.mean_net <= 0 인 후보를 `hold_pending_oos` 로 등록한다.
  · `p108_promotion_status_v` 뷰 — 후보별 **유효 상태**(promoted / hold_pending_oos / released).
  · `research/state/p108_hold_pending_oos.jsonl` 미러(감사 추적).
  · 해제는 자동이 아니다. 독립 OOS(등록 이후 새 날짜 ≥ 3일, 새 청산 ≥ 20건)를 확인한 뒤
    `--release <cand_id>` 로만 푼다(사람이 근거를 남긴다).

사용
  python3 research/p108_hold_pending_oos.py --sync      # 등록·갱신
  python3 research/p108_hold_pending_oos.py --list      # 현황
  python3 research/p108_hold_pending_oos.py --release <cand_id> --note "..."
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time

WS = "/workspace"
DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "p108_engine.db")
MIRROR = os.path.join(WS, "research", "state", "p108_hold_pending_oos.jsonl")
STATUS = "hold_pending_oos"


def _ro(path=DB):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    c.row_factory = sqlite3.Row
    return c


def _rw(path=DB):
    c = sqlite3.connect(path, timeout=20.0)
    c.row_factory = sqlite3.Row
    return c


def now_kst():
    # 컨테이너 로컬 시간대가 이미 KST다(2026-12-02 `date` 실측). +9h 를 더하지 않는다.
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())


DDL = """
CREATE TABLE IF NOT EXISTS p108_holds(
  cand_id TEXT PRIMARY KEY,
  family TEXT,
  spec TEXT,
  status TEXT NOT NULL,
  reason TEXT NOT NULL,
  dev_mean_net REAL,
  dev_n INTEGER,
  dev_days INTEGER,
  oos_mean_net REAL,
  oos_n INTEGER,
  oos_days INTEGER,
  conds_json TEXT,
  detail_json TEXT,
  registered_at TEXT,
  updated_at TEXT,
  released_at TEXT,
  release_note TEXT
);
CREATE VIEW IF NOT EXISTS p108_promotion_status_v AS
SELECT p.cand_id,
       p.promoted_at,
       p.status AS status_raw,
       CASE WHEN h.status = 'hold_pending_oos' THEN 'hold_pending_oos'
            WHEN h.status = 'released' THEN 'promoted_released'
            ELSE p.status END AS status_effective,
       h.reason AS hold_reason,
       h.dev_mean_net, h.oos_mean_net, h.registered_at, h.released_at
FROM p108_promotions p
LEFT JOIN p108_holds h ON h.cand_id = p.cand_id;
"""


def ensure(conn):
    for stmt in DDL.split(";"):
        s = stmt.strip()
        if s:
            conn.execute(s)
    conn.commit()


def candidates(conn):
    """승격 원장에서 개발구간 평균이 0 이하인 후보를 찾는다(원장 값 그대로)."""
    out = []
    for r in conn.execute("select cand_id, family, conds_json, metrics_json, promoted_at from p108_promotions"):
        try:
            m = json.loads(r["metrics_json"] or "{}")
        except Exception:
            continue
        dev = m.get("dev") or {}
        oos = m.get("oos") or {}
        dn = dev.get("mean_net")
        if dn is None:
            continue
        if float(dn) <= 0:
            out.append(dict(cand_id=r["cand_id"], family=r["family"], spec=m.get("spec"),
                            dev_mean_net=dn, dev_n=dev.get("n"), dev_days=dev.get("n_days"),
                            oos_mean_net=oos.get("mean_net"), oos_n=oos.get("n"), oos_days=oos.get("n_days"),
                            conds_json=r["conds_json"], promoted_at=r["promoted_at"],
                            dev=dev, oos=oos))
    return out


def sync(path=DB, mirror=MIRROR):
    conn = _rw(path)
    ensure(conn)
    found = candidates(conn)
    added, updated = 0, 0
    for c in found:
        row = conn.execute("select status from p108_holds where cand_id=?", (c["cand_id"],)).fetchone()
        detail = json.dumps(dict(dev=c["dev"], oos=c["oos"], basis="p108_promotions.metrics_json"),
                            ensure_ascii=False)
        if row is None:
            conn.execute(
                "insert into p108_holds(cand_id,family,spec,status,reason,dev_mean_net,dev_n,dev_days,"
                "oos_mean_net,oos_n,oos_days,conds_json,detail_json,registered_at,updated_at)"
                " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (c["cand_id"], c["family"], c["spec"], STATUS, "dev_mean_not_positive",
                 c["dev_mean_net"], c["dev_n"], c["dev_days"], c["oos_mean_net"], c["oos_n"], c["oos_days"],
                 c["conds_json"], detail, now_kst(), now_kst()))
            added += 1
        else:
            if row["status"] == "released":
                continue
            conn.execute(
                "update p108_holds set dev_mean_net=?, dev_n=?, dev_days=?, oos_mean_net=?, oos_n=?,"
                " oos_days=?, detail_json=?, updated_at=? where cand_id=?",
                (c["dev_mean_net"], c["dev_n"], c["dev_days"], c["oos_mean_net"], c["oos_n"], c["oos_days"],
                 detail, now_kst(), c["cand_id"]))
            updated += 1
    conn.commit()
    rows = [dict(r) for r in conn.execute("select * from p108_holds order by registered_at")]
    conn.close()
    if mirror:
        os.makedirs(os.path.dirname(mirror), exist_ok=True)
        with open(mirror, "a", encoding="utf-8") as f:
            f.write(json.dumps({"at": now_kst(), "event": "sync", "added": added, "updated": updated,
                                "holds": rows}, ensure_ascii=False) + "\n")
    return dict(added=added, updated=updated, holds=rows)


def list_holds(path=DB):
    conn = _ro(path)
    try:
        rows = [dict(r) for r in conn.execute("select * from p108_holds order by registered_at")]
        eff = [dict(r) for r in conn.execute("select * from p108_promotion_status_v order by promoted_at")]
    except sqlite3.OperationalError:
        rows, eff = [], []
    conn.close()
    return dict(holds=rows, promotion_status=eff)


def release(cand_id, note, path=DB):
    conn = _rw(path)
    ensure(conn)
    conn.execute("update p108_holds set status='released', released_at=?, release_note=?, updated_at=?"
                 " where cand_id=?", (now_kst(), note, now_kst(), cand_id))
    conn.commit()
    n = conn.total_changes
    conn.close()
    return n > 0


def is_blocked(conn, cand_id):
    """엔진이 승격 직전에 부르는 판정 — 표가 없으면 막지 않는다(구형 DB 호환)."""
    try:
        row = conn.execute("select status from p108_holds where cand_id=?", (cand_id,)).fetchone()
    except sqlite3.OperationalError:
        return False
    if not row:
        return False
    st = row[0] if not isinstance(row, sqlite3.Row) else row["status"]
    return st == STATUS


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sync", action="store_true")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--release")
    ap.add_argument("--note", default="")
    ap.add_argument("--db", default=DB)
    a = ap.parse_args()
    if a.sync:
        r = sync(a.db)
        print(json.dumps({"added": r["added"], "updated": r["updated"],
                          "holds": [{k: h[k] for k in ("cand_id", "spec", "status", "dev_mean_net",
                                                       "oos_mean_net", "oos_n")} for h in r["holds"]]},
                         ensure_ascii=False, indent=1))
    elif a.release:
        ok = release(a.release, a.note or "manual release", a.db)
        print(json.dumps({"released": ok, "cand_id": a.release, "note": a.note}, ensure_ascii=False))
    else:
        print(json.dumps(list_holds(a.db), ensure_ascii=False, indent=1, default=str))
