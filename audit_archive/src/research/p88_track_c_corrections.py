#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p88_track_c_corrections.py — 제88차 트랙C 4항: 기존 기록 **정정 대장 연결**.

두 가지를 고친다(원본 행은 손대지 않는다 — append-only).

1) `decision_lag_s` 기존 9행
   · 사전등록 Shadow 원장(`prospective_shadow.db`)의 9행은 `decision_lag_s=98.1`(설계 상수)로
     기록됐다. 87차에 신규 행은 실측으로 고쳤지만 기존 9행은 append-only 원칙으로 그대로 뒀다.
   · 88차는 **그 9행에 정정 기록을 연결**한다: 실측(`decision_at − first_received_at`)과 근거.
     ledger 행은 UPDATE 하지 않는다(`lag_correction` 테이블만 추가).

2) KR 66건 신호일
   · 86차 보고서는 KR S16 신호 66건을 "11-25 15:30 신호"로 적었다. 실제 신호 시각(`signal_ts`)은
     **11-23 15:56 28건 + 11-24 15:54 38건**이다(재생 시각 `recommend_ts` 는 11-24 14:39 / 11-25 07:32).
   · 원장 `recommendation` 은 그대로 두고, `correction_record`(scope='signal_date')에 66행을 연결한다.

사용
  python3 research/p88_track_c_corrections.py --apply
  python3 research/p88_track_c_corrections.py --report
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import rec_ledger as R  # noqa: E402

KST = timezone(timedelta(hours=9))
SHADOW_DB = ROOT / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
REC_DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
OUT_DIR = ROOT / "research" / ".p88_track_c" / "artifacts"

LAG_SCHEMA = """
CREATE TABLE IF NOT EXISTS lag_correction(
  corr_id     INTEGER PRIMARY KEY AUTOINCREMENT,
  ledger_id   INTEGER NOT NULL,
  at          TEXT NOT NULL,
  field       TEXT NOT NULL,
  original_value TEXT,
  corrected_value TEXT,
  method      TEXT NOT NULL,
  evidence    TEXT,
  reason      TEXT NOT NULL,
  created_at  TEXT NOT NULL,
  UNIQUE(ledger_id, field)
);
CREATE TRIGGER IF NOT EXISTS trg_lagcorr_no_update BEFORE UPDATE ON lag_correction
BEGIN SELECT RAISE(ABORT,'append_only:lag_correction'); END;
CREATE TRIGGER IF NOT EXISTS trg_lagcorr_no_delete BEFORE DELETE ON lag_correction
BEGIN SELECT RAISE(ABORT,'append_only:lag_correction'); END;
CREATE VIEW IF NOT EXISTS v_lag_corrected AS
SELECT l.ledger_id, l.market, l.symbol, l.strategy_id, l.decision_at, l.first_received_at,
       l.decision_lag_s AS recorded_lag_s,
       c.corrected_value AS measured_lag_s, c.method, c.evidence
FROM ledger l LEFT JOIN lag_correction c ON c.ledger_id=l.ledger_id AND c.field='decision_lag_s';
"""


def _iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def _parse_ts(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    s = str(v)
    try:
        return int(float(s))
    except Exception:
        pass
    try:
        return int(datetime.fromisoformat(s).timestamp())
    except Exception:
        return None


def _connect(path, must_exist=True):
    if must_exist and not Path(path).exists():
        raise FileNotFoundError(path)
    con = sqlite3.connect(str(path))
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=20000")
    return con


def lag_corrections(shadow_db=SHADOW_DB, *, apply=True, now=None):
    """기존 9행(설계 상수 98.1)에 실측 지연 정정을 연결한다. 반환: 결과 dict."""
    now = int(now or time.time())
    con = _connect(shadow_db)
    out = dict(db=str(shadow_db), table="lag_correction", rows=[], inserted=0, already=0,
               ledger_unchanged=None, at=_iso(now))
    try:
        if apply:
            con.executescript(LAG_SCHEMA)
            con.commit()
        before = [dict(r) for r in con.execute(
            "SELECT ledger_id, decision_at, first_received_at, decision_lag_s FROM ledger ORDER BY ledger_id")]
        cols = {r[1] for r in con.execute("PRAGMA table_info(ledger)")}
        sources = ({int(r[0]): r[1] for r in con.execute(
            "SELECT ledger_id, decision_lag_source FROM ledger")} if "decision_lag_source" in cols else {})
        for row in before:
            lid = int(row["ledger_id"])
            d0, d1 = _parse_ts(row["decision_at"]), _parse_ts(row["first_received_at"])
            # 실측 지연 = 판단시각 − 최초 수신시각 (87차 보고와 같은 정의)
            measured = None if (d0 is None or d1 is None) else int(d0 - d1)
            rec = dict(ledger_id=lid, decision_at=row["decision_at"],
                       first_received_at=row["first_received_at"],
                       recorded_lag_s=row["decision_lag_s"], measured_lag_s=measured,
                       lag_source=sources.get(lid))
            already_measured = sources.get(lid) == "measured"
            if (apply and measured is not None and row["decision_lag_s"] is not None
                    and not already_measured):
                cur = con.execute(
                    "INSERT OR IGNORE INTO lag_correction(ledger_id,at,field,original_value,"
                    "corrected_value,method,evidence,reason,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                    (lid, _iso(now), "decision_lag_s", str(row["decision_lag_s"]), str(measured),
                     "measured",
                     "decision_at − first_received_at (%s → %s)" % (row["decision_at"], row["first_received_at"]),
                     "설계 상수(98.1초 fast lag)를 실제 지연 필드에 기록한 결함 — 87차에 신규 행만 수정, "
                     "기존 9행은 append-only 원칙으로 보존하고 정정 기록만 연결한다", _iso(now)))
                out["inserted"] += cur.rowcount
                if cur.rowcount == 0:
                    out["already"] += 1
            out["rows"].append(rec)
        con.commit()
        after = [dict(r) for r in con.execute(
            "SELECT ledger_id, decision_at, first_received_at, decision_lag_s FROM ledger ORDER BY ledger_id")]
        out["ledger_unchanged"] = (before == after)
        out["summary"] = dict(n=len(before),
                              recorded_const=sorted({r["decision_lag_s"] for r in before
                                                     if r["decision_lag_s"] is not None}),
                              measured_values=[r["measured_lag_s"] for r in out["rows"]])
    finally:
        con.close()
    return out


def kr_signal_date_corrections(rec_db=REC_DB, *, apply=True, now=None):
    """KR 66건의 신호일을 signal_ts 로 재계산해 정정 대장에 연결한다(원본 무변경)."""
    now = int(now or time.time())
    con = _connect(rec_db)
    out = dict(db=str(rec_db), inserted=0, already=0, by_date={}, at=_iso(now),
               original_claim="2026-11-25 15:30 (86차 보고서 표기)",
               method="recomputed(source=recommendation.signal_ts)")
    try:
        if apply:
            added = R.ensure_schema(con)
            out["schema_columns_added"] = added
        rows = con.execute(
            "SELECT rec_id, signal_ts, recommend_ts, date(signal_ts,'unixepoch','+9 hours') AS d,"
            " date(recommend_ts,'unixepoch','+9 hours') AS rd, strategy"
            " FROM recommendation WHERE market='KR' ORDER BY signal_ts, rec_id").fetchall()
        for r in rows:
            d = r["d"]
            out["by_date"][d] = out["by_date"].get(d, 0) + 1
            if not apply:
                continue
            cur = con.execute(
                "INSERT OR IGNORE INTO correction_record(at,scope,target_key,field,original_value,"
                "corrected_value,method,evidence,reason,source_table,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (_iso(now), "signal_date", r["rec_id"], "signal_date", "2026-11-25", d, "recomputed",
                 "signal_ts=%d (%s KST) · recommend(재생)=%s KST" % (r["signal_ts"], d, r["rd"]),
                 "86차 보고서가 KR S16 66건을 '11-25 15:30 신호'로 적었다 — 실제 신호 시각은 "
                 "11-23 15:56 28건 + 11-24 15:54 38건이다(재생 시각을 신호일로 오독).",
                 "recommendation", _iso(now)))
            out["inserted"] += cur.rowcount
            if cur.rowcount == 0:
                out["already"] += 1
        con.commit()
        out["n"] = len(rows)
        out["corrections_total"] = con.execute("SELECT COUNT(*) FROM correction_record").fetchone()[0]
        out["view_by_date"] = [dict(r) for r in con.execute(
            "SELECT signal_date_kst, COUNT(*) AS n FROM v_signal_date WHERE market='KR'"
            " GROUP BY 1 ORDER BY 1")]
    finally:
        con.close()
    return out


def report(rec_db=REC_DB, shadow_db=SHADOW_DB):
    out = {}
    try:
        con = _connect(rec_db)
        out["rec_corrections"] = R.corrections_summary(con)
        out["kr_signal_dates"] = [dict(r) for r in con.execute(
            "SELECT signal_date_kst, COUNT(*) AS n FROM v_signal_date WHERE market='KR' GROUP BY 1 ORDER BY 1")]
        con.close()
    except Exception as exc:
        out["rec_error"] = "%s:%s" % (type(exc).__name__, exc)
    try:
        con = _connect(shadow_db)
        out["lag_corrected"] = [dict(r) for r in con.execute(
            "SELECT ledger_id, recorded_lag_s, measured_lag_s, method FROM v_lag_corrected ORDER BY ledger_id")]
        con.close()
    except Exception as exc:
        out["lag_error"] = "%s:%s" % (type(exc).__name__, exc)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--shadow-db", default=str(SHADOW_DB))
    ap.add_argument("--rec-db", default=str(REC_DB))
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    if not (a.apply or a.report):
        a.report = True
    res = {}
    if a.apply:
        res["lag"] = lag_corrections(a.shadow_db, apply=True)
        res["kr"] = kr_signal_date_corrections(a.rec_db, apply=True)
    if a.report:
        res["report"] = report(a.rec_db, a.shadow_db)
    txt = json.dumps(res, ensure_ascii=False, indent=1)
    out = Path(a.out) if a.out else (OUT_DIR / "corrections.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(txt, encoding="utf-8")
    print(json.dumps({k: (v if not isinstance(v, dict) else
                          {kk: vv for kk, vv in v.items() if kk not in ("rows",)})
                      for k, v in res.items()}, ensure_ascii=False, indent=1)[:4000])
    print("saved:", out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
