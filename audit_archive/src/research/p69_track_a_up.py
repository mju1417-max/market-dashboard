#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_a_up.py — 제69차 트랙A 4항(지시 4): UP 자가발전 단계적 연결 **준비 패키지**.

GPT 지시 4항(완료 기준 3)의 준비물을 실측으로 만든다. **원본은 수정하지 않는다.**
  ① 원본 상태(SQLite `prod_state`) SHA-256 + 백업안(전체 DB 사본 + 상태 JSON 덤프)
  ② `prod_markets=["UP","KR","US"]` 변경 diff(SQL) 와 격리 시험 + 즉시 원복 SQL
  ③ 최초 24시간 추적 지표(실행시간·시장별 단계 지연·예산 소진·`shadow_evaluations` 이력) 추적기
  ④ "신규 전략 자동 승격 금지, 기존 등록 모델의 연구용 전진평가만" 경계 확인(코드 근거)

주의: 계획서의 경로 `state/prod_state.json` 은 **존재하지 않는다**. 실제 저장소는
`scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db` 의 `prod_state(market,key,value,updated_at)`
표다(코드 `production_connected.py:704,741` 이 이 표를 읽고, 없으면 `["KR","US"]` 기본값을 쓴다).
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
WORK = R / ".p69_track_a" / "up"
KST = timezone(timedelta(hours=9))
SD_ACTION = next((WS / "scheduled-actions").glob("*자가발전-패턴-연구"))
KDB = SD_ACTION / "state" / "knowledge.db"
CODE = R / "production_connected.py"
PLAN_PATH_MISSING = SD_ACTION / "state" / "prod_state.json"


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def kst_iso(dt):
    return dt.astimezone(KST).isoformat(timespec="seconds")


APPLY_SQL = """-- research/.p69_track_a/up/apply_up_prod.sql  (승인 후 실행)
-- UP 을 자가발전 prod 순환에 넣는다. GLOBAL 상태 1행만 추가하며 코드는 건드리지 않는다.
BEGIN IMMEDIATE;
INSERT INTO prod_state(market, key, value, updated_at)
VALUES('GLOBAL', 'prod_markets', '["UP","KR","US"]', '<<NOW>>')
ON CONFLICT(market, key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at;
COMMIT;
"""

ROLLBACK_SQL = """-- research/.p69_track_a/up/rollback_up_prod.sql  (문제 발생 시 즉시 원복)
BEGIN IMMEDIATE;
DELETE FROM prod_state WHERE market='GLOBAL' AND key='prod_markets';
COMMIT;
"""

BACKUP_SH = r'''#!/bin/sh
# research/.p69_track_a/up/backup_prod_state.sh — 적용 전 백업(승인 후 실행)
# 사용: sh research/.p69_track_a/up/backup_prod_state.sh
set -eu
WS="${1:-/workspace}"
DB="$WS/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
OUT="$WS/research/.p69_track_a/up/backup"
TS=$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$OUT"
python3 - "$DB" "$OUT/knowledge_pre_p69_$TS.db" "$OUT/prod_state_pre_p69_$TS.json" <<'PY'
import json, sqlite3, sys
src, dst, js = sys.argv[1], sys.argv[2], sys.argv[3]
s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
d = sqlite3.connect(dst)
s.backup(d)
d.close()
rows = [dict(zip(("market", "key", "value", "updated_at"), r))
        for r in s.execute("select market,key,value,updated_at from prod_state order by market,key")]
s.close()
open(js, "w", encoding="utf-8").write(json.dumps(rows, ensure_ascii=False, indent=1))
print("backup_db=%s" % dst)
print("backup_state=%s rows=%d" % (js, len(rows)))
PY
'''

TRACKER = r'''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p69_track_a/up/track_up_prod.py — UP prod 연결 후 최초 24시간 추적.

읽기 전용(`mode=ro`)으로 `knowledge.db` 를 조회해 다음을 남긴다.
  · 시장별·단계별 실행 횟수/누적·중앙 실행시간(sec)  ← `prod_runs`
  · 시장별 마지막 단계 시각과 '단계 지연'(지금−마지막 실행)  ← `prod_state.last_scan_at`
  · UP prod 첫 실행 이후 경과와 회차 수(연결이 실제로 도는지)
  · 예산 소진/중단: `prod_runs.status` 분포 + rotation 예산(`research_runs`/`rotation_runs` status)
  · `shadow_evaluations` 이력(무엇을 언제 어떤 근거로 평가했는지) 및 `prod_shadow.status` 변화
사용: python3 research/.p69_track_a/up/track_up_prod.py [--since ISO] [--json PATH]
"""
import argparse
import json
import sqlite3
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
KDB = next((WS / "scheduled-actions").glob("*자가발전-패턴-연구")) / "state" / "knowledge.db"
MARKETS = ("UP", "KR", "US")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default=None, help="ISO(기본: 24시간 전)")
    ap.add_argument("--json", default=str(Path(__file__).resolve().parent / "up_prod_track.json"))
    args = ap.parse_args()
    since = args.since or (datetime.now(KST) - timedelta(hours=24)).isoformat(timespec="seconds")
    c = sqlite3.connect("file:%s?mode=ro" % KDB, uri=True)
    c.execute("pragma query_only=1")
    out = dict(at=datetime.now(KST).isoformat(timespec="seconds"), since=since,
               prod_markets=(c.execute("select value from prod_state where market='GLOBAL' and key='prod_markets'")
                             .fetchone() or [None])[0],
               has_prod_markets_row=bool(c.execute("select 1 from prod_state where market='GLOBAL'"
                                                   " and key='prod_markets'").fetchone()))
    runs = []
    for market, stage, status, sec, at, detail in c.execute(
            "select market, stage, status, sec, at, detail_json from prod_runs where at>=? order by at", (since,)):
        runs.append(dict(market=market, stage=stage, status=status, sec=sec, at=at, detail=detail))
    by = {}
    for r in runs:
        k = "%s|%s" % (r["market"], r["stage"])
        by.setdefault(k, []).append(r)
    stats = {}
    for k, rows in sorted(by.items()):
        secs = [r["sec"] for r in rows if isinstance(r["sec"], (int, float))]
        stats[k] = dict(runs=len(rows), sec_p50=(round(statistics.median(secs), 2) if secs else None),
                        sec_max=(round(max(secs), 2) if secs else None),
                        status={s: sum(1 for r in rows if r["status"] == s) for s in set(x["status"] for x in rows)},
                        last_at=rows[-1]["at"])
    out["runs_by_market_stage"] = stats
    out["markets_seen"] = sorted({r["market"] for r in runs})
    out["up_runs"] = sum(1 for r in runs if r["market"] == "UP")
    # 단계 지연
    lag = {}
    for market in MARKETS:
        row = c.execute("select value from prod_state where market=? and key='last_scan_at'", (market,)).fetchone()
        if row and row[0]:
            try:
                age = (datetime.now(KST) - datetime.fromisoformat(row[0])).total_seconds() / 3600.0
            except Exception:
                age = None
            lag[market] = dict(last_scan_at=row[0], age_h=(round(age, 2) if age is not None else None))
        else:
            lag[market] = dict(last_scan_at=None, age_h=None)
    out["stage_lag"] = lag
    # 예산 소진(회전 러너 status)
    try:
        out["rotation_status_24h"] = {s: n for s, n in c.execute(
            "select status, count(*) from rotation_runs where started_at>=? group by 1", (since,))}
    except sqlite3.Error as exc:
        out["rotation_status_24h"] = "error:%s" % exc
    # 평가 이력
    try:
        ev = [dict(zip(("shadow_id", "evaluated_at", "n_labelled", "n_tp", "precision", "mean_net",
                        "verdict", "reason", "metrics", "source"), r)) for r in c.execute(
            "select shadow_id, evaluated_at, n_labelled, n_tp, precision, mean_net, verdict, reason,"
            " metrics_json, source from shadow_evaluations where evaluated_at>=? order by evaluated_at", (since,))]
        out["shadow_evaluations"] = dict(rows=len(ev), sample=ev[:5])
    except sqlite3.Error as exc:
        out["shadow_evaluations"] = "error:%s" % exc
    out["prod_shadow"] = [dict(zip(("prod_id", "market", "shadow_id", "rule_id", "registered_at",
                                    "status", "last_scanned_ts", "fee_pct"), r))
                          for r in c.execute("select prod_id, market, shadow_id, rule_id, registered_at,"
                                             " status, last_scanned_ts, fee_pct from prod_shadow")]
    out["promotion_boundary"] = ("자동 승격 없음 확인 필요: shadow_registry/ prod_shadow 에 새 승격이 생기면 경계 위반"
                                 " (지시 4항: 신규 전략 자동 승격 금지, 기존 등록 모델 연구용 전진평가만)")
    c.close()
    Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("prod_markets", "has_prod_markets_row", "markets_seen", "up_runs",
                                          "stage_lag")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
'''


def state_rows(path: Path) -> list:
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    try:
        return [dict(zip(("market", "key", "value", "updated_at"), r))
                for r in c.execute("select market,key,value,updated_at from prod_state order by market,key")]
    finally:
        c.close()


def prepare() -> dict:
    WORK.mkdir(parents=True, exist_ok=True)
    (WORK / "apply_up_prod.sql").write_text(APPLY_SQL.replace("<<NOW>>", now_iso()), encoding="utf-8")
    (WORK / "rollback_up_prod.sql").write_text(ROLLBACK_SQL, encoding="utf-8")
    (WORK / "backup_prod_state.sh").write_text(BACKUP_SH, encoding="utf-8")
    (WORK / "track_up_prod.py").write_text(TRACKER, encoding="utf-8")
    rows = state_rows(KDB)
    out = dict(prepared_at=now_iso(),
               plan_path=dict(expected=str(PLAN_PATH_MISSING.relative_to(WS)),
                              exists=PLAN_PATH_MISSING.exists(),
                              actual=str(KDB.relative_to(WS))),
               knowledge_db=dict(path=str(KDB.relative_to(WS)), bytes=KDB.stat().st_size,
                                 sha256=sha256(KDB), mtime=kst_iso(datetime.fromtimestamp(KDB.stat().st_mtime, KST))),
               prod_state_rows=rows, prod_state_count=len(rows),
               has_prod_markets_row=any(r["market"] == "GLOBAL" and r["key"] == "prod_markets" for r in rows),
               effective_default=("[\"KR\",\"US\"]" if not any(r["market"] == "GLOBAL" and r["key"] == "prod_markets"
                                                              for r in rows) else "state"),
               code_evidence=None)
    # 코드 근거(읽기만)
    src = CODE.read_text(encoding="utf-8").splitlines()
    ev = []
    for i, line in enumerate(src, 1):
        if "prod_markets" in line:
            ev.append(dict(line=i, text=line.strip()[:160]))
    out["code_evidence"] = ev
    # 격리 시험: prod_state 표만 있는 작은 DB 에서 적용→확인→원복→확인
    sb = WORK / "sandbox"
    if sb.exists():
        shutil.rmtree(sb, ignore_errors=True)
    sb.mkdir(parents=True)
    sdb = sb / "prod_state.db"
    c = sqlite3.connect(str(sdb))
    c.execute("create table prod_state(market text not null, key text not null, value text,"
              " updated_at text not null, primary key(market,key))")
    c.executemany("insert into prod_state values(?,?,?,?)",
                  [(r["market"], r["key"], r["value"], r["updated_at"]) for r in rows])
    c.commit()
    c.close()
    apply_sql = (WORK / "apply_up_prod.sql").read_text(encoding="utf-8")
    rollback_sql = (WORK / "rollback_up_prod.sql").read_text(encoding="utf-8")
    c = sqlite3.connect(str(sdb))
    c.executescript(apply_sql)
    c.commit()
    after_apply = [dict(zip(("market", "key", "value"), r))
                   for r in c.execute("select market,key,value from prod_state where market='GLOBAL'")]
    c.executescript(rollback_sql)
    c.commit()
    after_rollback = [dict(zip(("market", "key", "value"), r))
                      for r in c.execute("select market,key,value from prod_state where market='GLOBAL'")]
    n_after = c.execute("select count(*) from prod_state").fetchone()[0]
    c.close()
    pm_rows = [r for r in after_apply if r["key"] == "prod_markets"]
    pm_after_rb = [r for r in after_rollback if r["key"] == "prod_markets"]
    out["sandbox_test"] = dict(applied=after_apply, rollback=after_rollback, rows_after=dict(n=n_after,
                                                                                             before=len(rows)),
                               apply_ok=(len(pm_rows) == 1 and json.loads(pm_rows[0]["value"]) == ["UP", "KR", "US"]),
                               rollback_ok=(pm_after_rb == [] and n_after == len(rows)))
    # 추적기 1회 실행(읽기 전용, 현재 24h 기준)
    p = subprocess.run([sys.executable, str(WORK / "track_up_prod.py")], capture_output=True, text=True)
    trk = {}
    try:
        trk = json.loads((WORK / "up_prod_track.json").read_text(encoding="utf-8"))
    except Exception:
        pass
    out["tracker"] = dict(rc=p.returncode, stdout=(p.stdout or "")[-500:], stderr=(p.stderr or "")[-300:],
                          baseline=dict(prod_markets=trk.get("prod_markets"),
                                        markets_seen=trk.get("markets_seen"), up_runs=trk.get("up_runs"),
                                        stage_lag=trk.get("stage_lag"),
                                        runs=trk.get("runs_by_market_stage"),
                                        rotation=trk.get("rotation_status_24h"),
                                        shadow_evaluations=trk.get("shadow_evaluations")))
    out["files"] = [str((WORK / f).relative_to(WS)) for f in
                    ("apply_up_prod.sql", "rollback_up_prod.sql", "backup_prod_state.sh", "track_up_prod.py")]
    out["expected_effect"] = dict(
        cycle="5단계×3시장=15회 × 30분 = 7.5시간(한 시장 완전 순환)",
        up_share="UP 몫 1/3 (기존 KR·US 7.5시간 주기는 유지)",
        first_24h_check="추적기로 시장별 단계 실행 횟수·sec·단계지연·예산·shadow_evaluations 를 24시간 수집",
        rollback="python3 -c 로 rollback_up_prod.sql 실행 또는 GLOBAL/prod_markets 행 삭제(원복 시 코드 기본값 [KR,US] 복귀)")
    out["boundary"] = dict(auto_promotion_not_allowed=True,
                           allowed="기존 등록 모델의 연구용 전진평가만",
                           code_check=("production_connected.py 의 stage_shadow_evaluate 가 prod_shadow.status 만 갱신하고"
                                       " shadow_evaluations 에 행을 남기지 않는 결함은 지시 4항의 '평가 이력 저장' 요구와"
                                       " 함께 고칠 항목(제68차 보고 6항 #3과 동일)"))
    return out


def main() -> int:
    res = dict(task="제69차 트랙A 4항 UP prod 연결 준비", run_at=now_iso())
    res["prepare"] = prepare()
    (WORK / "up_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                          encoding="utf-8")
    p = res["prepare"]
    print(json.dumps(dict(has_row=p["has_prod_markets_row"], db=p["knowledge_db"]["sha256"][:16],
                          sandbox=p["sandbox_test"], tracker_rc=p["tracker"]["rc"],
                          baseline_marks=p["tracker"]["baseline"]["markets_seen"]),
                     ensure_ascii=False, indent=1, default=str))
    print("wrote", WORK / "up_results.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
