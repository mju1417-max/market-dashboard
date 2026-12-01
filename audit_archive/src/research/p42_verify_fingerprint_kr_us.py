#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p42_verify_fingerprint_kr_us.py — 42차 P1-B: KR·US **실제 입력 지문** 생성·변경 검증.

질문
  1) 운영 원장(`state/knowledge.db`)의 KR·US 최근 정규 rotate 회차가 입력 지문 기준값을 **실제로 만들었나**?
  2) 격리 사본에서 KR·US 각각 DEV 입력을 바꾸면 새 run_key 가 발급되고 **재평가**가 일어나나?
  3) DEV 밖(백필·정정) 입력 변경은 평가 입력(run_key)에 영향을 주나 — 규칙이 코드와 맞나?

경계
  · 운영 원장은 `mode=ro` 로 **읽기만** 한다.
  · 실제 rotate 는 **격리 사본**(`.p42fp/<market>/knowledge.db`)에서만 돌린다. 운영 1분봉 DB 도 mode=ro.
  · 사본은 시장별로 따로 쓴다(KR·US 가 서로의 상태를 오염시키지 않는다).

사용
  python3 research/p42_verify_fingerprint_kr_us.py --json research/test_results/p42_fingerprint_kr_us.json
"""
from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
PROD = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
OUTDIR = RES / ".p42fp"


def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=25)
    c.execute("PRAGMA temp_store=MEMORY")
    return c


def prod_state(market):
    """운영 원장에서 그 시장의 지문/회차 상태를 읽는다(쓰기 없음)."""
    out = dict(market=market)
    c = ro(PROD)
    try:
        rows = c.execute("select key, value, updated_at from research_meta where market=? and key like 'input_digest:%'",
                         (market,)).fetchall()
        out["input_digest_rows"] = [dict(key=r[0], value=json.loads(r[1]) if r[1] else None,
                                         updated_at=r[2]) for r in rows]
        out["dev_hash_rows"] = c.execute(
            "select count(*) from research_meta where market=? and key like 'dev_hash:%'", (market,)).fetchone()[0]
        out["recent_rotations"] = [
            dict(rotation_id=r[0], started_at=r[1], status=r[2], run_status=r[3],
                 run_origin=r[4], run_key=r[5], tested=r[6], origin_evidence=r[7], checkpoint=r[8])
            for r in c.execute("""select rotation_id, started_at, status, run_status, run_origin, run_key,
                                         tested, origin_evidence, checkpoint_status
                                  from rotation_runs where market=? order by started_at desc limit 6""",
                               (market,))]
        out["research_runs"] = [
            dict(run_key=r[0], status=r[1], n_new_rows=r[2], n_tested=r[3], started_at=r[4])
            for r in c.execute("""select run_key, status, n_new_rows, n_tested, started_at
                                  from research_runs where market=? order by started_at desc limit 4""",
                               (market,))]
        try:
            out["dev_range"] = c.execute(
                "select value from research_meta where market=? and key='dev_day_i_start'", (market,)).fetchone()
            out["dev_end"] = c.execute(
                "select value from research_meta where market=? and key='dev_day_i_end'", (market,)).fetchone()
        except sqlite3.Error:
            pass
    finally:
        c.close()
    out["input_digest_present"] = bool(out["input_digest_rows"])
    out["verdict"] = ("기준값 있음" if out["input_digest_present"] else
                      "기준값 없음 — 41차 코드 배포(06:27) 이후 이 시장의 **평가 단계가 완료된 rotate 회차가 아직 없다**")
    return out


def run_rotate(db, market, state_dir, budget=26):
    cmd = [sys.executable, str(RES / "generation_rotation.py"), "--market", market, "--db", str(db),
           "--state-dir", str(state_dir), "--total-budget", str(budget), "--budget", str(budget - 4),
           "--run-origin", "test", "--origin-evidence", "p42_verify", "--quiet"]
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=budget + 40)
    out = {}
    for line in (p.stdout or "").strip().splitlines()[::-1]:
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                out = json.loads(line)
                break
            except Exception:
                continue
    out["_rc"] = p.returncode
    out["_sec"] = round(time.time() - t0, 1)
    out["_stderr"] = (p.stderr or "")[-300:]
    return out


def ledger_state(db, state_dir, market):
    """격리 사본의 '지금' 상태 — stdout 이 아니라 원장·체크포인트에서 읽는다."""
    out = {}
    try:
        c = ro(db)
        try:
            r = c.execute("""select rotation_id, started_at, status, run_status, tested, run_key,
                                    checkpoint_status, data_cutoff_ts, resume_decision
                             from rotation_runs where market=? order by started_at desc limit 1""",
                          (market,)).fetchone()
            if r:
                out["rotation"] = dict(rotation_id=r[0], started_at=r[1], status=r[2], run_status=r[3],
                                       tested=r[4], run_key=r[5], checkpoint=r[6], data_cutoff=r[7],
                                       resume_decision=r[8])
            dg = c.execute("select value, updated_at from research_meta where market=? and key like 'input_digest:%'",
                           (market,)).fetchone()
            if dg:
                out["digest"] = json.loads(dg[0])
                out["digest_updated_at"] = dg[1]
            rr = c.execute("select count(*), sum(case when status='completed' then 1 else 0 end) "
                           "from research_runs where market=?", (market,)).fetchone()
            out["research_runs"] = dict(total=rr[0], completed=rr[1])
        finally:
            c.close()
    except sqlite3.Error as exc:
        out["error"] = type(exc).__name__
    try:
        ck = json.loads((Path(state_dir) / "rotation_checkpoint.json").read_text(encoding="utf-8"))
        m = (ck.get("markets") or {}).get(market) or {}
        out["checkpoint"] = dict(status=m.get("status"), run_key=m.get("run_key"),
                                 input_snapshot_id=m.get("input_snapshot_id"),
                                 deferred=m.get("deferred_steps"),
                                 pending=len(m.get("pending") or []),
                                 resume_decision=m.get("resume_decision"))
    except Exception:
        pass
    return out


def copy_ledger(market):
    d = OUTDIR / market
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True)
    dst = d / "knowledge.db"
    src = ro(PROD)
    try:
        o = sqlite3.connect(dst)
        try:
            src.backup(o)
        finally:
            o.close()
    finally:
        src.close()
    return d, dst


def verify_market(market, do_rotate=True):
    rec = dict(market=market, steps=[])
    d, db = copy_ledger(market)
    c = ro(db)
    try:
        d0 = int(c.execute("select value from research_meta where market=? and key='dev_day_i_start'",
                           (market,)).fetchone()[0])
        d1 = int(c.execute("select value from research_meta where market=? and key='dev_day_i_end'",
                           (market,)).fetchone()[0])
    finally:
        c.close()
    rec["dev_range"] = [d0, d1]

    # ① 격리 사본에서 실제 rotate — 지문 기준값이 생기는가
    if do_rotate:
        budget = 40
        s0 = ledger_state(db, d, market)

        run_rotate(db, market, d, budget=budget)
        s1 = ledger_state(db, d, market)
        rec["steps"].append(dict(step="rotate#1(지문 기준값 생성)", after=s1))
        # ② 같은 입력으로 한 번 더 — no_new_data + 지문 검증 경로
        run_rotate(db, market, d, budget=budget)
        s2 = ledger_state(db, d, market)
        rec["steps"].append(dict(step="rotate#2(같은 입력·지문 검증)", after=s2))
        base_key = (s2.get("digest") or {}).get("run_key")
        base_digest = (s2.get("digest") or {}).get("digest")
        rec["digest_created_by_isolated_rotate"] = bool(s1.get("digest") or s2.get("digest"))
        rec["baseline"] = dict(run_key=base_key, digest=base_digest,
                               digest_updated_at=s2.get("digest_updated_at"),
                               integrity_action=(s2.get("digest") or {}).get("integrity_action"))

        # ③ DEV 한 행 값 변경 → 새 run_key·재평가?
        c = sqlite3.connect(db)
        try:
            row = c.execute("""select rowid, symbol, bar_ts, f0 from research_panel
                               where market=? and day_i>=? and day_i<=? and lab>=0
                               order by bar_ts desc limit 1""", (market, d0, d1)).fetchone()
            c.execute("update research_panel set f0=f0+0.5 where rowid=?", (row[0],))
            c.commit()
            mutated = dict(symbol=row[1], bar_ts=row[2], f0_before=row[3])
        finally:
            c.close()
        run_rotate(db, market, d, budget=budget)
        s3 = ledger_state(db, d, market)
        rec["steps"].append(dict(step="rotate#3(DEV 1행 f0 +0.5)", mutated=mutated, after=s3))
        new_key = (s3.get("digest") or {}).get("run_key") or (s3.get("rotation") or {}).get("run_key")
        rec["new_run_key_issued"] = bool(new_key and base_key and new_key != base_key)
        rec["reevaluated"] = bool((s3.get("rotation") or {}).get("tested")
                                  or (s3.get("rotation") or {}).get("status") == "completed")
        rec["integrity_detected"] = ((s3.get("digest") or {}).get("integrity_action")
                                     in ("recomputed_input_changed", "stored_after_eval"))
        rec["digest_after_mutation"] = (s3.get("digest") or {}).get("digest")
        rec["digest_changed"] = bool(rec["digest_after_mutation"] and base_digest
                                     and rec["digest_after_mutation"] != base_digest)

        # ③-b 합계가 보존되는 변형(+0.125/−0.125) — Layer 1 이 놓치는 것을 Layer 2 가 잡는가
        c = sqlite3.connect(db)
        try:
            two = c.execute("""select rowid from research_panel where market=? and day_i>=? and day_i<=? and lab>=0
                               order by bar_ts desc limit 2""", (market, d0, d1)).fetchall()
            if len(two) == 2:
                c.execute("update research_panel set f0=f0+0.125 where rowid=?", (two[0][0],))
                c.execute("update research_panel set f0=f0-0.125 where rowid=?", (two[1][0],))
                c.commit()
        finally:
            c.close()
        key_before_l2 = new_key
        run_rotate(db, market, d, budget=budget)
        s3b = ledger_state(db, d, market)
        rec["steps"].append(dict(step="rotate#3b(합계 보존 변형 +0.125/−0.125)", after=s3b))
        key_l2 = (s3b.get("digest") or {}).get("run_key") or (s3b.get("rotation") or {}).get("run_key")
        rec["layer2_detected"] = bool(key_l2 and key_before_l2 and key_l2 != key_before_l2)
        rec["layer2_detail"] = dict(run_key_before=key_before_l2, run_key_after=key_l2,
                                    status=(s3b.get("rotation") or {}).get("status"),
                                    tested=(s3b.get("rotation") or {}).get("tested"))
        new_key = key_l2

        # ④ DEV 밖 변경(백필) — run_key 불변?
        c = sqlite3.connect(db)
        try:
            key_before = new_key
            n_before = c.execute("select count(*) from research_panel where market=?", (market,)).fetchone()[0]
            cols = [x[1] for x in c.execute("PRAGMA table_info(research_panel)")]
            row = c.execute("select * from research_panel where market=? and day_i>=? and lab>=0 limit 1",
                            (market, d0)).fetchone()
            rec_row = dict(zip(cols, row))
            rec_row["day_i"] = d0 - 1
            rec_row["bar_ts"] = int(rec_row["bar_ts"]) - 86400
            c.execute("insert or replace into research_panel(%s) values(%s)"
                      % (",".join(cols), ",".join("?" * len(cols))), [rec_row[k] for k in cols])
            c.commit()
            n_after = c.execute("select count(*) from research_panel where market=?", (market,)).fetchone()[0]
            outside = c.execute("select count(*) from research_panel where market=? and day_i<?",
                                (market, d0)).fetchone()[0]
        finally:
            c.close()
        run_rotate(db, market, d, budget=budget)
        s4 = ledger_state(db, d, market)
        key_after = (s4.get("digest") or {}).get("run_key") or (s4.get("rotation") or {}).get("run_key")
        rec["out_of_dev_backfill"] = dict(rows_before=n_before, rows_after=n_after, rows_outside_dev=outside)
        rec["steps"].append(dict(step="rotate#4(DEV 밖 백필 1행 추가)", after=s4))
        rec["out_of_dev_does_not_change_run_key"] = bool(key_after and key_after == key_before)
        rec["out_of_dev_rule"] = (
            "run_key 는 dev_content_hash(day_i d0~d1, lab>=0) 만 본다 → DEV 밖 백필은 평가 입력을 바꾸지 않는다(정상). "
            "DEV **안**의 소급 정정은 값이 바뀌므로 새 run_key·재평가가 된다(③ 실측).")
    return rec


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None)
    ap.add_argument("--no-rotate", action="store_true", help="운영 원장 조회만")
    ap.add_argument("--market", default=None, choices=["KR", "US"], help="한 시장만 검증(시간 분할)")
    a = ap.parse_args(argv)
    doc = dict(version="p42_fingerprint_kr_us/1.0.0",
               generated_at=time.strftime("%Y-%m-%d %H:%M:%S"),
               prod_ledger=PROD.name, isolated_dir=str(OUTDIR.relative_to(WS)))
    doc["prod"] = {m: prod_state(m) for m in ("UP", "KR", "US")}
    doc["isolated"] = {}
    for m in ([a.market] if a.market else ["KR", "US"]):
        doc["isolated"][m] = verify_market(m, do_rotate=not a.no_rotate)
        # 시장별 중간 저장(긴 실행이 잘려도 결과가 남게)
        if a.json:
            Path(a.json).parent.mkdir(parents=True, exist_ok=True)
            Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    # 판정
    for m in list(doc["isolated"].keys()):
        r = doc["isolated"][m]
        r["VERDICT"] = dict(
            digest_created=bool(r.get("digest_created_by_isolated_rotate")),
            new_run_key=bool(r.get("new_run_key_issued")),
            reevaluated=bool(r.get("reevaluated")),
            integrity_detected=bool(r.get("integrity_detected")),
            layer2_detected=bool(r.get("layer2_detected")),
            out_of_dev_invariant=bool(r.get("out_of_dev_does_not_change_run_key")),
            all_pass=all(bool(r.get(k)) for k in ("digest_created_by_isolated_rotate", "new_run_key_issued",
                                                  "reevaluated", "integrity_detected",
                                                  "layer2_detected",
                                                  "out_of_dev_does_not_change_run_key")))
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    for m in ("UP", "KR", "US"):
        p = doc["prod"][m]
        print(m, "digest_present=%s" % p["input_digest_present"], "|", p["verdict"])
    for m in list(doc["isolated"].keys()):
        print(m, json.dumps(doc["isolated"][m]["VERDICT"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
