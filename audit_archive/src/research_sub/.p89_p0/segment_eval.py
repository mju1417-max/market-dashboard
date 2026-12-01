#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 체크포인트 복구 후 '신규 입력 구간' 1회차 평가 (검증 전용).

원칙
  · 운영 원장은 건드리지 않는다. 사본(`.p89_p0/ledger/knowledge_copy.db`)에서만 실행한다.
  · 기존 272 가설의 **DEV 전수 재실행은 생략**한다 — 최신 run(b266f34fa01f2001)의
    `candidate_trials` 판정을 캐시로 읽어 재사용하고, 평가는 **신규 구간(DEV·HOLD 밖 행)에만** 한다.
  · 엔진과 같은 코드(auto_researcher.load_panel / cond_mask / rule_masks / eval_mask / fifo_select)를
    그대로 import 해서 쓴다(별도 평가기를 새로 만들지 않는다).
  · 결과는 승격·동결 판정이 아니다. 부분 하루(in-sample) 진단이며, 게이트 통과 여부를 주장하지 않는다.
  · 기록은 사본의 새 표 `segment_evaluations` 에만 남긴다(candidate_trials·strategy_registry 불변).

사용:
  python3 research/.p89_p0/segment_eval.py [--db COPY] [--market UP] [--run-key b266f34fa01f2001]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
sys.path.insert(0, str(RESEARCH))
import auto_researcher as AR  # noqa: E402

KST = timezone(timedelta(hours=9))
NOW = lambda: datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def ddl(c):
    c.execute("""create table if not exists segment_evaluations(
        eval_id text primary key, market text, run_key text, segment_start text, segment_end text,
        segment_day_i integer, n_segment_rows integer, n_dev_rows_cached integer,
        dev_rerun integer, tested integer, with_signal integer, baseline_json text,
        top_json text, elapsed_sec real, created_at text, note text)""")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(HERE / "ledger" / "knowledge_copy.db"))
    ap.add_argument("--market", default="UP")
    ap.add_argument("--run-key", default=None, help="캐시로 쓸 최신 완료 run (기본: research_runs 최신 completed)")
    ap.add_argument("--out", default=str(HERE / "segment_eval.json"))
    a = ap.parse_args(argv)
    c = sqlite3.connect(a.db, timeout=30)
    c.row_factory = sqlite3.Row
    ddl(c)
    code = a.market
    t0 = time.time()

    run_key = a.run_key
    if not run_key:
        run_key = c.execute("select run_key from research_runs where market=? and status='completed'"
                            " order by started_at desc limit 1", (code,)).fetchone()[0]
    cached = c.execute("select candidate_key, verdict, reason, n_sel, precision, mean_net"
                       " from candidate_trials where run_key=? and market=? order by candidate_key",
                       (run_key, code)).fetchall()
    cached_by_key = {r["candidate_key"]: dict(r) for r in cached}
    print("[%s] 체크포인트 복구: run_key=%s, 캐시된 가설 %d개(DEV 전수 재실행 생략)" % (NOW(), run_key, len(cached)))

    dev0 = int(AR.meta_get(c, code, "dev_day_i_start", 0))
    dev1 = int(AR.meta_get(c, code, "dev_day_i_end", 0))
    hold0 = int(AR.meta_get(c, code, "hold_day_i_start", 0))
    hold1 = int(AR.meta_get(c, code, "hold_day_i_end", 0))
    seg0 = hold1 + 1
    seg1 = c.execute("select max(day_i) from research_panel where market=?", (code,)).fetchone()[0]
    print("[%s] DEV day_i %d~%d / HOLD %d~%d / 신규 구간 %d~%d"
          % (NOW(), dev0, dev1, hold0, hold1, seg0, seg1))

    P = AR.load_panel(c, code, seg0, seg1)          # 엔진과 동일 로더
    if P is None:
        print(json.dumps(dict(status="no_segment_rows"), ensure_ascii=False))
        return 1
    P["sym"] = np.unique(P["syms"], return_inverse=True)[1]
    order = np.lexsort((P["ts"], P["day"]))
    n_days = int(len(np.unique(P["day"])))
    n_rows = int(len(P["lab"]))
    import datetime as _dt
    seg_start = _dt.datetime.fromtimestamp(int(P["ts"].min()), KST).strftime("%Y-%m-%dT%H:%M:%S")
    seg_end = _dt.datetime.fromtimestamp(int(P["ts"].max()), KST).strftime("%Y-%m-%dT%H:%M:%S")
    print("[%s] 신규 구간 패널 %d행·%d일 (%s ~ %s), DEV %d행은 읽지 않음"
          % (NOW(), n_rows, n_days, seg_start, seg_end, int(AR.dev_content_hash(c, code, dev0, dev1)["n_rows"])))

    base = {}
    for bn, bm in AR.rule_masks(P["F"]).items():
        met, _ = AR.eval_mask(bm, P, order, n_days)
        base[bn] = met
    print("[%s] 구간 기준선: ACCEL n=%s prec=%s net=%s | ZVOL2.5 n=%s prec=%s net=%s"
          % (NOW(), base["ACCEL"]["n_sel"], base["ACCEL"]["precision"], base["ACCEL"]["mean_net"],
             base["ZVOL2.5"]["n_sel"], base["ZVOL2.5"]["precision"], base["ZVOL2.5"]["mean_net"]))

    cm = {k: AR.cond_mask(k, P["F"]) for k in AR.COND}
    rows, with_sig = [], 0
    for i, conds in enumerate(AR.GRID, 1):
        ckey = "+".join(conds)
        mask = np.ones(n_rows, bool)
        for cn in conds:
            mask &= cm[cn]
        met, _sel = AR.eval_mask(mask, P, order, n_days)
        if met["n_sel"] > 0:
            with_sig += 1
        rows.append(dict(candidate_key=ckey, n_sig=met["n_sig"], n_sel=met["n_sel"],
                         precision=met["precision"], mean_net=met["mean_net"],
                         cached_verdict=(cached_by_key.get(ckey) or {}).get("verdict"),
                         cached_reason=(cached_by_key.get(ckey) or {}).get("reason")))
    top = sorted([r for r in rows if r["n_sel"] >= 3],
                 key=lambda r: -(r["mean_net"] if r["mean_net"] is not None else -9e9))[:10]
    el = round(time.time() - t0, 2)
    print("[%s] 272 가설 구간 평가 완료: 신호 발생 %d/272, n_sel>=3 %d, elapsed %.2fs"
          % (NOW(), with_sig, len([r for r in rows if r["n_sel"] >= 3]), el))
    for r in top[:5]:
        print("    상위(진단): %-40s n_sel=%-3d prec=%s net=%s (DEV 캐시=%s)"
              % (r["candidate_key"], r["n_sel"], r["precision"], r["mean_net"], r["cached_verdict"]))

    out = dict(status="completed", market=code, run_key=run_key,
               dev=(dev0, dev1), hold=(hold0, hold1), segment=(seg0, seg1),
               segment_start=seg_start, segment_end=seg_end, n_segment_rows=n_rows, n_days=n_days,
               dev_rows_cached=len(cached), dev_rerun=0,
               tested=len(rows), with_signal=with_sig,
               baselines=base, top=top, rows=rows, elapsed_sec=el, created_at=NOW(),
               note=("사본 원장·부분 하루 진단. DEV 272 가설은 캐시 판정 재사용(전수 재실행 0). "
                     "게이트/동결/승격 판정 아님."))
    c.execute("""insert or replace into segment_evaluations
        (eval_id,market,run_key,segment_start,segment_end,segment_day_i,n_segment_rows,n_dev_rows_cached,
         dev_rerun,tested,with_signal,baseline_json,top_json,elapsed_sec,created_at,note)
        values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
              ("SEG_%s_%s" % (code, run_key[:8]), code, run_key, seg_start, seg_end, seg0, n_rows,
               len(cached), 0, len(rows), with_sig, json.dumps(base, ensure_ascii=False),
               json.dumps(top, ensure_ascii=False), el, out["created_at"], out["note"]))
    c.commit()
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print("[%s] 기록: 사본 segment_evaluations 1행 + %s" % (NOW(), a.out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
