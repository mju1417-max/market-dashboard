#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.bk18/repanel_dev.py — (실험) 백필된 1분봉이 자동연구 DEV 패널에 도달하는가.

운영 원장은 건드리지 않는다. `state/knowledge.db` **사본**에서만:
  ① 흐름 A(현행 그대로): auto_researcher.ingest 를 그대로 돌린다 → 백필분이 패널에 들어가는가?
  ② 흐름 B(범위 재패널): DEV 구간 research_panel 행을 지우고 패널 체크포인트를 DEV 시작 직전으로
     되돌린 뒤 ingest 를 다시 돌린다 → 122봉 연속·패널 행·후보 272개가 어떻게 바뀌는가?

사용: python3 research/.bk18/repanel_dev.py [--budget 30] [--flow A|B]
"""
import argparse, json, shutil, sqlite3, sys, time, hashlib
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import auto_researcher as AR   # noqa: E402

LIVE = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
WORK = RES / ".bk18"


def fresh_copy(name):
    dst = WORK / name
    if dst.exists():
        dst.unlink()
    shutil.copy2(LIVE, dst)
    return dst


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--budget", type=float, default=30.0)
    ap.add_argument("--flow", default="A", choices=["A", "B", "AB"])
    ap.add_argument("--db", default=None)
    a = ap.parse_args(argv)
    out = {}
    for flow in (["A", "B"] if a.flow == "AB" else [a.flow]):
        db = Path(a.db) if a.db and flow == "A" else fresh_copy(f"repanel_{flow}.db")
        c = AR.connect(db)
        d0 = int(AR.meta_get(c, "UP", "dev_day_i_start"))
        d1 = int(AR.meta_get(c, "UP", "dev_day_i_end"))
        lo = AR.day_start_ts("UP", d0)
        if flow == "B":
            n_del = c.execute("delete from research_panel where market='UP' and day_i between ? and ?",
                              (d0, d1)).rowcount
            AR.set_ckpt(c, "UP", "panel", lo - 60, 0, hashlib.sha1(b"repanel").hexdigest()[:16])
            c.commit()
            print(f"[B] DEV day_i {d0}~{d1} 행 {n_del}개 삭제, panel 체크포인트 → {lo - 60}")
        c.close()
        runs = []
        for i in range(6):
            r = AR.run_one("UP", db, a.budget, log=lambda *x: None)
            runs.append({k: r.get(k) for k in ("status", "new_rows", "panel_total", "tested",
                                               "passed", "rejected", "n_dev_rows", "n_dev_days",
                                               "base_rate", "resume_at", "run_key", "note")})
            print(f"[{flow}] run{i}: {runs[-1]}")
            if r.get("status") not in ("ingest_partial",):
                break
        c = AR.connect(db)
        # 이 흐름에서 마지막 완료 run 의 후보 272개 vs 라이브 최신 run
        last = c.execute("select run_key, n_tested, n_passed, n_dev_rows from research_runs"
                         " where market='UP' and status='completed' order by finished_at desc, rowid desc"
                         " limit 1").fetchone()
        cand = {}
        if last:
            for row in c.execute("select candidate_key, n_sig, n_sel, precision, mean_net, binom_p,"
                                 " verdict, reason from candidate_trials where run_key=?", (last[0],)):
                cand[row[0]] = list(row[1:])
        devrows = c.execute("select count(*), count(distinct symbol) from research_panel"
                            " where market='UP' and day_i between ? and ?", (d0, d1)).fetchone()
        c.close()
        out[flow] = dict(runs=runs, last_run=last, dev_rows=devrows[0], dev_symbols=devrows[1],
                         candidates=cand)
    # 라이브 최신 run 과 대조
    lc = AR.connect(LIVE)
    live = lc.execute("select run_key, n_tested, n_passed, n_dev_rows from research_runs"
                      " where market='UP' and status='completed' order by finished_at desc, rowid desc"
                      " limit 1").fetchone()
    live_cand = {r[0]: list(r[1:]) for r in lc.execute(
        "select candidate_key, n_sig, n_sel, precision, mean_net, binom_p, verdict, reason"
        " from candidate_trials where run_key=?", (live[0],))}
    lc.close()
    for flow in out:
        cc = out[flow]["candidates"]
        diff = [k for k in live_cand if cc.get(k) != live_cand[k]]
        out[flow]["vs_live"] = dict(live_run=live[0], n_live=len(live_cand), n_flow=len(cc),
                                    n_diff=len(diff), sample_diff=diff[:5])
        out[flow]["candidates"] = len(cc)
    out["live"] = dict(last_run=live, n_candidates=len(live_cand))
    WORK.mkdir(parents=True, exist_ok=True)
    (WORK / "repanel_result.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: (v if k == "live" else {kk: vv for kk, vv in v.items() if kk != "candidates"})
                      for k, v in out.items()}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
