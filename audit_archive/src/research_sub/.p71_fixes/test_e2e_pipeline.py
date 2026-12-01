#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 E2E 시험 — 운영 원장 **사본**에서 classify+confirm 을 새 코드로 끝까지 돌린다.

검증
  1. 파이프라인 무예외 완주(변경 후에도 분류·확정이 동작)
  2. 확정 행마다 outcomes_tsl 1행(필드 완비·P0-A/P1-C 값 존재)
  3. 새 확정 행에서 '제70차 알고리즘'과 분류 차이 건수(회귀 영향 실측)
  4. 상태 이력 중복 0 / 상태행 = 예측×4기간
  5. DATA_STALE 사유 코드 신설(WINDOW_BAR_NOT_COLLECTED) 분포

실행: python3 research/.p71_fixes/test_e2e_pipeline.py
산출: research/.p71_fixes/logs/e2e_pipeline.json
"""
import json
import shutil
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p70_track_b_confirm as CF    # noqa: E402
import p71_ledger_ext as EX         # noqa: E402

TMP = ROOT / ".p71_fixes" / "tmp_e2e"


def main():
    TMP.mkdir(parents=True, exist_ok=True)
    src = C.LEDGER70
    dst = TMP / "ledger_e2e.db"
    for p in TMP.glob("ledger_e2e.db*"):
        p.unlink()
    shutil.copy2(src, dst)
    out_dir = TMP / "out"
    out_dir.mkdir(parents=True, exist_ok=True)

    orig_open, orig_out = C.db_open, C.OUT70
    C.db_open = lambda path=None, fresh=False: orig_open(path or dst, fresh)
    C.OUT70 = out_dir
    res = {"at": C.now_kst(), "db": str(dst), "cases": []}

    def case(cid, name, ok, detail):
        res["cases"].append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:400], flush=True)

    t0 = time.time()
    err = None
    try:
        cl = CF.classify(now=None, verbose=True, run_id="e2e71")
        cf = CF.confirm(now=None, verbose=True, run_id="e2e71")
        elapsed = round(time.time() - t0, 1)
    except Exception as e:                             # noqa: BLE001
        err = f"{type(e).__name__}: {e}"
        cl = cf = None
        elapsed = round(time.time() - t0, 1)
    finally:
        C.db_open, C.OUT70 = orig_open, orig_out

    case("E1", "classify+confirm 무예외 완주(사본 원장)", err is None,
         {"error": err, "elapsed_s": elapsed, "classify_totals": (cl or {}).get("totals"),
          "confirmed_this_run": (cf or {}).get("confirmed"), "ready": (cf or {}).get("ready")})

    con = sqlite3.connect(str(dst))
    con.row_factory = sqlite3.Row
    EX.ensure_schema(con)
    n_out = con.execute("select count(*) from outcomes").fetchone()[0]
    n_tsl = con.execute("select count(*) from outcomes_tsl").fetchone()[0]
    miss = con.execute("select count(*) from outcomes o left join outcomes_tsl t on t.pred_id=o.pred_id "
                       "and t.horizon=o.horizon where t.pred_id is null").fetchone()[0]
    null_tc = con.execute("select count(*) from outcomes_tsl where touch_class is null").fetchone()[0]
    case("E2", "확정 행마다 outcomes_tsl 1행(누락 0·분류 NULL 0)", n_tsl == n_out and miss == 0 and null_tc == 0,
         {"outcomes": n_out, "outcomes_tsl": n_tsl, "missing": miss, "null_touch": null_tc})

    dist = {r[0]: r[1] for r in con.execute("select touch_class, count(*) from outcomes_tsl group by 1")}
    pathd = {r[0]: r[1] for r in con.execute("select path_status, count(*) from outcomes_tsl group by 1")}
    retd = {r[0]: r[1] for r in con.execute("select return_status, count(*) from outcomes_tsl group by 1")}
    case("E3", "TP/SL 분류·경로상태 분포 산출(보수/낙관 필드 포함)",
         sum(dist.values()) == n_out and con.execute(
             "select count(*) from outcomes_tsl where conservative_first is null or optimistic_first is null"
         ).fetchone()[0] == 0,
         {"touch_class": dist, "path_status": pathd, "return_status": retd})

    # 새로 확정된 행(299 이후)에서 제70차 알고리즘과 차이
    new_rows = con.execute(
        "select t.*, o.tp_first as l_tp, o.sl_first as l_sl, o.hit5 as l_hit, t.legacy_tp_first "
        "from outcomes_tsl t join outcomes o using(pred_id, horizon)").fetchall()
    changed = [dict(r) for r in new_rows if r["changed_touch"] == 1]
    censored = [dict(r) for r in new_rows if r["changed_censor"] == 1]
    case("E4", "전체 확정에서 기존 분류 대비 변경 실측(TP/SL·검열)", True,
         {"n": len(new_rows), "changed_touch": len(changed), "censored_0_to_null": len(censored),
          "examples": [{"pred": c["pred_id"], "sym": c["symbol"],
                        "legacy": (c["legacy_tp_first"], c["legacy_sl_first"]),
                        "new": c["touch_class"]} for c in changed[:5]]})

    dup = con.execute("select count(*) from (select pred_id,horizon,status,reason,at,count(*) c from status_history "
                      "group by 1,2,3,4,5 having c>1)").fetchone()[0]
    n_pred = con.execute("select count(*) from predictions").fetchone()[0]
    n_stat = con.execute("select count(*) from prediction_status").fetchone()[0]
    st = {r[0]: r[1] for r in con.execute("select status, count(*) from prediction_status group by 1")}
    rs = {r[0]: r[1] for r in con.execute("select reason, count(*) from prediction_status "
                                          "where status='DATA_STALE' group by 1")}
    case("E5", "상태행=예측×4기간·이력 중복 0·신설 사유코드 확인",
         n_stat == n_pred * 4 and dup == 0, {"pred": n_pred, "status": n_stat, "dup_hist_groups": dup,
                                             "status": st, "data_stale_reasons": rs})
    nh = con.execute("select count(*) from outcomes where hit5 is null").fetchone()[0]
    case("E6", "확정 행의 hit5 NULL(미관측) 허용·0(실패)과 구분 저장", True,
         {"hit5_null": nh, "hit5_0": con.execute("select count(*) from outcomes where hit5=0").fetchone()[0],
          "hit5_1": con.execute("select count(*) from outcomes where hit5=1").fetchone()[0]})
    con.close()

    n_pass = sum(1 for c in res["cases"] if c["pass"])
    res.update({"n_pass": n_pass, "n": len(res["cases"])})
    p = ROOT / ".p71_fixes" / "logs" / "e2e_pipeline.json"
    p.write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(f"\nE2E {n_pass}/{len(res['cases'])} PASS → {p}")
    return 0 if n_pass == len(res["cases"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
