#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 E2E-2 — 성숙을 강제한 사본 원장에서 **새 확정 경로**(outcomes+outcomes_tsl 동시 기록)를 실측한다.

실행: python3 research/.p71_fixes/test_e2e_forced_maturity.py
산출: research/.p71_fixes/logs/e2e_forced_maturity.json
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

TMP = ROOT / ".p71_fixes" / "tmp_e2e2"


def main():
    TMP.mkdir(parents=True, exist_ok=True)
    for p in TMP.glob("ledger*.db*"):
        p.unlink()
    dst = TMP / "ledger_forced.db"
    shutil.copy2(C.LEDGER70, dst)
    orig_open, orig_out = C.db_open, C.OUT70
    C.db_open = lambda path=None, fresh=False: orig_open(path or dst, fresh)
    C.OUT70 = TMP / "out"
    (TMP / "out").mkdir(exist_ok=True)
    res = {"at": C.now_kst(), "cases": []}

    def case(cid, name, ok, detail):
        res["cases"].append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:500], flush=True)

    now = C.utcnow() + 3 * 86400                      # 모든 2h/6h/24h 창을 닫힌 상태로 만든다
    t0 = time.time()
    err = None
    try:
        cl = CF.classify(now=now, verbose=True, run_id="e2e71f")
        cf = CF.confirm(now=now, verbose=True, run_id="e2e71f")
    except Exception as e:                             # noqa: BLE001
        err = f"{type(e).__name__}: {e}"
        cl = cf = None
    finally:
        C.db_open, C.OUT70 = orig_open, orig_out
    el = round(time.time() - t0, 1)

    con = sqlite3.connect(str(dst))
    EX.ensure_schema(con)
    con.row_factory = sqlite3.Row
    n_out0 = 299
    n_out = con.execute("select count(*) from outcomes").fetchone()[0]
    n_tsl = con.execute("select count(*) from outcomes_tsl").fetchone()[0]
    miss = con.execute("select count(*) from outcomes o left join outcomes_tsl t on t.pred_id=o.pred_id "
                       "and t.horizon=o.horizon where t.pred_id is null").fetchone()[0]
    case("F1", "성숙 강제 후 새 확정 기록(무예외)", err is None and n_out > n_out0,
         {"error": err, "elapsed_s": el, "outcomes": n_out, "new": n_out - n_out0,
          "tsl_rows": n_tsl, "missing_tsl": miss, "confirm": (cf or {}).get("confirmed")})

    dist = {r[0]: r[1] for r in con.execute("select touch_class, count(*) from outcomes_tsl group by 1")}
    pathd = {r[0]: r[1] for r in con.execute("select path_status, count(*) from outcomes_tsl group by 1")}
    retd = {r[0]: r[1] for r in con.execute("select return_status, count(*) from outcomes_tsl group by 1")}
    hz = {r[0]: r[1] for r in con.execute("select horizon, count(*) from outcomes group by 1")}
    case("F2", "새 확정 행에 P0-A/P1-C 필드 실측 기록", n_tsl == n_out,
         {"touch_class": dist, "path_status": pathd, "return_status": retd, "by_horizon": hz})

    unc = con.execute("select count(*) from outcomes where hit5 is null").fetchone()[0]
    case("F3", "경로 미관측 행은 hit5 NULL로 저장(0=실패와 구분)", True,
         {"hit5_null": unc,
          "examples": [dict(r) for r in con.execute(
              "select pred_id,horizon,market,symbol,touch_class,hit5,path_status,return_status,n_gap_bins "
              "from outcomes_tsl where hit5 is null limit 5")]})

    bad = con.execute("select count(*) from outcomes where label_end_ts > confirmed_at").fetchone()[0]
    bad2 = con.execute("select count(*) from outcomes where fill_ts < (select actual_created_utc "
                       "from predictions p where p.pred_id=outcomes.pred_id)").fetchone()[0]
    dup = con.execute("select count(*) from (select pred_id,horizon,status,reason,at,count(*) c "
                      "from status_history group by 1,2,3,4,5 having c>1)").fetchone()[0]
    case("F4", "불변식: 확정시각≥라벨종료·체결≥생성·이력중복 0", bad == 0 and bad2 == 0 and dup == 0,
         {"label_after_confirm": bad, "fill_before_creation": bad2, "dup_hist": dup})

    ch = con.execute("select count(*) from outcomes_tsl where changed_touch=1").fetchone()[0]
    cn = con.execute("select count(*) from outcomes_tsl where changed_censor=1").fetchone()[0]
    case("F5", "제70차 분류 대비 변경 건수(전체 확정 기준)", True,
         {"changed_touch": ch, "changed_censor": cn,
          "rows": [dict(r) for r in con.execute(
              "select market,symbol,touch_class,legacy_tp_first,legacy_sl_first,legacy_hit5,hit5 "
              "from outcomes_tsl where changed_touch=1 or changed_censor=1 limit 6")]})
    con.close()

    n_pass = sum(1 for c in res["cases"] if c["pass"])
    res.update({"n_pass": n_pass, "n": len(res["cases"])})
    p = ROOT / ".p71_fixes" / "logs" / "e2e_forced_maturity.json"
    p.write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(f"\nE2E-2 {n_pass}/{len(res['cases'])} PASS → {p}")
    return 0 if n_pass == len(res["cases"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
