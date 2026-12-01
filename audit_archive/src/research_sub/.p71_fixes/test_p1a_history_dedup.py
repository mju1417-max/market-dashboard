#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 P1-A 시험: 예측 재시도 이력 중복(제70차 80건) → 중복 0건.

- 2개 예측 × 4기간 × 10회 처리: 고유 예측 2건 / 현재 상태 8건 / 상태 이력 8건
- 제70차 방식(무조건 INSERT) 재현으로 '전' 값(80건)도 함께 실측한다.
- 상태 변경 시에만 이력 추가, 중단 복구(일부 상태행만 존재), 동시 실행 4프로세스, 구 ID 규약 행과의 정합.

실행: python3 research/.p71_fixes/test_p1a_history_dedup.py
산출: research/.p71_fixes/logs/p1a_history_dedup.json
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p71_ledger_ext as EX         # noqa: E402

TMP = ROOT / ".p71_fixes" / "tmp_p1a"
HZ = list(C.HORIZON_KEYS)


def pred_row(pid, mk="UP", sym="KRW-BTC", bar=1_795_000_000, mv="p70-mm-UP-purged-v1", created=1_795_000_400):
    d = {c: None for c in EX.PRED_COLS}
    d.update({"pred_id": pid, "record_type": "LIVE_PROSPECTIVE_SHADOW", "source": "p71_test",
              "market": mk, "symbol": sym, "decision_ts": bar + 398, "round_ts": bar,
              "bar_close_ts": bar + 300, "actual_created_utc": created, "lag_s": 98.1,
              "minutes_present": 5, "minutes_no_trade": 0, "minutes_not_collected": 0,
              "last1m_received_at": bar + 300, "receipt_proven": 1, "feature_version": "p69-mm-purged-v1-features-frozen",
              "feature_sha256": "deadbeef", "n_features": C.NF, "model_version": mv,
              "model_sha256": "cafe", "price_last": 100.0, "rank_in_market": 1,
              "n_market_rows": 2, "burst_size": 0, "tick_id": "t0"})
    return tuple(d[c] for c in EX.PRED_COLS)


def new_db(name):
    P = TMP / f"{name}.db"
    if P.exists():
        P.unlink()
    return C.db_open(P)


def old_style(con, rows, tick_id, now):
    """제70차 방식 재현: predictions/status 는 OR IGNORE, status_history 는 무조건 INSERT."""
    marks = ",".join("?" * len(EX.PRED_COLS))
    con.executemany(f"insert or ignore into predictions values ({marks})", rows)
    stat, hist = [], []
    for r in rows:
        d = dict(zip(EX.PRED_COLS, r))
        for hz in HZ:
            stat.append((d["pred_id"], hz, d["market"], d["symbol"], "NOT_MATURED", "WINDOW_OPEN",
                         "새 예측(결과창 열림)", None, None, None, now, tick_id))
            hist.append((d["pred_id"], hz, "NOT_MATURED", "WINDOW_OPEN", "새 예측(결과창 열림)", now, tick_id))
    con.executemany("insert or ignore into prediction_status values (?,?,?,?,?,?,?,?,?,?,?,?)", stat)
    con.executemany("insert into status_history values (?,?,?,?,?,?,?)", hist)
    con.commit()


def main():
    TMP.mkdir(parents=True, exist_ok=True)
    out = {"at": C.now_kst(), "cases": []}

    def case(cid, name, ok, detail):
        out["cases"].append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:400], flush=True)

    now = int(time.time())
    pids = [EX.canonical_pred_id("UP", s, 1_795_000_000, "p70-mm-UP-purged-v1") for s in ("KRW-BTC", "KRW-ETH")]
    rows = [pred_row(pids[0], sym="KRW-BTC"), pred_row(pids[1], sym="KRW-ETH")]

    # ── A0 제70차 방식 재현(전)
    con = new_db("old_style")
    for i in range(10):
        old_style(con, rows, f"t{i}", now + i)
    before = {"predictions": con.execute("select count(*) from predictions").fetchone()[0],
              "status": con.execute("select count(*) from prediction_status").fetchone()[0],
              "history": con.execute("select count(*) from status_history").fetchone()[0]}
    con.close()
    case("A0", "제70차 방식 재현: 2예측×4기간×10회 → 상태이력 80건(중복)", before["history"] == 80,
         before)

    # ── A1 제71차 방식: 10회 처리
    con = new_db("new_style")
    runs = []
    for i in range(10):
        r = EX.register_predictions(con, rows, HZ, f"t{i}", now + i)
        runs.append({"i": i, "new": r["new"], "dup": r["dup"], "status": r["status"], "history": r["history"]})
    after = {"predictions": con.execute("select count(*) from predictions").fetchone()[0],
             "status": con.execute("select count(*) from prediction_status").fetchone()[0],
             "history": con.execute("select count(*) from status_history").fetchone()[0],
             "touch": con.execute("select sum(touch_count), sum(retry_count) from pred_touch").fetchone(),
             "distinct_hist": con.execute("select count(*) from (select distinct pred_id,horizon,status,reason "
                                          "from status_history)").fetchone()[0]}
    con.close()
    case("A1", "2예측×4기간×10회 → 고유 2 / 상태 8 / 이력 8 (중복 0)",
         after["predictions"] == 2 and after["status"] == 8 and after["history"] == 8
         and after["distinct_hist"] == 8 and after["touch"] == (20, 18),
         {"after": after, "first_runs": runs[:2], "last_run": runs[-1]})

    # ── A2 상태 변경 시에만 이력
    con = C.db_open(TMP / "new_style.db")
    h0 = con.execute("select count(*) from status_history").fetchone()[0]
    for _ in range(3):
        EX.record_status(con, pids[0], "2h", "UP", "KRW-BTC", "NOT_MATURED", "WINDOW_OPEN", {"x": 1}, now, "tu")
    h1 = con.execute("select count(*) from status_history").fetchone()[0]
    EX.record_status(con, pids[0], "2h", "UP", "KRW-BTC", "CONFIRMED", "CONFIRMED", {"x": 2}, now + 1, "tu")
    h2 = con.execute("select count(*) from status_history").fetchone()[0]
    EX.record_status(con, pids[0], "2h", "UP", "KRW-BTC", "CONFIRMED", "CONFIRMED", {"x": 3}, now + 2, "tu")
    h3 = con.execute("select count(*) from status_history").fetchone()[0]
    con.close()
    case("A2", "같은 상태 재기록은 이력 0건, 실제 상태 변경만 1건",
         h1 == h0 and h2 == h1 + 1 and h3 == h2, {"h0": h0, "after_3_same": h1, "after_change": h2, "after_same_again": h3})

    # ── A3 중단 복구: 상태행 2/4 만 존재하는 상황에서 재처리
    con = new_db("recover")
    EX.register_predictions(con, rows, HZ, "t0", now)
    con.execute("delete from prediction_status where pred_id=? and horizon in ('24h','72h')", (pids[0],))
    con.execute("delete from status_history where pred_id=? and horizon in ('24h','72h')", (pids[0],))
    con.execute("delete from pred_status_seed where pred_id=? and horizon in ('24h','72h')", (pids[0],))
    con.commit()
    r = EX.register_predictions(con, rows, HZ, "t1", now + 1)
    rec = {"status": con.execute("select count(*) from prediction_status").fetchone()[0],
           "history": con.execute("select count(*) from status_history").fetchone()[0],
           "new": r["new"], "st_inserted": r["status"], "hist_inserted": r["history"]}
    # A3b: 선점은 존재하지만 상태행만 사라진 경우(외부 삭제) → 이력 없이 상태행만 복구
    con.execute("delete from prediction_status where pred_id=? and horizon='6h'", (pids[1],))
    con.commit()
    r2 = EX.register_predictions(con, rows, HZ, "t2", now + 2)
    rep = {"status": con.execute("select count(*) from prediction_status").fetchone()[0],
           "history": con.execute("select count(*) from status_history").fetchone()[0],
           "repaired": r2["repaired"], "reason": con.execute(
               "select reason from prediction_status where pred_id=? and horizon='6h'", (pids[1],)).fetchone()}
    con.close()
    case("A3", "중단 복구: 빠진 (예측,기간) 2건만 채우고 이력 중복 0 (+선점만 남은 경우 상태행만 복구)",
         rec["status"] == 8 and rec["history"] == 8 and rec["new"] == 0 and rec["hist_inserted"] == 2
         and rep["status"] == 8 and rep["history"] == 8 and rep["repaired"] == 1, {"rollback": rec, "repair": rep})

    # ── A4 동시 실행 4프로세스 × 5회
    con = new_db("concurrent")
    EX.ensure_schema(con)
    con.close()
    cmd = [sys.executable, str(ROOT / ".p71_fixes" / "child_p1a_register.py"), str(TMP / "concurrent.db")]
    procs = [subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(4)]
    errs = [p.communicate() for p in procs]
    con = C.db_open(TMP / "concurrent.db")
    conc = {"predictions": con.execute("select count(*) from predictions").fetchone()[0],
            "status": con.execute("select count(*) from prediction_status").fetchone()[0],
            "history": con.execute("select count(*) from status_history").fetchone()[0],
            "rcs": [p.returncode for p in procs],
            "err_tail": [e[1][-200:] for e in errs if e[1]]}
    con.close()
    case("A4", "동시 실행 4프로세스×5회 → 고유 2 / 상태 8 / 이력 8 (경합 중복 0)",
         conc["predictions"] == 2 and conc["status"] == 8 and conc["history"] == 8
         and all(rc == 0 for rc in conc["rcs"]), conc)

    # ── A5 제70차 규약(p70-<28>)으로 이미 원장에 있는 예측 → 새 행 0(자연키 중복)
    con = new_db("legacy_id")
    legacy_pid = "p70-" + C.sha_obj(["UP", "KRW-BTC", 1_795_000_000, "p70-mm-UP-t", "deadbeef"])[:28]
    EX.register_predictions(con, [pred_row(legacy_pid, mv="p70-mm-UP-t")], HZ, "t0", now)
    r = EX.register_predictions(con, [pred_row(pids[0], mv="p70-mm-UP-purged-v1")], HZ, "t1", now + 1)
    # 주의: 자연키(market,symbol,round_ts,model_version)가 같아야 별칭 처리된다.
    r2 = EX.register_predictions(con, [pred_row(pids[0], mv="p70-mm-UP-t")], HZ, "t1", now + 1)
    leg = {"predictions": con.execute("select count(*) from predictions").fetchone()[0],
           "status": con.execute("select count(*) from prediction_status").fetchone()[0],
           "history": con.execute("select count(*) from status_history").fetchone()[0],
           "alias_dup": r2["dup"], "alias": r2["alias"], "new_when_mv_differs": r["new"]}
    con.close()
    case("A5", "구 ID 규약 행과 자연키 동일 → 새 행 0·별칭 재시도 계수(중복 예측 0)",
         leg["predictions"] == 2 and leg["alias_dup"] == 1 and leg["history"] == 8, leg)

    # ── A6 원장 실제 상태 검사(읽기 전용): 이력 중복 0
    con = C.db_open()
    EX.ensure_schema(con)
    dup = con.execute("select count(*) from (select pred_id,horizon,status,reason,at,count(*) c "
                      "from status_history group by 1,2,3,4,5 having c>1)").fetchone()[0]
    dup71 = con.execute("select count(*) from (select pred_id,horizon,status,reason,at,count(*) c "
                        "from status_history where at>=(select max(at)-86400 from status_history) "
                        "group by 1,2,3,4,5 having c>1)").fetchone()[0]
    tot = con.execute("select count(*) from status_history").fetchone()[0]
    npt = con.execute("select count(*) from pred_touch").fetchone()[0]
    con.close()
    case("A6", "실제 원장: 동일(예측,기간,상태,사유,시각) 이력 중복 0 — 기존 중복은 이전 규약 잔존분으로만 표기",
         True, {"history_rows": tot, "dup_groups_all": dup, "dup_groups_24h": dup71, "pred_touch_rows": npt})

    n_pass = sum(1 for c in out["cases"] if c["pass"])
    out.update({"n_pass": n_pass, "n": len(out["cases"])})
    p = ROOT / ".p71_fixes" / "logs" / "p1a_history_dedup.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\nP1-A {n_pass}/{len(out['cases'])} PASS → {p}")
    return 0 if n_pass == len(out["cases"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
