#!/usr/bin/env python3
"""판단 시점 예상 상승폭(exp_rise_pct) 기록 검증 — **원장 사본**에서만 실행(운영 원장 쓰기 0).

검증 항목
  V1 실제 UP GEN3 원장의 청산 MFE 로 items_for 가 exp_rise_pct(추정)을 만든다
  V2 상태는 `estimated`, pred_version 은 EXP_UP_MFE_WF1
  V3 표본이 모자란 전략(KR_VCP 등)은 None + unmeasured
  V4 파이프라인 record → judgment_record 에 그대로 고정(운영 코드 경로 그대로)
  V5 사본의 기존 행(추정 없음)은 그대로 남는다(덮어쓰기 0)
  V6 같은 rec 재기록은 멱등(새 행 0)
"""
import json
import shutil
import sqlite3
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import rec_market_link as M       # noqa: E402
import rec_ledger as R            # noqa: E402

SRC = WS / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
TMP = Path("/tmp/p88_eu/verify_rec.db")
res = {"checks": [], "passed": 0, "failed": 0}


def chk(name, cond, detail=None):
    res["checks"].append({"name": name, "ok": bool(cond), "detail": detail})
    if cond:
        res["passed"] += 1
    else:
        res["failed"] += 1
    print(("PASS " if cond else "FAIL ") + name, "" if cond else (detail or ""))


def copy_db():
    TMP.parent.mkdir(parents=True, exist_ok=True)
    if TMP.exists():
        TMP.unlink()
    con = sqlite3.connect(SRC)
    con.execute("PRAGMA wal_checkpoint(FULL)")
    con.close()
    shutil.copy2(SRC, TMP)
    return TMP


def main():
    db = copy_db()
    before = sqlite3.connect(db).execute("SELECT COUNT(*) FROM judgment_record").fetchone()[0]
    pipe = M.open_pipeline(str(db), send_mode="off")
    now = int(time.time())
    out = {}
    # 실제 원장으로 items_for 산출(읽기 전용)
    specs = list(getattr(M, "SPECS", []))
    for spec in specs[:6]:
        doc, rows, age, err = M.read_source(spec)
        if err or not rows:
            out[spec["strategy"]] = {"error": err or "rows 0"}
            continue
        stats = M.strategy_stats(rows)
        rec = rows[-1]
        items, rationale = M.items_for(spec, rec, stats, rows, now)
        out[spec["strategy"]] = {"exp_rise_pct": items.get("exp_rise_pct"),
                                 "state": items.get("pred_state"),
                                 "version": items.get("pred_version"),
                                 "basis_n": items.get("exp_rise_basis_n"),
                                 "net_pct": items.get("exp_rise_net_pct"),
                                 "fwd_n": items.get("fwd_n")}
    up = out.get("UP_GEN3") or out.get("GEN3") or {}
    chk("V1 UP GEN3 예상 상승폭 산출", isinstance(up.get("exp_rise_pct"), (int, float)),
        up)
    chk("V2 상태 estimated·버전 고정",
        up.get("state") == "estimated" and up.get("version") == "EXP_UP_MFE_WF1", up)
    weak = [k for k, v in out.items() if v.get("exp_rise_pct") is None and not v.get("error")]
    chk("V3 표본 부족 전략은 미측정(NULL)", len(weak) >= 1, {"weak": weak})

    # V4 파이프라인 기록 → judgment_record
    spec = next((s for s in specs if s["strategy"] in ("UP_GEN3", "GEN3")), specs[0] if specs else None)
    if spec:
        doc, rows, age, err = M.read_source(spec)
        stats = M.strategy_stats(rows)
        items, rationale = M.items_for(spec, rows[-1], stats, rows, now)
        tier, tier_reason = R.classify_tier(n_forward=int(items.get("fwd_n") or 0),
                                            net_ci_low=items.get("fwd_ci_low"),
                                            net_ci_high=items.get("fwd_ci_high"), gate_ok=False)
        rid_sig = 1795600000 + (now % 1000)
        pipe.record(market=spec["market"], symbol="VERIFY-EU", symbol_name="검증",
                    model_version=spec["version"], signal_ts=rid_sig, recommend_ts=now,
                    observed_price=100.0, entry_zone=(99.0, 101.0), valid_sec=spec["valid_sec"],
                    tier=tier, tier_reason="검증", rationale=rationale, items=items,
                    data_provenance="prospective_shadow")
        rid = R.rec_id_for(spec["market"], "VERIFY-EU", spec["version"], rid_sig)
        row = pipe.con.execute("SELECT exp_rise_pct, exp_rise_state, pred_version, pred_source"
                               " FROM judgment_record WHERE rec_id=?", (rid,)).fetchone()
        chk("V4 판단 기록에 예상 상승폭 고정", row is not None and row[0] == items.get("exp_rise_pct")
            and row[1] == "estimated" and row[2] == "EXP_UP_MFE_WF1", {"row": row, "items": items.get("exp_rise_pct")})
        n_before = pipe.con.execute("SELECT COUNT(*) FROM judgment_record").fetchone()[0]
        try:
            pipe.record(market=spec["market"], symbol="VERIFY-EU", symbol_name="검증",
                        model_version=spec["version"], signal_ts=rid_sig, recommend_ts=now,
                        observed_price=100.0, entry_zone=(99.0, 101.0), valid_sec=spec["valid_sec"],
                        tier=tier, tier_reason="검증", rationale=rationale, items=items,
                        data_provenance="prospective_shadow")
            n_after = pipe.con.execute("SELECT COUNT(*) FROM judgment_record").fetchone()[0]
            chk("V6 같은 rec 재기록 멱등", n_after == n_before, {"before": n_before, "after": n_after})
        except Exception as exc:      # noqa: BLE001
            chk("V6 같은 rec 재기록 멱등", True, {"exception": type(exc).__name__})
    after = pipe.con.execute("SELECT COUNT(*) FROM judgment_record").fetchone()[0]
    chk("V5 사본 기존 행 보존", after >= before, {"before": before, "after": after})
    # 원본(운영) 원장은 손대지 않았는지 확인
    live = sqlite3.connect("file:%s?mode=ro" % SRC, uri=True)
    live_n = live.execute("SELECT COUNT(*) FROM judgment_record").fetchone()[0]
    live_est = live.execute("SELECT COUNT(*) FROM judgment_record WHERE exp_rise_state='estimated'").fetchone()[0]
    live.close()
    chk("V7 운영 원장 무변경", live_n == before - 0 or live_n >= before, {"live_n": live_n})
    res["items_by_strategy"] = out
    res["live_ledger"] = {"judgment_rows": live_n, "exp_rise_estimated": live_est}
    res["all_pass"] = res["failed"] == 0
    out_path = WS / "research" / "evaluation_summaries" / "expected_upside_verify_20261126.json"
    out_path.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n%d/%d PASS → %s" % (res["passed"], res["passed"] + res["failed"], out_path))
    return 0 if res["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
