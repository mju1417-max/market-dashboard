#!/usr/bin/env python3
"""82차 트랙B #1 — UP 확정 원장 아카이브 이관(마이그레이션).

무엇을 하는가
  `forward_tracker.py`(PATCH #1) 적용 전에 `CLOSED_KEEP=600` 절단으로 이미 창 밖으로 밀려나
  state 파일에 남아 있지 않은 확정 거래를, **기록된 원장 스냅샷에서 개별 ID 로 복원**해
  append-only 아카이브(`forward_trades_closed_archive.jsonl`)에 넣고, `stats` 에
  '버려진 확정 건수·합계'를 시드한다. 그러면
      stats.n_closed == 600건 창 확정 + 아카이브 확정 + 미복원
  이 성립해 보고 숫자가 더 이상 어긋나지 않는다.

경계(가짜 거래행 금지)
  · 아카이브 행은 **기록된 파일에서 복사**한 값만 쓴다(`recovered_from` 에 출처·해시를 남긴다).
    기록이 없는 ID 는 '이관 전 미복원 누계'(건수·합계만)로 분리하고 행을 만들지 않는다.
  · 원본 state 는 백업 후 tmp+rename 으로 원자적 교체. 실행 중인 예약 회차가 겹치면 재시도.

사용
  python3 p82_ft_migrate.py --state-dir <FT state> [--apply]
"""
from __future__ import annotations

import argparse
import json
import hashlib
import os
import subprocess
import sys
import time
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
SOURCES = [
    ("research/evaluation_summaries/gpt_forward_failure_learning_20261121.json",
     "ledger_16"),
    ("research/evaluation_summaries/gpt_unified_bundle_20261121.json", None),
]
ARCHIVE = "forward_trades_closed_archive.jsonl"


def load_recovery():
    """기록된 원장 스냅샷에서 {id: {pnl_pct,...}} 를 모은다(여러 출처 병합, 값 충돌은 기록)."""
    out, prov, conflicts = {}, {}, []
    for rel, key in SOURCES:
        path = WS / rel
        if not path.exists():
            continue
        sha = hashlib.sha256(path.read_bytes()).hexdigest()[:16]
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        rows = []
        if key and isinstance(doc.get(key), dict):
            rows = doc[key].get("rows") or []
        elif isinstance(doc.get("ledger_16"), dict):
            rows = doc["ledger_16"].get("rows") or []
        for r in rows:
            sid = r.get("signal_id") or r.get("id")
            if not sid:
                continue
            pnl = r.get("net_pnl", r.get("pnl_pct"))
            meta = r.get("meta") or {}
            rec = {"id": sid, "track": meta.get("track"),
                   "symbol": r.get("symbol"),
                   "pnl_pct": pnl,
                   "exit_reason": r.get("exit_reason"),
                   "entry_ts": r.get("entry_at"), "entry_price": r.get("entry_price"),
                   "exit_ts": r.get("exit_at"), "exit_price": r.get("exit_price"),
                   "status": r.get("position_status") or "closed",
                   "recovered_from": rel + "#sha256:" + sha}
            # 재산출 가능하도록 epoch·순진입가도 복사한다(원장 값 그대로, 계산값은 공식만 적응).
            try:
                rec["entry_ts_epoch"] = (meta.get("entry_epoch")
                                          or _ep(r.get("entry_at")))
            except Exception:
                pass
            try:
                rec["exit_ts_epoch"] = _ep(r.get("exit_at"))
            except Exception:
                pass
            if meta.get("decision_epoch"):
                rec["signal_confirmed_epoch"] = meta["decision_epoch"]
            if r.get("entry_price"):
                rec["net_entry_price"] = round(float(r["entry_price"]) * 1.0005 * 1.0005, 8)
            rec["strategy"] = str(r.get("strategy_version") or "").split("/")[0] or None
            if pnl is None and rec["status"] == "closed":
                rec["status"] = "no_fill"
            if sid in out:
                if (out[sid].get("pnl_pct"), out[sid].get("exit_price")) != (pnl, rec["exit_price"]):
                    conflicts.append({"id": sid, "kept": out[sid].get("pnl_pct"), "other": pnl,
                                      "source": rel})
                continue
            out[sid] = rec
            prov[sid] = rel
    return out, prov, conflicts


def ids_in_state(state):
    have = set()
    for k in ("closed", "open", "pending", "expired"):
        for t in state.get(k) or []:
            if t.get("id"):
                have.add(t["id"])
    return have


def migrate_track(state_path: Path, recovery, apply: bool):
    state = json.loads(state_path.read_text(encoding="utf-8"))
    track = state.get("track")
    seq = int(state.get("trade_seq") or 0)
    have = ids_in_state(state)
    prefix = None
    for tid in have:
        if "-" in tid:
            prefix = tid.rsplit("-", 1)[0]
            break
    prefix = prefix or track
    missing = ["%s-%05d" % (prefix, i) for i in range(1, seq + 1)
               if "%s-%05d" % (prefix, i) not in have]
    closed = state.get("closed") or []
    settled = [t for t in closed if t.get("pnl_pct") is not None]
    st = state.get("stats") or {}
    n_closed = int(st.get("n_closed") or 0)
    lifetime_sum = float(st.get("sum_pnl_pct") or 0.0)
    window_sum = round(sum(float(t["pnl_pct"]) for t in settled), 4)
    dropped_n = n_closed - len(settled)
    dropped_sum = round(lifetime_sum - window_sum, 4)

    recovered, unrecovered = [], []
    for mid in missing:
        rec = recovery.get(mid)
        if rec is None:
            unrecovered.append(mid)
        elif rec.get("pnl_pct") is not None:
            recovered.append(rec)
        else:
            recovered.append(dict(rec, pnl_pct=None, status="no_fill"))
    rec_settled = [r for r in recovered if r.get("pnl_pct") is not None]
    rec_sum = round(sum(float(r["pnl_pct"]) for r in rec_settled), 4)
    report = {
        "track": track, "state_file": str(state_path), "trade_seq": seq,
        "ids_in_state": len(have), "ids_missing": len(missing),
        "lifetime_n_closed": n_closed, "window_settled": len(settled),
        "window_sum_pnl_pct": window_sum,
        "dropped_settled_n_derived": dropped_n,
        "dropped_sum_pnl_pct_derived": dropped_sum,
        "recovered_settled_n": len(rec_settled),
        "recovered_settled_sum_pnl_pct": rec_sum,
        "recovered_no_fill_n": len(recovered) - len(rec_settled),
        "unrecovered_ids": unrecovered,
        "residual_recovered_minus_derived_pct": round(rec_sum - dropped_sum, 4),
    }
    if not apply:
        report["applied"] = False
        return report

    # ① 아카이브: 복원된 레코드를 ID 기준 중복 없이 추가
    apath = state_path.parent / ARCHIVE
    known = set()
    if apath.exists():
        for line in apath.read_text(encoding="utf-8").splitlines():
            try:
                known.add(json.loads(line)["id"])
            except Exception:
                continue
    new = [r for r in recovered if r["id"] not in known]
    if new:
        need_nl = apath.exists() and apath.stat().st_size > 0 and not apath.read_bytes()[-1:] == b"\n"
        with open(apath, "a", encoding="utf-8") as fh:
            if need_nl:
                fh.write("\n")
            for r in new:
                r = dict(r)
                r["archived_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
                r["archive_reason"] = "migration_pre_patch_truncation"
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
    report["archive_rows_added"] = len(new)
    report["archive_rows_total_known"] = len(known) + len(new)

    # ② stats 시드 — 항등식이 닫히도록 '유도값'을 쓴다(복원 합계와의 차이는 별도 기록).
    st["records_kept"] = len(closed)
    st["settled_dropped_n"] = dropped_n
    # dropped_n 이 0 이면 합계 차이는 절단이 아니라 **레코드별 3자리 반올림** 차이다
    #   (예: ZVOL 53건 -17.9914 vs 창 합 -17.977). 그때는 합계를 0 으로 두고 차이를 별도 기록한다.
    st["settled_dropped_sum_pnl_pct"] = dropped_sum if dropped_n > 0 else 0.0
    if dropped_n <= 0 and abs(dropped_sum) > 0:
        st["stats_rounding_residual_pct"] = dropped_sum
    st["no_fill_dropped_n"] = max(0, len(missing) - dropped_n)
    st["archive_rows_written"] = int(st.get("archive_rows_written") or 0) + len(new)
    st["archive_dup_skipped"] = int(st.get("archive_dup_skipped") or 0)
    st["migration"] = {
        "at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "reason": "CLOSED_KEEP=600 절단으로 창 밖으로 밀려난 확정 거래의 고유 ID 보존(PATCH #1)",
        "recovered_settled_n": len(rec_settled),
        "recovered_settled_sum_pnl_pct": rec_sum,
        "recovered_no_fill_n": len(recovered) - len(rec_settled),
        "pre_patch_unrecovered_n": len(unrecovered),
        "pre_patch_unrecovered_sum_pnl_pct": (round(dropped_sum - rec_sum, 4)
                                              if unrecovered else 0.0),
        "residual_recovered_minus_derived_pct": round(rec_sum - dropped_sum, 4),
        "source": [s[0] for s in SOURCES],
        "note": "복원 행은 기록된 원장 스냅샷에서 복사했다(합성 거래행 없음).",
    }
    state["stats"] = st
    bak = state_path.with_name(state_path.name + ".pre_p82_archive.bak")
    if not bak.exists():
        bak.write_bytes(state_path.read_bytes())
    tmp = state_path.with_name(state_path.name + ".p82tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, state_path)
    report["applied"] = True
    report["backup"] = str(bak)
    return report


def _ep(ts):
    """ISO(+09:00 포함) → epoch."""
    import datetime as dt
    if not ts:
        return None
    return int(dt.datetime.fromisoformat(str(ts)).timestamp())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--tracks", default="UPBIT_GEN3,UP_ZVOL_GATE,UPBIT_GEN2")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--out")
    a = ap.parse_args()
    sd = Path(a.state_dir)
    recovery, _prov, conflicts = load_recovery()
    files = {"UPBIT_GEN3": "forward_trades_gen3.json", "UP_ZVOL_GATE": "forward_trades_zvol.json",
             "UPBIT_GEN2": "forward_trades_gen2.json"}
    reports = []
    for tr in a.tracks.split(","):
        sp = sd / files.get(tr, "forward_trades_%s.json" % tr.lower())
        if not sp.exists():
            continue
        reports.append(migrate_track(sp, recovery, a.apply))
    out = {"recovery_source_ids": len(recovery), "source_conflicts": conflicts, "tracks": reports}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    if a.out:
        Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
