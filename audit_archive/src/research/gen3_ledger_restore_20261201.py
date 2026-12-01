#!/usr/bin/env python3
"""UPBIT_GEN3 전진 장부 복원 — 2026-11-30 18:17:54 초기화 사고.

사고: 18:17:54 회차가 state 파일을 **없는 파일로 보고** 빈 장부를 새로 써서,
2,464청산·−1,131.241%p 가 0이 됐다(원인 규명은 보고서 §1).

복원 재료(모두 실측 스냅숏, 합성 행 없음)
  ① prefail  : state/.nfs2d46964b95407f6d00043a89  → 18:08:10 저장분 그대로
     (virtiofs silly-rename 잔재. forward_started_at 11-18 17:29:11,
      n_closed 2,464 · sum −1,131.2412 · 창 600 · open 32 · pending 3 · trade_seq 2610)
  ② reset-era: 18:17:54~현재 07:3x 에 새로 쌓인 101신호(97청산·4open) —
     사고 뒤 정상 회차가 기록한 실제 거래. id 는 00001~00101 로 ①과 충돌하므로
     2611~ 부터 다시 번호를 준다(원 id 는 `reset_era_id` 에 남긴다).

순서
  1) ①을 기준으로 open/pending 을 **제작 규칙 그대로** 정산한다
     (forward_tracker.settle_open / fill_pending + 1분봉 DB).
  2) ②의 청산·open 을 trade_id 기준 중복 없이 병합한다(시각 순서 유지).
  3) CLOSED_KEEP 절단·아카이브 회계를 정상 경로로 다시 적용하고 항등식을 검사한다.

사용
  python3 research/gen3_ledger_restore_20261201.py            # 계산만(장부 무변경)
  python3 research/gen3_ledger_restore_20261201.py --write     # 적용(백업 후)
"""
import argparse
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import forward_tracker as ft  # noqa: E402

STATE = (HERE.parent / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state")
PRE = STATE / "recovery" / "forward_trades_gen3.prefail_20261130T180810.json"
CUR_SNAPSHOT = STATE / "recovery" / "forward_trades_gen3.reset_20261130T181754_before_restore.json"
DB = HERE.parent / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
TRACK = "UPBIT_GEN3"


def snap(state, label):
    st = state.get("stats") or {}
    return {
        "label": label,
        "forward_started_at": state.get("forward_started_at"),
        "signals": st.get("signals_detected"),
        "entries": st.get("entries"),
        "no_fill": st.get("no_fill"),
        "n_closed": st.get("n_closed"),
        "wins": st.get("wins"),
        "losses": st.get("losses"),
        "sum_pnl_pct": st.get("sum_pnl_pct"),
        "window": len(state.get("closed") or []),
        "open": len(state.get("open") or []),
        "pending": len(state.get("pending") or []),
        "trade_seq": state.get("trade_seq"),
        "run_count": state.get("run_count"),
    }


def _iso_key(t):
    return (t.get("signal_bar_ts") or t.get("entry_ts") or "",)


def merge_maps(dst, src, mode="max"):
    for k, v in (src or {}).items():
        if k not in dst:
            dst[k] = v
            continue
        if mode == "max":
            try:
                if isinstance(v, list) and isinstance(dst[k], list):
                    if (v[0], v[1]) > (dst[k][0], dst[k][1]):
                        dst[k] = v
                elif str(v) > str(dst[k]):
                    dst[k] = v
            except (TypeError, IndexError):
                dst[k] = v
        elif mode == "min":
            if str(v) < str(dst[k]):
                dst[k] = v


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--cur", default=None,
                    help="②의 원천 파일(기본=지금 살아 있는 state 파일 — 마지막 실행 뒤 기록도 잃지 않는다)")
    ap.add_argument("--now", default=None, help="정산 기준 시각(ISO, 기본=현재)")
    ap.add_argument("--step-min", type=int, default=5)
    args = ap.parse_args(argv)

    now_ep = int(ft.parse_dt(args.now)) if args.now else int(__import__("time").time())
    cfg = ft.TRACKS[TRACK]
    ft.ARCHIVE_DIR = str(STATE)                      # 절단 아카이브 위치 = 이 액션 state/
    state_path = STATE / cfg["state_file"]

    cur_path = Path(args.cur) if args.cur else state_path
    pre = json.loads(PRE.read_text(encoding="utf-8"))
    cur = json.loads(cur_path.read_text(encoding="utf-8"))
    rows = {"prefail": snap(pre, "① prefail 18:08"),
            "reset_era": snap(cur, "② reset-era(보존)"),
            "prefail_base": None, "after_settle": None, "final": None}

    # ── 1) ①의 open/pending 정산 — 제작 규칙 그대로(같은 DB·같은 함수)
    db = ft.CandleDB(DB, cfg, state_dir=str(STATE))
    try:
        base = json.loads(PRE.read_text(encoding="utf-8"))
        rows["prefail_base"] = snap(base, "① 기준(정산 전)")
        settled_a = ft.settle_open(base, db, now_ep, verbose=False)
        filled = ft.fill_pending(base, db, now_ep, cfg, verbose=False)
        settled_b = ft.settle_open(base, db, now_ep, verbose=False)
        rows["after_settle"] = snap(base, "① 정산 후")
        settle_detail = {
            "settled_first_pass": len(settled_a),
            "filled_from_pending": len(filled),
            "settled_after_fill": len(settled_b),
            "still_open": len(base.get("open") or []),
            "reasons": {},
        }
        for t in settled_a + settled_b:
            r = t.get("exit_reason") or "?"
            settle_detail["reasons"][r] = settle_detail["reasons"].get(r, 0) + 1
    finally:
        db.close()

    # ── 2) ② 병합 — id 재부여(2611~), 시각 순서 유지, 중복 없음
    seq = int(base.get("trade_seq") or 0)
    known = {t.get("id") for t in (base.get("closed") or []) + (base.get("open") or [])
             + (base.get("pending") or [])}
    arch_ids, _n = ft._archive_ids()
    st = base["stats"]
    merged_closed, merged_open, merged_pending = [], [], []
    remap = []
    cur_rows = sorted((cur.get("closed") or []) + (cur.get("open") or []) + (cur.get("pending") or []),
                      key=_iso_key)
    for t in cur_rows:
        seq += 1
        new_id = "UPBIT_GEN3-%05d" % seq
        while new_id in known or new_id in arch_ids:      # 이론상 불가, 방어
            seq += 1
            new_id = "UPBIT_GEN3-%05d" % seq
        old = t.get("id")
        t = dict(t)
        t["reset_era_id"] = old
        t["recovered_from"] = "reset_era_20261130T181754"
        t["id"] = new_id
        t["signal_id"] = new_id
        known.add(new_id)
        remap.append({"id": new_id, "reset_era_id": old, "symbol": t.get("symbol"),
                      "signal_bar_ts": t.get("signal_bar_ts"), "status": t.get("status"),
                      "pnl_pct": t.get("pnl_pct")})
        if t.get("status") == "closed":
            merged_closed.append(t)
        elif t.get("status") == "pending":
            merged_pending.append(t)
        else:
            merged_open.append(t)

    for t in merged_closed:                      # stats 누적(정상 경로와 같은 규칙)
        if t.get("pnl_pct") is None:             # 무체결 종결 행 — n_closed 에 넣지 않는다
            st["no_fill"] += 1
            continue
        st["n_closed"] += 1
        if float(t.get("pnl_pct") or 0.0) > 0:
            st["wins"] += 1
        else:
            st["losses"] += 1
        st["sum_pnl_pct"] = round(float(st["sum_pnl_pct"]) + float(t["pnl_pct"]), 4)
        if t.get("recommendable"):
            st["recommended_n"] += 1
            st["recommended_sum_pnl_pct"] = round(
                float(st["recommended_sum_pnl_pct"]) + float(t["pnl_pct"]), 4)
        r = t.get("exit_reason") or "?"
        st["exit_reasons"][r] = int(st["exit_reasons"].get(r, 0)) + 1
    st["signals_detected"] += int(cur["stats"].get("signals_detected") or 0)
    st["entries"] += int(cur["stats"].get("entries") or 0)
    st["no_fill"] += int(cur["stats"].get("no_fill") or 0)

    base["closed"] = (base.get("closed") or []) + merged_closed
    base["open"] = (base.get("open") or []) + merged_open
    base["pending"] = (base.get("pending") or []) + merged_pending

    # 스캔 상태: ①은 18:08, ②는 07:3x — 늦은 쪽 값으로 잇는다(재검출 방지)
    merge_maps(base.setdefault("symbol_first_seen", {}), cur.get("symbol_first_seen"), "min")
    merge_maps(base.setdefault("last_signal_ts", {}), cur.get("last_signal_ts"), "max")
    merge_maps(base.setdefault("bar_seen", {}), cur.get("bar_seen"), "max")
    base["day_seed"] = cur.get("day_seed") or base.get("day_seed")
    base["day_signals"] = cur.get("day_signals") or {}
    base["last_scan"] = cur.get("last_scan") or base.get("last_scan")
    base["scan_cursor"] = cur.get("scan_cursor", base.get("scan_cursor"))
    base["run_count"] = int(base.get("run_count") or 0) + int(cur.get("run_count") or 0)
    base["last_run_at"] = max(filter(None, [base.get("last_run_at"), cur.get("last_run_at")]))
    base["trade_seq"] = seq
    base["stats"]["recovery_20261130T181754"] = {
        "at": ft.iso(int(__import__("time").time())),
        "prefail": rows["prefail"],
        "settled": settle_detail,
        "merged_reset_era": {"closed": len(merged_closed), "open": len(merged_open),
                             "pending": len(merged_pending),
                             "id_range": [remap[0]["id"], remap[-1]["id"]] if remap else None},
        "note": "①은 18:08:10 저장본, ②는 사고 후 정상 회차 기록. 합성 거래행 없음. "
                "비용은 각 행의 체결 시점 cost_pct(실측 5분 호가 스프레드+수수료) 그대로.",
    }

    # ── 3) 절단·아카이브 회계(정상 경로) + 항등식
    ft.truncate_closed(base)
    arch_ids2, arch_rows2 = ft._archive_ids()       # 절단이 실제로 쓴 뒤의 아카이브로 검사
    rep = ft.reconcile_state(base, archive_ids=arch_ids2)
    rep["archive"] = {"rows_before": _n, "rows_after": arch_rows2, "ids": len(arch_ids2)}
    rows["final"] = snap(base, "③ 최종")

    print(json.dumps({
        "now": ft.iso(now_ep),
        "table": rows,
        "settle": settle_detail,
        "merged": {"closed": len(merged_closed), "open": len(merged_open),
                   "pending": len(merged_pending)},
        "reconcile": rep,
        "state_file": str(state_path),
        "cur_source": str(cur_path),
    }, ensure_ascii=False, indent=1, default=str))

    if not args.write:
        print("\n[dry-run] 장부는 쓰지 않았다. 적용하려면 --write")
        return 0 if rep["ok"] else 3

    if not rep["ok"]:
        print("[abort] 항등식 불일치 — 쓰지 않는다.", file=sys.stderr)
        return 3

    stamp = datetime.now(ft.KST).strftime("%Y%m%dT%H%M%S")
    for p in (state_path, STATE / "forward_trades_closed_archive.jsonl"):
        if p.exists():
            shutil.copy2(str(p), "%s.bak_gen3restore_%s" % (p, stamp))
    payload = json.dumps(base, ensure_ascii=False, indent=1)
    ft.save_json_atomic(state_path, base)
    back = json.loads(state_path.read_text(encoding="utf-8"))
    ok = int(back["stats"]["n_closed"]) == int(base["stats"]["n_closed"])
    (STATE / ("recovery/gen3_restore_%s.json" % stamp)).write_text(payload, encoding="utf-8")
    print("[write] %s · n_closed=%d · read-back %s" % (
        state_path.name, back["stats"]["n_closed"], "OK" if ok else "MISMATCH"))
    return 0 if ok else 4


if __name__ == "__main__":
    sys.exit(main())
