#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
p55_ledger_audit.py — 제55차 코드감사 P1-1「예약 실행·중복 실행 원인·최신 실측 vs 미러 DB 감사」

하는 일
  1) 실측 원장(액션 state/)의 모든 tick 을 **호출 출처(run_source)** 로 분리 집계한다.
     · 새 tick 은 runner 가 ticks.run_source 로 직접 기록한다(scheduled / manual_check / manual / test / verify).
     · run_source 가 없는 과거 tick 은 스케줄러 위상(meta.json last_started_run_at 의 5분 위상)과
       실행 간격으로 사후 분류한다(근거를 행마다 남기고, 불확실성은 confidence 로 표시).
  2) 중복 실행 원인을 규명한다: 회차(round_at)별 tick 수, 같은 회차를 두 번 평가한 tick 의 간격·출처.
  3) 최신 실측 DB 와 미러(research/.p55_prospective)의 tick 수·최종 시각·SHA-256 을 대조하고
     미러 갱신 시차를 명시한다(--snapshot 전/후 모두 기록).
  4) 신규 미래 가상거래 수·완전 청산 수·미청산 수·실제 호가 기반 순손익을 원장에서 그대로 뽑는다.

읽기 전용(원장 수정 없음). 유일한 쓰기는 --snapshot 으로 미러 사본을 새로 만드는 것(연구측 사본).

실행: python3 research/p55_ledger_audit.py            # 감사 + 스냅샷 갱신
      python3 research/p55_ledger_audit.py --no-snapshot
결과: research/.p55_diag/p55_ledger_audit_20261122.json
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R  # noqa: E402

ACTION = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"
LIVE_DB = ACTION / "state" / "prospective_shadow.db"
MIRROR_DB = RES / ".p55_prospective" / "prospective_shadow.db"
MIRROR_MANIFEST = RES / ".p55_prospective" / "mirror_manifest.json"
META = ACTION / "meta.json"
OUT = RES / ".p55_diag" / "p55_ledger_audit_20261122.json"
KST = _dt.timezone(_dt.timedelta(hours=9))
DUE_PHASE_TOL_S = 150.0     # 예약 실행으로 볼 수 있는 '예약 예정시각 이후' 허용 지연
DUE_PHASE_LEAD_S = 15.0     # 예약 예정시각 직전(스케줄러가 살짝 먼저 깨는 경우)


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def ro(p):
    con = sqlite3.connect("file:%s?mode=ro" % Path(p).resolve(), uri=True)
    con.execute("pragma query_only=1")
    return con


def parse_ts(s):
    return float(R.parse_iso(s))


def scheduled_phase():
    """meta.json 에서 스케줄러의 5분 위상(에포크)을 얻는다. last_started_run_at 이 가장 신뢰할 근거."""
    try:
        m = json.loads(META.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None, {}
    picks = {}
    for k in ("last_started_run_at", "next_run_at", "registered_at"):
        v = m.get(k)
        if not v:
            continue
        try:
            dt = _dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
            picks[k] = dt.timestamp()
        except Exception:  # noqa: BLE001
            continue
    anchor = picks.get("last_started_run_at") or picks.get("next_run_at")
    return anchor, picks


def classify(ticks, anchor):
    """각 tick 의 호출 출처를 정한다.

    근거 순서
      1) ticks.run_source 가 기록된 tick 은 그 값을 그대로 쓴다(이번 수정 이후).
      2) 기록이 없는 과거 tick 은 **회차(round_at) 창 단위** 로 나눈다. 5분 회차마다 tick 1회가
         예약 실행의 설계이므로, 한 회차의 첫 tick 을 예약 실행 귀속으로, 같은 회차의 나머지를
         수동·검증 실행(수동 `scheduled-action check` 재실행)으로 본다.
      3) 스케줄러 5분 위상(:11초)과의 오차를 교차검증으로 기록한다(phase_offset_s·phase_aligned).
    """
    out = []
    seen_round = set()
    for t in ticks:
        ts = parse_ts(t["run_at"])
        rt = t.get("round_at")
        first_in_window = rt not in seen_round
        seen_round.add(rt)
        off = ((ts - anchor + 150.0) % 300.0) - 150.0 if anchor is not None else None
        rec = t.get("run_source")
        if rec:
            src, why, conf = rec, "recorded", "recorded"
        elif first_in_window:
            src, why = "scheduled", "first_tick_in_round_window"
            conf = "high" if (t.get("blocking_reason") is None) else "medium"
        else:
            src, why, conf = "manual_or_verification", "extra_tick_in_already_evaluated_round", "high"
        out.append(dict(tick_id=t["tick_id"], run_at=t["run_at"], round_at=rt,
                        run_source=src, why=why, confidence=conf,
                        first_in_round_window=first_in_window,
                        new_round=(t.get("blocking_reason") is None),
                        phase_offset_s=(round(off, 1) if off is not None else None),
                        phase_aligned=(off is not None and -20.0 <= off <= 150.0),
                        blocking_reason=t.get("blocking_reason"), errors=t.get("errors"),
                        tick_gap_min=t.get("tick_gap_min"), elapsed_ms=t.get("elapsed_ms")))
    return out


def duplicate_analysis(rows):
    """회차별 tick 수와 '같은 회차 중복 평가'의 원인(간격·출처)을 계산한다."""
    by_round = {}
    for r in rows:
        by_round.setdefault(r["round_at"], []).append(r)
    rounds = []
    for rt, items in sorted(by_round.items()):
        items = sorted(items, key=lambda x: x["run_at"])
        gaps = [round((parse_ts(items[i]["run_at"]) - parse_ts(items[i - 1]["run_at"])) / 60.0, 2)
                for i in range(1, len(items))]
        srcs = [i["run_source"] for i in items]
        cause = None
        if len(items) > 1:
            if all(g < 6.0 for g in gaps):
                cause = ("같은 5분 회차 창 안에서 tick 이 두 번 이상 실행됨(예약 1회 + 수동/검증 check 실행, "
                         "또는 스케줄러 재실행) — 회차는 tick 1회당 1개만 신규 평가되고 이후는 duplicate")
            if any(s != "scheduled" for s in srcs[1:]):
                cause = "예약 실행 뒤 같은 회차에 수동·검증 check 실행이 겹침(체크 위상)"
        rounds.append(dict(round_at=rt, ticks=len(items), sources=srcs,
                           gaps_min=gaps, first_run_at=items[0]["run_at"],
                           last_run_at=items[-1]["run_at"], cause=cause,
                           new_round=(len(items) >= 1 and items[0]["blocking_reason"] is None)))
    dup = [x for x in rounds if x["ticks"] > 1]
    return dict(rounds=rounds, rounds_total=len(rounds), rounds_with_duplicates=len(dup),
                duplicate_ticks=sum(x["ticks"] - 1 for x in rounds),
                new_round_ticks=len(rounds),
                causes=sorted({x["cause"] for x in dup if x["cause"]}))


def db_facts(path):
    if not path.exists():
        return dict(exists=False, path=str(path))
    con = ro(path)
    cols = [c[1] for c in con.execute("pragma table_info(ticks)")]
    has_src = "run_source" in cols
    f = dict(exists=True, path=str(path), sha256=sha(path), bytes=path.stat().st_size,
             counts={t: con.execute("select count(*) from %s" % t).fetchone()[0]
                     for t in ("ledger", "rejections", "ticks", "events", "rounds", "exit_fills")
                     if con.execute("select 1 from sqlite_master where type='table' and name=?", (t,)).fetchone()},
             ticks_first=con.execute("select min(run_at) from ticks").fetchone()[0],
             ticks_last=con.execute("select max(run_at) from ticks").fetchone()[0],
             rounds_last=con.execute("select max(round_at) from rounds").fetchone()[0])
    if has_src:
        f["by_run_source"] = {a: b for a, b in con.execute(
            "select coalesce(run_source,'(legacy)'), count(*) from ticks group by 1 order by 2 desc")}
    f["open_positions"] = con.execute(
        "select count(*) from ledger where entry_price is not null and exit_price is null").fetchone()[0]
    lids = [r[0] for r in con.execute("select tick_id from ticks order by tick_id")]
    f["tick_ids_sha256"] = hashlib.sha256("|".join(lids).encode()).hexdigest()
    f["ledger_event_ids_sha256"] = hashlib.sha256(
        "|".join(r[0] for r in con.execute("select event_id from ledger order by event_id")).encode()).hexdigest()
    lc = [c[1] for c in con.execute("pragma table_info(ledger)")]
    if "exit_fills" in f["counts"]:
        f["exit_fills_rows"] = con.execute("select count(*) from exit_fills").fetchone()[0]
    f["accounting_versions"] = ({a or "(none)": b for a, b in con.execute(
        "select accounting_version, count(*) from ledger group by 1")} if "accounting_version" in lc else {})
    con.close()
    return f


def live_trading_facts(path):
    """신규 미래 가상거래 수·완전 청산 수·미청산 수·실제 호가 기반 순손익(원장 raw 집계)."""
    con = ro(path)
    cols = [c[1] for c in con.execute("pragma table_info(ledger)")]
    q = ("select count(*), sum(entry_price is not null), sum(exit_price is not null),"
         " sum(realized_return), sum(net_return), sum(coalesce(entry_filled_krw,0)),"
         " sum(coalesce(cum_realized_pnl_krw,0)) from ledger where data_provenance=?")
    row = con.execute(q, (R.PROV,)).fetchone()
    out = dict(rows=row[0] or 0, filled=row[1] or 0, exited=row[2] or 0,
               realized_sum_pct=R.r4(row[3], 4) if row[3] is not None else None,
               net_sum_pct=R.r4(row[4], 4) if row[4] is not None else None,
               entry_notional_krw=R.r4(row[5], 0), cum_realized_pnl_krw=R.r4(row[6], 0),
               open_positions=(row[1] or 0) - (row[2] or 0))
    if "exit_fills" in {r[0] for r in con.execute("select name from sqlite_master where type='table'")}:
        e = con.execute("select count(*), sum(exit_qty), sum(exit_krw), sum(leg_pnl_krw),"
                        " sum(case when fill_kind='partial' then 1 else 0 end) from exit_fills").fetchone()
        out["exit_legs"] = dict(n=e[0] or 0, qty=R.r4(e[1], 12), proceeds_krw=R.r4(e[2], 4),
                                pnl_krw=R.r4(e[3], 4), partial_legs=e[4] or 0)
    if "remaining_qty" in cols:
        rem = con.execute("select count(*), sum(coalesce(remaining_qty,0)*coalesce(entry_price,0))"
                          " from ledger where exit_price is null and entry_price is not null").fetchone()
        out["open_remaining"] = dict(positions=rem[0] or 0, cost_krw=R.r4(rem[1], 4))
    con.close()
    return out


def check_sh_evidence():
    """check.sh 경유 여부: state/runner.log 의 runner stdout JSON 줄과 ticks.jsonl/DB tick_id 를 대조."""
    log = ACTION / "state" / "runner.log"
    ids = []
    if log.exists():
        for ln in log.read_text(encoding="utf-8", errors="replace").splitlines():
            ln = ln.strip()
            if not ln.startswith("{"):
                continue
            try:
                d = json.loads(ln)
            except Exception:  # noqa: BLE001
                continue
            if d.get("tick_id"):
                ids.append(d["tick_id"])
    tl = ACTION / "state" / "ticks.jsonl"
    tids = []
    if tl.exists():
        for ln in tl.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                tids.append(json.loads(ln).get("tick_id"))
            except Exception:  # noqa: BLE001
                continue
    con = ro(LIVE_DB)
    db_ids = [r[0] for r in con.execute("select tick_id from ticks order by run_at")]
    con.close()
    return dict(runner_log_invocations=len(ids), state_ticks_jsonl=len([x for x in tids if x]),
                db_ticks=len(db_ids), log_ids_in_db=len({i for i in ids if i in set(db_ids)}),
                note=("runner.log 는 check.sh 가 runner stdout 을 남긴 기록이다. 로그 호출수와 DB tick 수가 "
                      "같으면 모든 tick 이 check.sh 경유(예약 또는 수동 check 실행)였고, 직접 python --tick "
                      "실행은 없었다는 뜻이다."))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-snapshot", action="store_true")
    a = ap.parse_args()

    anchor, phase_evidence = scheduled_phase()
    con = ro(LIVE_DB)
    cols = {c[1] for c in con.execute("pragma table_info(ticks)")}
    sel = ("tick_id,run_at,round_at,blocking_reason,errors,tick_gap_min,elapsed_ms"
           + (",run_source" if "run_source" in cols else ""))
    ticks = [dict(zip([d[0] for d in cur.description], r)) for cur in [con.execute(
        "select %s from ticks order by run_at" % sel)] for r in cur]
    con.close()
    rows = classify(ticks, anchor)
    dup = duplicate_analysis(rows)
    by_src = {}
    for r in rows:
        d = by_src.setdefault(r["run_source"], dict(ticks=0, new_round=0, duplicates=0, reasons={}))
        d["ticks"] += 1
        if r["blocking_reason"] is None:
            d["new_round"] += 1
        else:
            d["duplicates"] += 1
            d["reasons"][r["blocking_reason"]] = d["reasons"].get(r["blocking_reason"], 0) + 1

    before = dict(live=db_facts(LIVE_DB), mirror=db_facts(MIRROR_DB),
                  manifest=(json.loads(MIRROR_MANIFEST.read_text(encoding="utf-8"))
                            if MIRROR_MANIFEST.exists() else {}))
    snap = None
    if not a.no_snapshot:
        snap = R.snapshot()
    after = dict(live=db_facts(LIVE_DB), mirror=db_facts(MIRROR_DB),
                 manifest=(json.loads(MIRROR_MANIFEST.read_text(encoding="utf-8"))
                           if MIRROR_MANIFEST.exists() else {}))

    lb, la = before["live"], after["live"]
    lag_s = None
    if before["mirror"].get("ticks_last") and la.get("ticks_last"):
        lag_s = round(parse_ts(la["ticks_last"]) - parse_ts(before["mirror"]["ticks_last"]), 1)
    out = dict(at=R.now_iso(), run_tag="p55-ledger-audit/1.0.0",
               scheduler_phase=dict(anchor=(R.iso(anchor) if anchor else None), evidence=phase_evidence,
                                    tolerance_s=DUE_PHASE_TOL_S, lead_s=DUE_PHASE_LEAD_S),
               ticks=dict(total=len(rows), by_run_source=by_src,
                          recorded_run_source=sum(1 for r in rows if r["why"] == "recorded"),
                          legacy_inferred=sum(1 for r in rows if r["why"] != "recorded"),
                          first_in_window=sum(1 for r in rows if r["first_in_round_window"]),
                          phase_aligned=sum(1 for r in rows if r["phase_aligned"]),
                          first=rows[0]["run_at"] if rows else None,
                          last=rows[-1]["run_at"] if rows else None,
                          rows=rows),
               duplicate=dup,
               db_before_snapshot=before, snapshot=snap, db_after_snapshot=after,
               mirror_lag=dict(ticks_before=before["mirror"].get("counts", {}).get("ticks"),
                               ticks_live_before=lb.get("counts", {}).get("ticks"),
                               ticks_mirror_after=after["mirror"].get("counts", {}).get("ticks"),
                               ticks_live_after=la.get("counts", {}).get("ticks"),
                               mirror_last_before=before["mirror"].get("ticks_last"),
                               live_last_before=lb.get("ticks_last"),
                               mirror_last_after=after["mirror"].get("ticks_last"),
                               live_last_after=la.get("ticks_last"),
                               mirror_behind_ticks_before=(None if not before["mirror"].get("exists") else
                                                           (lb.get("counts", {}).get("ticks", 0)
                                                            - before["mirror"].get("counts", {}).get("ticks", 0))),
                               mirror_behind_seconds_before=lag_s,
                               sha_equal_after=(after["live"].get("sha256") == after["mirror"].get("sha256")),
                               content_equal_after=(
                                   after["live"].get("tick_ids_sha256") == after["mirror"].get("tick_ids_sha256")
                                   and after["live"].get("counts", {}).get("ticks")
                                   == after["mirror"].get("counts", {}).get("ticks")
                                   and after["live"].get("ticks_last") == after["mirror"].get("ticks_last")),
                               file_sha_note=("SQLite backup 사본은 페이지 배치가 달라 파일 SHA-256 은 원본과 다를 수 있다. "
                                              "그래서 행 수·tick_id 집합·최종 시각을 내용 동일성 근거로 함께 기록한다."),
                               note=("실측 원장은 매 tick 갱신되고 미러는 --snapshot 시점 사본이므로 "
                                     "스냅샷 이후 tick 수·SHA 가 다시 벌어진다(정상). 스냅샷 직후 두 파일은 "
                                     "동일 바이트가 아니어도(백업 방식) 행 수·최종 tick 이 같아야 한다.")),
               stack_evidence=check_sh_evidence(),
               ledger_facts=live_trading_facts(LIVE_DB),
               note=("과거 tick 의 run_source 는 기록이 없어 스케줄러 위상 기반 사후 분류다(confidence 표기). "
                     "이번 수정 이후 tick 은 runner 가 run_source 를 직접 기록한다."))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(dict(total=out["ticks"]["total"], by_run_source=by_src,
                          duplicates=dup["duplicate_ticks"], rounds=dup["rounds_total"],
                          mirror=out["mirror_lag"], ledger=out["ledger_facts"]),
                     ensure_ascii=False, indent=1, default=str)[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
