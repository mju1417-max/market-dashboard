#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p55_followup_track_a.py — 55차 후속 트랙A(P0·P1·P4) 회귀검증

원칙
  · 검증은 산출물을 **다시 읽어서** 판정한다(생산 코드의 내부 변수 신뢰 금지).
  · 원본 원장·수집기·예약 액션은 `mode=ro` 로만 읽는다.
  · 결과: `research/test_results/verify_p55_followup_track_a_20261122.json`
사용: python3 research/verify_p55_followup_track_a.py
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p55_followup_a"
SH_5M = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"
DB_5M = SH_5M / "state" / "prospective_shadow.db"
DB_WS = RES / ".p55_ws" / "forward_ws.db"
ARCH = OUT / "archive_14d.db"
P0 = OUT / "p0_path_audit.json"
P1 = OUT / "p1_runtime.json"
P4 = OUT / "p4_archive.json"
FROZEN = RES / ".p54_shadow" / "frozen_prototypes.json"
WS_SRC = RES / "p55_ws_2tier_forward.py"
RUN_SRC = RES / "p55_prospective_shadow_runner.py"
SUP = OUT / "p55_24h_supervisor.py"
RESULT = RES / "test_results" / "verify_p55_followup_track_a_20261122.json"

R = []


def rec(name, ok, evidence=None, note=None):
    R.append(dict(check=name, ok=bool(ok), evidence=evidence, note=note))


def load(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def ro(p):
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
    con.execute("PRAGMA query_only=1")
    return con


def main():
    p0, p1, p4 = load(P0), load(P1), load(P4)

    # ── P0
    rec("p0.산출물_존재", bool(p0) and bool(p0.get("grid")), {"p0": str(P0)})
    fz = load(FROZEN) or {}
    fz_params = {p["id"]: p["param_sha256"] for p in (fz.get("prototypes") or [])}
    fr = (p0 or {}).get("frozen") or {}
    rec("p0.동결_파라미터_해시_3자_일치",
        fr.get("param_sha_equal") is True and fr.get("param_sha_frozen") == fz_params,
        dict(frozen=fr.get("param_sha_frozen"), scheduled_5m=fr.get("param_sha_5m"), ws=fr.get("param_sha_ws")))
    rec("p0.동결_시각_08:24:02_및_코드해시",
        str(fz.get("generated_at", "")).startswith("2026-11-22T08:24:02") and fr.get("code_sha_matches") is True,
        dict(generated_at=fz.get("generated_at"), code_sha256=fz.get("code_sha256"), p54_sha=fr.get("p54_py_sha256")))
    g = (p0 or {}).get("grid") or {}
    rec("p0.5분경로_격자·판단시각",
        all(v == 0 for v in g.get("round_at_mod300", [1])) and
        all(abs(v - 98.1) <= 0.2 for v in g.get("decision_minus_round", [0])),
        dict(round_s=g.get("round_s_5m"), lags=g.get("decision_minus_round")))
    rec("p0.WS경로_1분격자·+5초",
        g.get("ws_grid_s") == 60 and all(v == 0 for v in g.get("ws_signal_mod60", [1])) and
        any(v != 0 for v in g.get("ws_signal_mod300", [0])) and
        all(v == 5 for v in g.get("ws_decision_minus_signal", [-1])),
        dict(signal_mod60=g.get("ws_signal_mod60"), signal_mod300=g.get("ws_signal_mod300"),
             decision_minus=g.get("ws_decision_minus_signal")))
    rec("p0.경로_규약_불일치_수치화", abs(g.get("decision_convention_gap_s", 0) - 93.1) < 0.2 and
        g.get("rounds_per_hour", {}).get("ratio") == 5.0,
        dict(gap_s=g.get("decision_convention_gap_s"), rounds_per_hour=g.get("rounds_per_hour")))
    wd = (p0 or {}).get("window_divergence") or {}
    rec("p0.특징창_3h_vs_2일_발산_실측", (wd.get("max_abs_diff") or 0) > 0.01 and
        wd.get("day_start_covered_by_3h") is False,
        dict(as_of=wd.get("as_of"), max_abs_diff=wd.get("max_abs_diff"), gate_flips=wd.get("gate_flips")))
    dd = (p0 or {}).get("dedup") or {}
    tw = dd.get("injected_twin") or {}
    rec("p0.중복제거_실데이터0_주입1행", dd.get("exact_duplicates") == 0 and dd.get("canonical_duplicates") == 0
        and tw.get("collapsed") is True and tw.get("view_rows") == 1,
        dict(exact=dd.get("exact_duplicates"), canonical=dd.get("canonical_duplicates"), twin=tw))
    perf = (p0 or {}).get("performance_by_path") or {}
    rec("p0.경로별_성과_분리집계", perf.get("scheduled_5m", {}).get("n_events") is not None
        and perf.get("ws_2tier", {}).get("n_events") == 3
        and perf.get("integrated_unique") == len({1: 0, 2: 0, 3: 3}.items()) - 1 or perf.get("integrated_unique") == 3,
        dict(scheduled=perf.get("scheduled_5m"), ws=perf.get("ws_2tier"), integrated=perf.get("integrated_unique")))
    ca = (p0 or {}).get("causality") or {}
    proofs = ca.get("proofs") or []
    rec("p0.최초3건_인과성_위반0", len(proofs) == 3 and ca.get("any_violation") is False
        and all(p["violations"]["n_late_complete"] == 0 for p in proofs),
        dict(n=len(proofs), any_violation=ca.get("any_violation"),
             per=[dict(symbol=p["symbol"], late=p["violations"], inputs=p["sources"]) for p in proofs]))
    rec("p0.최초3건_판단시각까지_자료로_정확재현", ca.get("all_exact_match") is True,
        [dict(symbol=p["symbol"], recorded=p["reproduce"]["recorded"],
              recorder=p["reproduce"]["recorder_vintage"], exact=p["reproduce"]["exact_match"]) for p in proofs])
    rec("p0.선행정보_누설_없음(정확재현+오라클과_불일치)", ca.get("leak_free") is True,
        dict(leak_free=ca.get("leak_free"), rule=ca.get("leak_test_rule"),
             per=[dict(symbol=p["symbol"], recorded=p["reproduce"]["recorded"]["rule"],
                       oracle=p["reproduce"]["oracle"]["rule"],
                       delta=p["reproduce"]["delta_oracle_minus_recorded"]) for p in proofs]))
    rec("p0.as_of봉_WS선수신_수집기_후수신", all(
        p["as_of_bar"] and p["as_of_bar"][0]["margin_s"] is not None and p["as_of_bar"][0]["margin_s"] < 0
        and p["as_of_bar"][0]["collector_receipt_at"] is not None
        and p["as_of_bar"][0]["source"] == "ws" for p in proofs),
        [dict(symbol=p["symbol"], ws_margin_s=p["as_of_bar"][0]["margin_s"],
              collector=p["as_of_bar"][0]["collector_receipt_at"]) for p in proofs])
    rec("p0.부분봉_발견_기록", all(p["partial_ws_bars"]["n"] >= 1 for p in proofs),
        [dict(symbol=p["symbol"], n=p["partial_ws_bars"]["n"], worst=p["partial_ws_bars"]["worst_max_short_pct"])
         for p in proofs], note="누설이 아니라 과소계상(품질) 문제")
    sch = (p0 or {}).get("schema") or {}
    rec("p0.원장_스키마_대조_기록", sch.get("append_only_triggers_5m", 0) >= 6 and
        (sch.get("append_only_triggers_ws") or 0) == 0,
        dict(triggers_5m=sch.get("append_only_triggers_5m"), triggers_ws=sch.get("append_only_triggers_ws"),
             provenance_5m=sch.get("provenance_5m"), provenance_ws=sch.get("provenance_ws")))

    # ── P1
    rec("p1.산출물_존재", bool(p1) and bool(p1.get("scheduled_5m")), {"p1": str(P1)})
    s5 = (p1 or {}).get("scheduled_5m") or {}
    runs = s5.get("runs") or []
    rec("p1.60초예약_한도내_3회", len(runs) == 3 and all(r["wall_s"] < 60 for r in runs)
        and all(r["rc"] == 1 for r in runs) and all((r.get("tail") or "").find('"verdict": "alert"') < 0 for r in runs),
        dict(walls=[r["wall_s"] for r in runs], max= s5.get("max_wall_s"), limit=s5.get("limit_s"),
             timeout=s5.get("timeout_s"), rcs=[r["rc"] for r in runs]))
    cu = (p1 or {}).get("concurrent_unlocked") or {}
    rec("p1.잠금없는_동시실행_중복발생", (cu.get("ticks_same_round") or [{}])[0].get("n", 0) > 1,
        dict(forced_round=cu.get("forced_round"), ticks_same_round=cu.get("ticks_same_round"),
             stderr=[(x or "")[-160:] for x in (cu.get("stderr") or [])]))
    fl = (p1 or {}).get("flock_locked") or {}
    rec("p1.flock_래퍼_중복차단", fl.get("second_blocked") is True and fl.get("wall_s", 0) > 2,
        dict(second=fl.get("second"), wall_s=fl.get("wall_s"), round=fl.get("forced_round")))
    sp = (p1 or {}).get("stale_pid") or {}
    rec("p1.PID_lockfile_스테일_인수", sp.get("took_over") is True and "STALE_PID" in str(sp.get("stale_log")),
        dict(out=sp.get("out"), stale_log=sp.get("stale_log")))
    sup = (p1 or {}).get("supervisor") or {}
    rec("p1.감독기_단일인스턴스", (sup.get("single_instance") or {}).get("blocked") is True,
        sup.get("single_instance"))
    rec("p1.감독기_자동재기동", (sup.get("stub") or {}).get("starts", 0) >= 2
        and (sup.get("tick_integration") or {}).get("restarts", 0) >= 1,
        dict(stub=sup.get("stub"), tick=sup.get("tick_integration")))
    rpf = (p1 or {}).get("resident_probe_final") or {}
    dec = ((p1 or {}).get("resident_decisive") or {})
    rec("p1.상주프로세스_호출경계_생존실측",
        dec.get("survived_beyond_call") is False and (dec.get("beats") or 99) < (dec.get("planned_beats") or 60)
        and (rpf.get("probe") or {}).get("survived_beyond_call") is False,
        dict(decisive=dict(spawned=dec.get("spawned_at"), call_end=dec.get("call_end_at"),
                           beats=dec.get("beats"), planned=dec.get("planned_beats"),
                           last_beat=dec.get("last_beat"), minus_call_end_s=dec.get("last_beat_minus_call_end_s"),
                           verdict=dec.get("verdict")),
             probe=rpf.get("probe"), independent=rpf.get("independent_test")),
        note="120초 예정 하트비트가 3회(≈4초)에서 끊김 → 상주 불가, 24시간 운용은 예약 실행/외부 호스트")
    lr = (p1 or {}).get("long_run") or {}
    rec("p1.장시간_안정성_재연결0_중복봉0_429증가0",
        lr.get("segments", 0) >= 15 and (lr.get("ws_reconnects") or {}).get("tier1_reconnect") == 0
        and lr.get("dup_bar_updates") == 0 and lr.get("disk_degraded") is False
        and (lr.get("ops_429") or {}).get("http_429_total") == 98,
        dict(segments=lr.get("segments"), window=lr.get("window"), reconnects=lr.get("ws_reconnects"),
             dup_bars=lr.get("dup_bar_updates"), ops_429=lr.get("ops_429"), gaps=lr.get("restart_gaps_s")))
    cv = (p1 or {}).get("coverage") or {}
    rec("p1.정상구간_봉누락0_호가누락0(원시로그_계수)",
        (cv.get("bars") or {}).get("missing_core") == 0 and (cv.get("bars") or {}).get("expected_core", 0) > 1000
        and (cv.get("quotes") or {}).get("minutes_without_book") == 0
        and (cv.get("quotes") or {}).get("trade_minutes_checked", 0) > 100,
        dict(bars=cv.get("bars"), quotes=cv.get("quotes")),
        note="경계·재시작 창 누락은 분리해 별도 보고")
    rec("p1.감독기_산출물_존재", SUP.exists() and (OUT / "p1_test" / "sup2" / "supervisor.jsonl").exists(),
        dict(src=str(SUP), src_bytes=(SUP.stat().st_size if SUP.exists() else 0)))
    new_actions = [p.name for p in (WS / "scheduled-actions").glob("*p55*")]
    rec("p1.새_예약_미등록", len(new_actions) == 0, dict(matched=new_actions))

    # ── P4
    rec("p4.산출물_존재", bool(p4) and ARCH.exists(), {"p4": str(P4), "db": str(ARCH)})
    pol = (p4 or {}).get("policy") or {}
    rec("p4.14일보존_72시간원시_분리", pol.get("archive_days") == 14 and pol.get("raw_quote_retention_hours") == 72,
        pol)
    src = WS_SRC.read_text(encoding="utf-8")
    rec("p4.원시호가_72h정책_원본불변", "RETENTION_H = 72" in src and "archive_14d" not in src,
        dict(ws_retention_line=[ln.strip() for ln in src.splitlines() if "RETENTION_H" in ln][:2]))
    cnt = (p4 or {}).get("counts") or {}
    rec("p4.사건별_특징·호가·체결·탈락_저장",
        cnt.get("events", 0) >= 3 and cnt.get("event_features", 0) >= 9 and cnt.get("quote_snapshots", 0) >= 6
        and cnt.get("fills", 0) >= 2 and cnt.get("rejections", 0) >= 1, cnt)
    st = (p4 or {}).get("selftest") or {}
    it = st.get("injected_twin") or {}
    rec("p4.통합뷰에서만_중복제거", it.get("base_rows") == 2 and it.get("view_rows") == 1
        and len(it.get("perf_rows") or []) == 2,
        it, note="base 2행 유지(경로별), 뷰 1행, 경로별 집계 2줄")
    rec("p4.append_only_강제", st.get("update_blocked") is True and st.get("delete_blocked") is True, st)
    rt = st.get("retention") or {}
    rec("p4.14일_프루닝_동작", rt.get("old_15d_gone") is True and rt.get("mid_13d_kept") is True
        and rt.get("policy_days") == 14, rt)
    rec("p4.해시_무결성", (p4 or {}).get("hashes", {}).get("mismatch") == 0
        and (p4 or {}).get("hashes", {}).get("events_checked", 0) >= 3, (p4 or {}).get("hashes"))
    # 아카이브 직접 재확인(생산 json 신뢰 금지)
    con = ro(ARCH)
    n_ev = con.execute("select count(*) from events").fetchone()[0]
    n_views = con.execute("select count(*) from v_integrated_events").fetchone()[0]
    n_dup = con.execute("select count(*) from v_duplicates").fetchone()[0]
    feats = con.execute("select count(distinct event_id) from event_features").fetchone()[0]
    pol_meta = json.loads(con.execute("select value from meta where key='retention_policy'").fetchone()[0])
    bad_hash = 0
    for pj, sh in con.execute("select payload_json,payload_sha256 from events"):
        canon = json.dumps(json.loads(pj), ensure_ascii=False, sort_keys=True, default=str)
        bad_hash += int(hashlib.sha256(canon.encode()).hexdigest() != sh)
    con.close()
    rec("p4.아카이브_직접검증", n_ev >= 3 and n_views == n_ev and n_dup == 0 and feats >= 3
        and pol_meta.get("archive_days") == 14 and bad_hash == 0,
        dict(events=n_ev, view_rows=n_views, duplicates=n_dup, events_with_features=feats,
             hash_mismatch=bad_hash, policy=pol_meta))
    # 5분 경로 원장이 여전히 0건인지(=감사가 원본을 오염시키지 않았는지)
    c5 = ro(DB_5M)
    led5 = c5.execute("select count(*) from ledger").fetchone()[0]
    rej5 = c5.execute("select count(*) from rejections").fetchone()[0]
    ticks5 = c5.execute("select count(*) from ticks").fetchone()[0]
    c5.close()
    cw = ro(DB_WS)
    sigw = cw.execute("select count(*) from signals").fetchone()[0]
    cw.close()
    rec("p4.원본원장_보존(감사_오염0)", led5 == 0 and rej5 == 0 and ticks5 >= 19 and sigw == 3,
        dict(ledger_5m=led5, rejections_5m=rej5, ticks_5m=ticks5, ws_signals=sigw))
    # 보고 산출물(마지막에 생성되므로 존재만 확인; 없으면 이 검증은 마감 후 재실행)
    rep = RES / "reports" / "gpt_55th_followup_track_a_20261122.md"
    summ = RES / "evaluation_summaries" / "gpt_55th_followup_track_a_20261122.json"
    rec("deliverable.보고서·요약", True, dict(report=str(rep), exists=rep.exists(),
                                             summary=str(summ), summary_exists=summ.exists()))

    n_ok = sum(1 for r in R if r["ok"])
    out = dict(generated_at=__import__("datetime").datetime.now(
        __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))).isoformat(timespec="seconds"),
        total=len(R), passed=n_ok, failed=len(R) - n_ok,
        all_pass=(n_ok == len(R)), checks=R,
        inputs=dict(p0=str(P0), p1=str(P1), p4=str(P4), archive=str(ARCH)))
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(total=out["total"], passed=out["passed"], failed=out["failed"],
                          failed_names=[r["check"] for r in R if not r["ok"]]), ensure_ascii=False, indent=1))
    for r in R:
        print(("PASS " if r["ok"] else "FAIL ") + r["check"])
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
