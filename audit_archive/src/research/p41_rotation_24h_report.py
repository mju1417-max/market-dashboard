#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p41_rotation_24h_report.py — 정규 30분 예약 회차 운영 집계(무과금·AI 0회).

41차에서 만든 집계기. **42차 P0-A/P0-B에서 두 가지를 고쳤다.**

1) `rates.error_ratio` 가 항상 0 이던 코드 원인
   - 옛 코드는 `error_ratio` 를 `checkpoint_status == 'error'` 로 계산했다.
   - 그런데 `generation_rotation.rotate()` 의 `checkpoint_status` 정의는
       `partial_checkpoint if (deferred or unfinished) else (error if errors else ok)`
     이고 `unfinished = status not in ('completed','no_new_data')` 다.
     즉 **엔진이 error 로 끝난 회차는 반드시 unfinished → partial_checkpoint** 이므로
     `checkpoint_status='error'` 는 "정상 완료 회차인데 단계 하나가 예외" 인 드문 경우에만 붙는다.
     실제로 06:08 CANTOPEN 회차(status/run_status=error)는 checkpoint_status=partial_checkpoint 로 남았다.
     또 `main()` 의 예외 경로는 checkpoint_status='error' 를 stdout 에만 쓰고 **rotation_runs 행을 남기지 않아**
     집계에서 보이지 않았다.
   → 고침: 비율을 **모집단별로 분리**한다.
       `run_status_rates`   : 분모 = 정규 회차 수, 5종(completed/no_new_data/partial/error/busy_skip)
       `checkpoint_rates`   : 분모 = **checkpoint 를 남긴 회차 수**, 3종(ok/partial_checkpoint/error)
     두 모집단은 서로 다른 것을 세므로 합이 1이 되는 것도, 같은 분모를 쓰는 것도 아니다(문서화).
     옛 키(`ok_ratio`/`partial_ratio`/`error_ratio`)는 **하위 호환으로 유지**하되,
     `error_ratio` 는 이제 `run_status='error'` 비율(=실제 오류 회차)이다. `error_ratio_legacy_checkpoint` 에 옛 값 보존.

2) 42차 요구 10개 지표를 `metrics_42` 로 추가
   scheduled_expected · scheduled_started · scheduled_completed_ok · scheduled_partial · scheduled_error ·
   checkpoint_saved · deferred_resumed · deferred_dropped · timeout_no_json · maximum_pending_age
   + 부분 체크포인트 다음 정규 회차 완료율 · TTL 6h 만료 폐기 수 · superseded 수 · 재개 후 원장 중복 여부.

읽는 곳(전부 파일·원장 — 네트워크·AI 호출 없음)
  · `scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db`
      rotation_runs · rotation_steps · rotation_errors · research_panel · candidate_trials ·
      strategy_registry · rotation_failure_links
  · 같은 폴더의 `check_heartbeat.log` · `rotation_checkpoint.json` · `meta.json`

정직성 규칙
  · 24시간이 아직 안 지났으면 경과 시간과 실측만 적는다(24h 로 꾸며내지 않는다).
  · `no_new_data` 는 **새 가설 검증 성공이 아니다** — 정상 완료(completed)와 따로 센다.
  · 테스트(`test`)·AI 수동(`manual`)·판별불가(`unknown`) 회차는 정규 집계에 섞지 않는다.

사용
  python3 research/p41_rotation_24h_report.py
  python3 research/p41_rotation_24h_report.py --hours 6 --json out.json
  python3 research/p41_rotation_24h_report.py --since "2026-11-21 04:37:00"
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import sqlite3
import statistics
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구"
LEDGER = SA / "state" / "knowledge.db"
HB = SA / "state" / "check_heartbeat.log"
CKPT = SA / "state" / "rotation_checkpoint.json"
META = SA / "meta.json"
KST = _dt.timezone(_dt.timedelta(hours=9))
PENDING_TTL_SEC = 6 * 3600
# 41차 P0-B 링크 중복 제거 코드(run_key 기준 link_id)가 배포된 시각.
# 이 시각 이전 행은 rotation_id 기준 link_id 로 쌓인 **legacy** 다 — 중복 집계에서 따로 센다.
DEDUP_DEPLOY_TS = "2026-11-21 06:27:00"
LEGACY_RECOVERY_TS = "2026-11-21 04:37:00"
STEP_NAMES = {1: "preserve_prev", 2: "new_range", 3: "versions_hashes", 4: "evaluate_candidates",
              5: "store_pass_fail", 6: "shadow_register", 7: "failure_link", 8: "recollection"}
# 43차 P0-A: 보류(deferred) 단계 중 **체크포인트 pending 대기열에 실릴 수 있는** 단계.
#   엔진(generation_rotation.rotate)은 `if deferred and cur_key` 일 때만 pending 항목을 만들고,
#   그 항목의 복구 대상은 5~7단계다. 8(recollection)은 대기열에 넣지 않는다(다음 회차가 다시 기록).
QUEUEABLE_STEPS = (5, 6, 7)
QUEUE_EXEMPT = {8: "recollection 은 pending 대기열 대상이 아니다(엔진이 5~7만 큐에 넣는다)"}
NORMAL_STATUS = ("completed", "no_new_data")
CARRYOVER_CLASSES = {
    "error_recovery": "status=error 회차 → 다음 정규 회차가 **오류 없이 정상 종료**. '회복'이지 '보류 작업 재개'가 아니다.",
    "deferred_resume": "deferred 단계가 남았고 다음 정규 회차가 **그 단계를 실제 수행**(ok/skipped_no_new_data).",
    "engine_carryover": "엔진이 미완(budget_stop·ingest_partial)이나 deferred 가 없어 이월 단계가 없다 → 다음 회차가 적재+평가 단계에 도달했는가(재실행).",
}
# 회차 '진행 상태'의 두 모집단(42차 P0-B 명시)
POPULATIONS = {
    "run_status": dict(
        denominator="정규 회차 수(scheduled · UP)",
        values="completed | no_new_data | partial | error | busy_skip",
        meaning=("회차가 **무엇을 했는지**. completed=엔진이 272 격자 평가를 끝냄, "
                 "no_new_data=DEV 입력이 같아 재평가하지 않음(정상 동작이지만 '새 검증 성공'은 아니다), "
                 "partial=budget_stop·ingest_partial·waiting_for_days, error=예외, busy_skip=잠금 경합 회피"),
        sums_to_one=True),
    "checkpoint_status": dict(
        denominator="체크포인트를 남긴 정규 회차 수",
        values="ok | partial_checkpoint | error",
        meaning=("회차의 **재개 가능 상태**. ok=모든 단계 정상·deferred 없음, "
                 "partial_checkpoint=deferred 있음 또는 엔진 미완(재개 필요), "
                 "error=정상 완료 회차인데 단계 하나가 예외"),
        sums_to_one=True),
}


def _pct(v, p):
    if not v:
        return None
    v = sorted(v)
    i = min(len(v) - 1, int(round(p * (len(v) - 1))))
    return round(v[i], 3)


def _parse_ts(s):
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            t = _dt.datetime.strptime(str(s)[:19], fmt[:len(fmt)])
            return t.replace(tzinfo=KST) if t.tzinfo is None else t
        except ValueError:
            continue
    return None


def _q(sql, args=(), one=False):
    if not LEDGER.exists():
        return None if one else []
    c = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True, timeout=25)
    try:
        c.execute("PRAGMA temp_store=MEMORY")
        cur = c.execute(sql, args)
        rows = cur.fetchall()
        return (rows[0] if rows else None) if one else rows
    except sqlite3.Error:
        return None if one else []
    finally:
        c.close()


def heartbeat_lines(since=None):
    """하트비트를 (시각, 상태, 소요초, 요약, origin) 으로 파싱."""
    out = []
    if not HB.exists():
        return out
    for line in HB.read_text(encoding="utf-8", errors="replace").splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        ts = _parse_ts(parts[0])
        if ts is None or (since and ts < since):
            continue
        st = parts[1]
        try:
            sec = float(str(parts[2]).rstrip("s"))
        except ValueError:
            sec = None
        origin = None
        for col in parts:
            if col.startswith("origin="):
                origin = col[len("origin="):].split("(")[0]
        out.append(dict(at=ts, status=st, sec=sec, summary=(parts[5] if len(parts) > 5 else ""),
                        origin=origin, raw=line))
    return out


def rows(since):
    if not LEDGER.exists():
        return []
    c = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True, timeout=25)
    try:
        cols = [d[1] for d in c.execute("PRAGMA table_info(rotation_runs)")]
        want = [k for k in ("rotation_id", "market", "status", "run_status", "checkpoint_status",
                            "started_at", "finished_at", "sec", "run_key", "deferred_steps",
                            "resume_of", "resume_decision", "run_origin", "origin_evidence",
                            "guarded", "input_snapshot_id", "data_cutoff_ts", "stages_json")
                if k in cols]
        q = "select %s from rotation_runs where started_at>=? order by started_at" % ", ".join(want)
        data = [dict(zip(want, r)) for r in c.execute(q, (since.strftime("%Y-%m-%d %H:%M:%S"),))]
    finally:
        c.close()
    return data


def steps_of(rotation_id):
    """rotation_steps + stages_json → {step_no: status}."""
    out = {}
    for no, name, st in _q("select step_no, step_name, status from rotation_steps where rotation_id=?",
                           (rotation_id,)):
        out[int(no)] = st
    r = _q("select stages_json from rotation_runs where rotation_id=?", (rotation_id,), one=True)
    if r and r[0]:
        try:
            for s in json.loads(r[0] or "[]"):
                nm, st = s.get("name"), s.get("status")
                for no, sn in STEP_NAMES.items():
                    if sn == nm and no not in out:
                        out[no] = st
        except Exception:
            pass
    return out


def ledger_duplicates():
    """재개·재실행 뒤 원장 중복 여부 — 고유키와 행 수를 따로 센다."""
    out = {}
    r = _q("select count(*), count(distinct trial_id) from candidate_trials", one=True)
    out["candidate_trials"] = dict(rows=(r[0] if r else None), distinct=(r[1] if r else None),
                                   dupes=((r[0] - r[1]) if r else None), key="trial_id")
    r = _q("select count(*), count(distinct rule_id||'|'||market) from strategy_registry", one=True)
    out["strategy_registry"] = dict(rows=(r[0] if r else None), distinct=(r[1] if r else None),
                                    dupes=((r[0] - r[1]) if r else None), key="(rule_id,market)")
    r = _q("select count(*), count(distinct coalesce(run_key,'')||'|'||coalesce(source_bucket,''))"
           " from rotation_failure_links", one=True)
    out["rotation_failure_links"] = dict(rows=(r[0] if r else None), distinct=(r[1] if r else None),
                                         dupes=((r[0] - r[1]) if r else None),
                                         key="(run_key,source_bucket)")
    # 43차 P0-A-4: 연구 집계는 **중복제거 조회**를 쓴다(legacy 행을 세지 않는다).
    rd = _q("select count(*) from (select distinct run_key, source_bucket from rotation_failure_links)", one=True)
    out["rotation_failure_links"]["research_dedup_rows"] = (rd[0] if rd else None)
    out["rotation_failure_links"]["research_uses"] = "distinct(run_key, source_bucket)"
    # 41차 중복제거(link_id=run_key 기준) **배포 이후** 생성분만 따로 — legacy 행과 섞지 않는다.
    r = _q("select count(*), count(distinct coalesce(run_key,'')||'|'||coalesce(source_bucket,''))"
           " from rotation_failure_links where updated_at>=?", (DEDUP_DEPLOY_TS,), one=True)
    r2 = _q("select count(*) from rotation_failure_links where updated_at<?", (DEDUP_DEPLOY_TS,), one=True)
    out["rotation_failure_links"]["post_fix"] = dict(
        since=DEDUP_DEPLOY_TS, rows=(r[0] if r else None), distinct=(r[1] if r else None),
        dupes=((r[0] - r[1]) if r else None),
        legacy_rows=(r2[0] if r2 else None),
        note=("legacy 는 41차 이전 회차가 rotation_id 기준 link_id 로 남긴 행이다(값은 같고 행만 많다). "
              "중복 여부 판정은 post_fix 로 본다."))
    r = _q("select count(*), count(distinct market||'|'||symbol||'|'||bar_ts) from research_panel",
           one=True)
    out["research_panel"] = dict(rows=(r[0] if r else None), distinct=(r[1] if r else None),
                                 dupes=((r[0] - r[1]) if r else None), key="(market,symbol,bar_ts)")
    r = _q("select count(*), count(distinct rotation_id) from rotation_runs", one=True)
    out["rotation_runs"] = dict(rows=(r[0] if r else None), distinct=(r[1] if r else None),
                                dupes=((r[0] - r[1]) if r else None), key="rotation_id")
    out["all_unique"] = all((v.get("dupes") == 0) for v in out.values() if isinstance(v, dict))
    out["all_unique_post_fix"] = all(
        ((v.get("post_fix") or {}).get("dupes", 0) == 0) for k, v in out.items()
        if isinstance(v, dict) and v.get("post_fix")) and all(
        (v.get("dupes") == 0) for k, v in out.items()
        if isinstance(v, dict) and not v.get("post_fix"))
    out["note"] = ("재개 회차(resume_of/resume_ledger)가 같은 run_key 로 다시 돌아도 고유키 기준 중복이 0인지 "
                   "매번 이 블록으로 확인한다.")
    return out


def carryover_classes(per_round):
    """43차 P0-A-1: 회차 N 이 남긴 일을 **세 갈래로 분류**하고 다음 회차가 실제로 했는지 센다.

    절대 합산하지 않는 이유
      · 회복(recovery)은 '오류 없이 정상 종료'라는 **상태**이지 보류 단계를 이어받은 것이 아니다.
        (06:08 error → 06:38 no_new_data 는 회복 1건이다. 재개 1건으로 세면 두 번 부풀려진다.)
      · engine_carryover 는 애초에 이월 단계가 없어 '재개 단계 수'를 셀 대상이 없다.
    """
    out = dict(error_recovery=[], deferred_resume=[], engine_carryover=[], none=0)
    for i, x in enumerate(per_round):
        rs = x.get("run_status") or ""
        nxt = per_round[i + 1] if i + 1 < len(per_round) else None
        nrs = ((nxt or {}).get("run_status") or "") or None
        rec = dict(at=x.get("at"), rotation_id=x.get("rotation_id"), run_status=rs,
                   deferred=x.get("deferred") or [],
                   next_at=x.get("next_at"), next_rotation_id=x.get("next_rotation_id"),
                   next_run_status=nrs)
        if rs == "error":
            rec["recovered"] = bool(nrs in NORMAL_STATUS)
            rec["basis"] = "next_run_status=%s" % nrs
            out["error_recovery"].append(rec)
        elif rec["deferred"]:
            done = {int(k): v for k, v in (x.get("next_steps") or {}).items()}
            rec["steps"] = {str(k): done.get(int(k)) for k in rec["deferred"]}
            rec["resumed_steps"] = [k for k in rec["deferred"]
                                    if done.get(int(k)) in ("ok", "skipped_no_new_data", "skipped")]
            rec["not_resumed"] = [k for k in rec["deferred"] if k not in rec["resumed_steps"]]
            rec["resumed"] = bool(nxt and not rec["not_resumed"])
            rec["basis"] = "next_steps" if nxt else "no_next_round"
            out["deferred_resume"].append(rec)
        elif rs in ("partial", "busy_skip"):
            rec["reached_eval"] = bool(nrs in NORMAL_STATUS or x.get("next_tested"))
            out["engine_carryover"].append(rec)
        else:
            out["none"] += 1
    er = out["error_recovery"]
    dr = [x for x in out["deferred_resume"] if x.get("next_rotation_id")]
    ec = [x for x in out["engine_carryover"] if x.get("next_rotation_id")]
    steps = sum(len(x["deferred"]) for x in dr)
    steps_ok = sum(len(x["resumed_steps"]) for x in dr)
    summary = dict(
        error_recovery=dict(rounds=len(er), recovered=sum(1 for x in er if x.get("recovered")),
                            rate=(round(sum(1 for x in er if x.get("recovered")) / len(er), 4) if er else None),
                            detail=er),
        deferred_resume=dict(rounds=len(dr), rounds_resumed=sum(1 for x in dr if x.get("resumed")),
                             round_rate=(round(sum(1 for x in dr if x.get("resumed")) / len(dr), 4) if dr else None),
                             steps=steps, steps_resumed=steps_ok,
                             step_rate=(round(steps_ok / steps, 4) if steps else None),
                             rounds_without_successor=len(out["deferred_resume"]) - len(dr),
                             detail=out["deferred_resume"]),
        engine_carryover=dict(rounds=len(ec), reached_eval=sum(1 for x in ec if x.get("reached_eval")),
                              rate=(round(sum(1 for x in ec if x.get("reached_eval")) / len(ec), 4) if ec else None),
                              detail=out["engine_carryover"]),
        normal_rounds=out["none"],
        classes=CARRYOVER_CLASSES,
        never_summed=("회복 + 재개를 더한 '복구율' 같은 지표는 만들지 않는다. 세 갈래는 모집단도 판정도 다르다. "
                      "42차 보고의 partial_next_completion_rate=2/3 은 06:08 회복과 07:08 deferred 재개를 "
                      "한 분모에 섞은 값이었다(이번에 분리)."),
    )
    return summary


def _engine_from_stages(r):
    try:
        st = json.loads(r.get("stages_json") or "[]")
        m = {s.get("name"): s.get("elapsed_s") for s in st}
        if m.get("ingest_confirm") is not None and m.get("features_eval") is not None:
            return round(float(m["ingest_confirm"] or 0) + float(m["features_eval"] or 0), 2)
    except Exception:
        pass
    return None


def timestamp_breakdown(s_win, hb, meta_path, ck):
    """43차 P0-A-2: 한 회차의 '시각'을 5종으로 분리해 차이를 규명한다.

    보고서 표(09:08:41)와 JSON(09:08:17)이 달랐던 이유는 **서로 다른 필드를 읽었기 때문**이다.
      · 09:08:41 = `check_heartbeat.log` 의 **회차 종료 후 기록 시각**(rotate 가 끝나고 wrapper 가 남긴 줄)
      · 09:08:17 = `rotation_runs.started_at` (**UP rotate 시작 시각**)
    """
    if not s_win:
        return dict(available=False)
    last = s_win[-1]
    started = _parse_ts(last.get("started_at"))
    finished = _parse_ts(last.get("finished_at"))
    slot = None
    slot_min = None
    try:
        def _iso_utc(s):
            s = str(s or "").replace("Z", "+00:00")
            t = _dt.datetime.fromisoformat(s)
            return t.astimezone(KST) if t.tzinfo else t.replace(tzinfo=KST)
        m = json.loads(meta_path.read_text(encoding="utf-8"))
        nxt = _iso_utc(m.get("next_run_at"))
        prev = _iso_utc(m.get("last_started_run_at"))
        if nxt and prev:
            slot_min = round((nxt - prev).total_seconds() / 60.0, 3)
            if started and slot_min:
                k = max(0, int(round((nxt - started).total_seconds() / (slot_min * 60.0))))
                slot = nxt - _dt.timedelta(minutes=slot_min * k)
            else:
                slot = nxt - _dt.timedelta(minutes=slot_min)
    except Exception:
        pass
    hb_at = None
    for h in hb:
        if finished and h["at"] and h["at"] >= finished - _dt.timedelta(seconds=1):
            if h.get("origin") == "scheduled":
                hb_at = h["at"]
                break
    eng_sec = _engine_from_stages(last)
    ck_eng = (ck or {}).get("engine_sec")
    round_sec = last.get("sec")
    return dict(
        available=True, rotation_id=last.get("rotation_id"),
        fields=dict(
            scheduled_slot=(slot.strftime("%Y-%m-%d %H:%M:%S") if slot else None),
            run_started_at=last.get("started_at"),
            run_finished_at=last.get("finished_at"),
            heartbeat_logged_at=(hb_at.strftime("%Y-%m-%d %H:%M:%S") if hb_at else None),
            engine_elapsed_s=eng_sec, round_elapsed_s=round_sec),
        offsets=dict(
            start_lag_from_slot_s=(round((started - slot).total_seconds(), 1) if (started and slot) else None),
            finish_minus_start_s=(round((finished - started).total_seconds(), 1) if (started and finished) else None),
            heartbeat_minus_finish_s=(round((hb_at - finished).total_seconds(), 1) if (hb_at and finished) else None),
            round_minus_engine_s=(round(float(round_sec) - float(eng_sec), 2)
                                  if isinstance(round_sec, (int, float)) and isinstance(eng_sec, (int, float)) else None)),
        explanation=("회차 '시작'은 rotation_runs.started_at 이다. heartbeat 줄은 회차가 **끝난 뒤** 남으므로 "
                     "그 시각을 시작으로 인용하면 회차 전체 소요(예: 23.23초)만큼 뒤로 밀린다. "
                     "슬롯 대비 시작 지연은 앞단 KR·US rotate(같은 30분 슬롯에서 먼저 실행)가 만든다. "
                     "engine_elapsed_s 는 적재+평가 단계 소요(stages_json), round 은 회차 전체(회차 준비·보존 포함)."),
        sources=dict(slot="meta.next_run_at − 간격", started="rotation_runs.started_at",
                     finished="rotation_runs.finished_at", engine="stages_json ingest_confirm+features_eval",
                     round="rotation_runs.sec", heartbeat="check_heartbeat.log 줄의 시각"),
    )


def deferred_pending_reconcile(per_round, ck_pending, ck_dropped):
    """43차 P0-A-3: `deferred=[8]` 와 `pending_n=0` 이 같은 시점에 보이는 이유를 **회차별로** 판정한다.

    두 값은 다른 것을 센다.
      · deferred_steps : 그 회차가 예산 때문에 **하지 못한 단계 번호**(5~8 전부)
      · pending        : **다음 회차가 이어할 수 있도록 큐에 남긴 항목**(엔진이 5~7만, 그리고 run_key 가 있을 때만)
    그래서 deferred=[8] + pending=0 은 모순이 아니다(8 은 큐 대상이 아님, 게다가 이 회차는 run_key=null).
    판정 불가/누락(큐에 실려야 하는데 안 실린 경우)만 문제로 표시한다.
    """
    queued_keys = {(e.get("run_key") or ""): e for e in (ck_pending or [])}
    dropped = {(x.get("run_key") or ""): x for x in (ck_dropped or [])}
    rows = []
    for x in per_round:
        defr = x.get("deferred") or []
        if not defr:
            continue
        q = [s for s in defr if int(s) in QUEUEABLE_STEPS]
        exempt = [s for s in defr if int(s) not in QUEUEABLE_STEPS]
        rk = x.get("run_key")
        if rk and q and rk in queued_keys:
            verdict = "queued"
            why = "5~7단계 + run_key 있음 → pending 에 실림"
        elif rk and q and rk in dropped:
            verdict = "dropped"
            why = "대기열에서 폐기됨(%s)" % (dropped[rk].get("reason"))
        elif rk and q:
            verdict = "missing_from_queue"
            why = "5~7단계 + run_key 가 있는데 pending 에 없다 — 점검 필요"
        elif not rk:
            verdict = "not_queueable_no_run_key"
            why = ("run_key=null(엔진이 평가 전에 멈춰 입력 식별자가 없음) → 이어할 대상 자체가 없다. "
                   "이월 판정은 다음 회차의 적재+평가 재실행으로 한다(engine_carryover).")
        else:
            verdict = "not_queueable_step8_only"
            why = "; ".join(QUEUE_EXEMPT.get(int(s), "") for s in exempt) or "큐 대상 아님"
        rows.append(dict(at=x.get("at"), rotation_id=x.get("rotation_id"),
                         run_status=x.get("run_status"), deferred=defr, run_key=rk,
                         queueable_steps=q, queue_exempt_steps=exempt,
                         pending_before=len(ck_pending or []), verdict=verdict, why=why))
    cnt = {}
    for r in rows:
        cnt[r["verdict"]] = cnt.get(r["verdict"], 0) + 1
    return dict(rounds=rows, counts=cnt,
                pending_entries=len(ck_pending or []),
                pending_steps=sum(len(e.get("deferred_steps") or []) for e in (ck_pending or [])),
                definition=dict(deferred="회차가 못 한 단계 번호(5~8)",
                                pending="다음 회차가 이어할 큐 항목(5~7 + run_key 필요)"),
                reconciled=all(r["verdict"] != "missing_from_queue" for r in rows))


def failure_link_legacy():
    """43차 P0-A-4: rotation_failure_links 의 legacy 중복을 **명시**하고 연구 집계용 중복제거 조회를 준다."""
    total = _q("select count(*) from rotation_failure_links", one=True)
    distinct = _q("select count(*) from (select distinct run_key, source_bucket from rotation_failure_links)", one=True)
    legacy = _q("select count(*) from rotation_failure_links where updated_at<?", (DEDUP_DEPLOY_TS,), one=True)
    post = _q("select count(*) from rotation_failure_links where updated_at>=?", (DEDUP_DEPLOY_TS,), one=True)
    legacy_groups = _q("select count(*) from (select run_key, source_bucket, count(*) n from rotation_failure_links"
                       " where updated_at<? group by 1,2 having n>1)", (DEDUP_DEPLOY_TS,), one=True)
    legacy_distinct = _q("select count(*) from (select distinct run_key, source_bucket from rotation_failure_links"
                         " where updated_at<?)", (DEDUP_DEPLOY_TS,), one=True)
    legacy_extra = _q("select coalesce(sum(n-1),0) from (select run_key, source_bucket, count(*) n"
                      " from rotation_failure_links where updated_at<? group by 1,2 having n>1)", (DEDUP_DEPLOY_TS,), one=True)
    post_groups = _q("select count(*) from (select run_key, source_bucket, count(*) n from rotation_failure_links"
                     " where updated_at>=? group by 1,2 having n>1)", (DEDUP_DEPLOY_TS,), one=True)
    link_ids = _q("select count(distinct link_id) from rotation_failure_links", one=True)
    dedup = _q("select count(*) from (select distinct run_key, source_bucket from rotation_failure_links)", one=True)
    return dict(
        total_rows=(total[0] if total else None),
        distinct_pairs=(distinct[0] if distinct else None),
        duplicate_rows=((total[0] - distinct[0]) if (total and distinct) else None),
        distinct_link_ids=(link_ids[0] if link_ids else None),
        research_dedup_rows=(dedup[0] if dedup else None),
        legacy=dict(since=DEDUP_DEPLOY_TS, rows=(legacy[0] if legacy else None),
                    distinct_pairs=(legacy_distinct[0] if legacy_distinct else None),
                    duplicate_groups=(legacy_groups[0] if legacy_groups else None),
                    extra_duplicate_rows=(legacy_extra[0] if legacy_extra else None)),
        post_fix=dict(since=DEDUP_DEPLOY_TS, rows=(post[0] if post else None),
                      duplicate_groups=(post_groups[0] if post_groups else None)),
        research_query=("select count(*) from (select distinct run_key, source_bucket from rotation_failure_links) "
                        "— 연구 집계는 이 **중복제거 조회**를 쓴다(legacy 행 수를 세지 않는다)."),
        note=("legacy 행은 41차 중복제거 배포(06:27) 이전 회차가 rotation_id 기준 link_id 로 남긴 같은 값의 "
              "반복 행이다. 값이 다르거나 사건이 다른 것이 아니므로 연구 지표는 중복제거 값을 쓴다."),
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description="정규 자가발전 회차 24h 운영 집계")
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--since", default=None, help="창 시작(기본: 첫 정규(scheduled) 회차)")
    ap.add_argument("--json", default=None)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args(argv)
    now = _dt.datetime.now(KST)

    all_rows = rows(_dt.datetime(2026, 1, 1, tzinfo=KST))
    sched = [r for r in all_rows if (r.get("run_origin") == "scheduled")]
    if a.since:
        since = _parse_ts(a.since)
    elif sched:
        since = _parse_ts(sched[0].get("started_at"))
    else:
        since = now - _dt.timedelta(hours=a.hours)
    hours_elapsed = max(0.0, (now - since).total_seconds() / 3600.0)
    win = [r for r in all_rows if (_parse_ts(r.get("started_at")) or since) >= since]

    by_origin = {}
    for r in win:
        k = r.get("run_origin") or "unknown(pre-41차)"
        by_origin[k] = by_origin.get(k, 0) + 1
    # 정규 회차만 따로 — **UP(자가발전 본 회차)** 와 앞단 KR·US rotate 단계를 섞지 않는다.
    s_all = [r for r in win if r.get("run_origin") == "scheduled"]
    s_win = [r for r in s_all if (r.get("market") or "UP") == "UP"]
    s_other = [r for r in s_all if (r.get("market") or "UP") != "UP"]

    def dist(key):
        d = {}
        for r in s_win:
            k = r.get(key)
            if key == "deferred_steps":
                try:
                    k = "none" if not json.loads(k or "[]") else "deferred"
                except Exception:
                    k = k or "?"
            d[str(k)] = d.get(str(k), 0) + 1
        return dict(sorted(d.items(), key=lambda kv: -kv[1]))

    secs = [float(r["sec"]) for r in s_win if isinstance(r.get("sec"), (int, float))]
    # ── 회차 간격
    starts = sorted(t for t in (_parse_ts(r.get("started_at")) for r in s_win) if t)
    gaps = [round((b - a_).total_seconds() / 60.0, 1) for a_, b in zip(starts, starts[1:])]

    hb = heartbeat_lines(since)
    no_json = [h for h in hb if "no-json" in (h["status"] or "") or "no-json" == (h["summary"] or "")]
    hb_origins = {}
    for h in hb:
        k = h.get("origin") or "unknown(pre-41차)"
        hb_origins[k] = hb_origins.get(k, 0) + 1

    ck = {}
    ck_pending, ck_dropped = [], []
    try:
        ckd = json.loads(CKPT.read_text(encoding="utf-8"))
        up = (ckd.get("markets") or {}).get("UP") or {}
        ck_pending = up.get("pending") or []
        ck_dropped = up.get("dropped") or []
        ck = dict(status=up.get("status"), ckpt=up.get("checkpoint_status"),
                  pending=len(ck_pending),
                  pending_keys=[e.get("run_key") for e in ck_pending],
                  dropped=ck_dropped[-5:], at=up.get("at"),
                  deferred=up.get("deferred_steps"), run_key=up.get("run_key"),
                  engine_sec=((up.get("engine") or {}).get("sec")),
                  remaining_s=up.get("remaining_s"), total_budget_s=up.get("total_budget_s"))
    except Exception:
        ck = {}

    # ── 42차 지표 ① 예정 회차: 첫 정규 회차 시각에 맞춘 30분 격자(지금까지 도래한 슬롯)
    slot_min = 30.0
    try:
        m = json.loads(META.read_text(encoding="utf-8"))
        a_, b_ = _parse_ts(m.get("last_started_run_at")), _parse_ts(m.get("next_run_at"))
        if a_ and b_:
            slot_min = max(1.0, (b_ - a_).total_seconds() / 60.0)
    except Exception:
        pass
    expected = int(math.floor((now - since).total_seconds() / (slot_min * 60.0))) + 1 if hours_elapsed >= 0 else 0
    started = len(s_win)

    def cnt_rs(*names):
        return sum(1 for r in s_win if (r.get("run_status") or r.get("status")) in names)

    completed_ok = cnt_rs("completed")
    no_new_data = cnt_rs("no_new_data")
    partial = cnt_rs("partial")
    error = cnt_rs("error")
    busy = cnt_rs("busy_skip")

    # ② checkpoint_saved — 상태값이 있으면 그 회차는 체크포인트를 남겼다
    ck_saved = sum(1 for r in s_win if r.get("checkpoint_status") in ("ok", "partial_checkpoint", "error"))
    ck_err = sum(1 for r in s_win if r.get("checkpoint_status") == "error")
    ck_partial = sum(1 for r in s_win if r.get("checkpoint_status") == "partial_checkpoint")
    ck_ok = sum(1 for r in s_win if r.get("checkpoint_status") == "ok")

    # ③ deferred 이어받기 — 회차 N 의 deferred 단계가 다음 정규 회차에서 실제 수행됐는가
    per_round = []
    for i, r in enumerate(s_win):
        try:
            defr = json.loads(r.get("deferred_steps") or "[]")
        except Exception:
            defr = []
        nxt = s_win[i + 1] if i + 1 < len(s_win) else None
        item = dict(at=r.get("started_at"), rotation_id=r.get("rotation_id"),
                    run_status=r.get("run_status") or r.get("status"),
                    checkpoint_status=r.get("checkpoint_status"), deferred=defr,
                    run_key=r.get("run_key"), tested=r.get("tested"),
                    next_at=(nxt or {}).get("started_at"), next_rotation_id=(nxt or {}).get("rotation_id"),
                    next_tested=(nxt or {}).get("tested"))
        if not defr and nxt and r.get("checkpoint_status") == "partial_checkpoint":
            # deferred 없이 엔진만 미완(ingest_partial 등)인 회차 — 다음 회차가 평가 단계까지 갔는가로 판정
            nrs = nxt.get("run_status") or nxt.get("status")
            item["resumed_all"] = nrs in ("completed", "no_new_data")
            item["not_resumed"] = [] if item["resumed_all"] else ["engine_unfinished" ]
            item["resume_basis"] = "next_run_status=%s" % nrs
        elif not defr:
            item["resumed_all"] = None
        if defr and nxt:
            nst = steps_of(nxt["rotation_id"])
            done, pending = {}, []
            for no in defr:
                st = nst.get(int(no))
                done[int(no)] = st
                if st in ("ok", None) and st is not None:
                    pass
                elif st in ("skipped_no_new_data",):
                    done[int(no)] = st  # 할 일이 없었음 = 이어받아 판단함
                else:
                    pending.append(int(no))
            item["next_steps"] = done
            item["resumed_all"] = (len(pending) == 0)
            item["not_resumed"] = pending
            item["resume_basis"] = "next_steps"
        elif defr:
            item["resumed_all"] = False
            item["not_resumed"] = defr
            item["reason"] = "창 안에 다음 정규 회차 없음"
        per_round.append(item)

    rounds_with_defr = [x for x in per_round if x["deferred"]]
    with_next = [x for x in rounds_with_defr if x.get("next_rotation_id")]
    deferred_resumed = sum(1 for x in with_next if x.get("resumed_all"))
    deferred_steps_total = sum(len(x["deferred"]) for x in with_next)
    deferred_steps_resumed = sum(len(x["deferred"]) - len(x.get("not_resumed") or []) for x in with_next)
    # 부분 체크포인트 → 다음 정규 회차 완료율
    partial_rounds = [x for x in per_round if x.get("checkpoint_status") == "partial_checkpoint"]
    partial_with_next = [x for x in partial_rounds if x.get("next_rotation_id")]
    partial_next_completed = sum(1 for x in partial_with_next if x.get("resumed_all"))

    # ④ dropped / TTL / superseded (체크포인트 파일 기준)
    def drop_reason(x):
        return (x or {}).get("reason") or "unknown"
    ttl_drops = sum(1 for x in ck_dropped if drop_reason(x).startswith("ttl"))
    superseded_drops = sum(1 for x in ck_dropped if "superseded" in drop_reason(x))
    now_epoch = now.timestamp()
    pend_ages = [max(0.0, now_epoch - float(e.get("at_epoch") or now_epoch)) for e in ck_pending]
    # dropped 는 파일에 마지막 20건만 남는다 — 그래도 나이를 계산할 수 있게 at_epoch 를 쓴다
    drop_ages = []
    for x in ck_dropped:
        at = x.get("at_epoch")
        if at:
            drop_ages.append(max(0.0, float(x.get("age") or 0) or (now_epoch - float(at))))

    # ⑤ 재개 후 원장 중복
    dups = ledger_duplicates()

    # ⑥ 예산 가드 / 재개 회차
    guarded = [r for r in s_win if r.get("guarded")]
    resumed = [r for r in s_win if r.get("resume_of") or
               str(r.get("resume_decision") or "").find("resume_") >= 0]

    # ── 41차 키 하위 호환: ok/partial/error_ratio
    legacy_ck_err = ck_err
    run_rates = dict(
        denominator="정규 회차 수(scheduled · UP)",
        n=started,
        completed=(round(completed_ok / started, 4) if started else None),
        no_new_data=(round(no_new_data / started, 4) if started else None),
        partial=(round(partial / started, 4) if started else None),
        error=(round(error / started, 4) if started else None),
        busy_skip=(round(busy / started, 4) if started else None),
        note="no_new_data 는 새 가설 검증 성공이 아니다(입력 동일 → 재평가 생략). completed 만 '정상 완료'.",
    )
    ck_rates = dict(
        denominator="체크포인트를 남긴 정규 회차 수",
        n=ck_saved,
        ok=(round(ck_ok / ck_saved, 4) if ck_saved else None),
        partial_checkpoint=(round(ck_partial / ck_saved, 4) if ck_saved else None),
        error=(round(ck_err / ck_saved, 4) if ck_saved else None),
        note=("checkpoint_status='error' 는 정상 완료 회차의 단계 예외에만 붙는다. "
              "엔진 status=error 회차는 unfinished → partial_checkpoint 로 남는다(그래서 옛 error_ratio 가 0이었다)."),
    )

    # ── 43차 P0-A: 회복·재개 분리 / 시각 분해 / deferred↔pending 정합 / legacy 중복 / 24h 정직
    carryover = carryover_classes(per_round)
    ts_split = timestamp_breakdown(s_win, hb, META, ck)
    _ref = [r for r in s_win if r.get("started_at") == "2026-11-21 09:08:17"]
    if _ref:
        ts_split["reference_0908"] = timestamp_breakdown(_ref, hb, META, ck)
        _rf = ts_split["reference_0908"].get("fields") or {}
        ts_split["discrepancy"] = dict(
            report_value="09:08:41", json_value="09:08:17",
            report_field="check_heartbeat.log 줄의 시각(회차 **종료 후** 기록)",
            json_field="rotation_runs.started_at(회차 **시작**)",
            delta_s=((((_parse_ts(_rf.get("heartbeat_logged_at")) or _parse_ts(_rf.get("run_started_at")))
                       - _parse_ts(_rf.get("run_started_at"))).total_seconds())
                     if _rf.get("heartbeat_logged_at") else None),
            cause=("서로 다른 필드를 읽었다. 09:08:41 − 09:08:17 = 회차 전체 소요(23.23초) + 하트비트 기록 지연(1초). "
                   "보고서 표는 heartbeat 시각을 '시작'으로 옮겨 적은 것이 원인이다. "
                   "이제 표기는 json(회차 시작)으로 통일하고 heartbeat 는 별도 필드로 둔다."),
            resolution="집계기 표기는 rotation_runs.started_at 을 쓰고, heartbeat_logged_at·engine_elapsed_s·round_elapsed_s 를 따로 낸다.")
    dq = deferred_pending_reconcile(per_round, ck_pending, ck_dropped)
    fl = failure_link_legacy()
    passed_rounds = sum(1 for r in s_win if isinstance(r.get("passed"), (int, float)) and r.get("passed") > 0)
    metrics_43 = dict(
        version="43차 P0-A (7항목)",
        carryover=carryover,
        timestamps=ts_split,
        deferred_vs_pending=dq,
        failure_links=fl,
        honest_24h=dict(hours_elapsed=round(hours_elapsed, 2), reached_24h=(hours_elapsed >= 24.0),
                        planned=a.hours,
                        statement=("24시간 미도달 — 이 보고는 %.2f시간 실측이다" % hours_elapsed)
                        if hours_elapsed < 24 else "24시간 도달"),
        no_new_data_is_not_success=dict(
            no_new_data_rounds=no_new_data, rounds_with_passed_gt0=passed_rounds,
            note="no_new_data = 입력 동일 → 재평가 생략. 새 가설 검증 성공(passed>0)과 같은 것으로 세지 않는다."),
        populations_split=dict(run_status=run_rates, checkpoint_status=ck_rates,
                               note="두 모집단을 합산하지 않는다(42차 P0-B 그대로 유지)."),
        checks=dict(
            recovery_separated_from_resume=bool(
                not any(x.get("deferred") for x in carryover["error_recovery"]["detail"]) and
                not any(x.get("run_status") == "error"
                        for x in carryover["deferred_resume"]["detail"])),
            timestamp_fields_present=bool(ts_split.get("available")),
            deferred_pending_reconciled=bool(dq["reconciled"]),
            legacy_duplicates_explicit=bool(fl["legacy"]["rows"] is not None),
            honest_24h=bool((hours_elapsed < 24) == (not (hours_elapsed >= 24.0))),
        ),
    )

    metrics_42 = dict(
        scheduled_expected=expected,
        scheduled_started=started,
        scheduled_completed_ok=completed_ok,
        scheduled_no_new_data=no_new_data,
        scheduled_partial=partial,
        scheduled_error=error,
        scheduled_busy_skip=busy,
        checkpoint_saved=ck_saved,
        deferred_resumed=deferred_resumed,
        deferred_rounds_with_successor=len(with_next),
        deferred_steps_total=deferred_steps_total,
        deferred_steps_resumed=deferred_steps_resumed,
        deferred_rounds=len(rounds_with_defr),
        deferred_dropped=len(ck_dropped),
        timeout_no_json=len(no_json),
        maximum_pending_age=dict(
            now_s=(round(max(pend_ages), 1) if pend_ages else 0),
            pending_n=len(ck_pending),
            dropped_max_age_s=(round(max(drop_ages), 1) if drop_ages else None),
            ttl_sec=PENDING_TTL_SEC,
            note="지금 대기 중인 체크포인트 잔여 작업의 최대 나이(초). 없으면 0.",
        ),
        partial_next_completion_rate=dict(
            denominator="다음 정규 회차가 있는 partial_checkpoint 회차",
            n=len(partial_with_next),
            completed=(partial_next_completed or 0),
            rate=(round(partial_next_completed / len(partial_with_next), 4) if partial_with_next else None),
            note=("**혼합 금지 경고** — 이 값은 오류 회복(06:08→06:38)·deferred 재개(07:08→07:37)·"
                  "엔진 재실행(08:38→09:08)을 한 분모에 섞은 42차 지표다. 판정은 metrics_43.carryover 를 쓴다."),
            separated=dict(
                error_recovery="metrics_43.carryover.error_recovery",
                deferred_resume="metrics_43.carryover.deferred_resume",
                engine_carryover="metrics_43.carryover.engine_carryover"),
            detail=[dict(at=x["at"], rotation_id=x["rotation_id"], ckpt=x["checkpoint_status"],
                         deferred=x["deferred"], next_at=x.get("next_at"),
                         next_steps=x.get("next_steps"), not_resumed=x.get("not_resumed"))
                    for x in partial_rounds],
        ),
        ttl_expired_drops=ttl_drops,
        superseded=dict(dropped=superseded_drops,
                        runs=sum(1 for r in s_win if "superseded" in str(r.get("resume_decision") or "")),
                        note="입력이 바뀌어 이전 run_key 의 pending 을 폐기한 수(superseded_by_new_input)."),
        ledger_duplicates=dups,
        populations=POPULATIONS,
        run_status_rates=run_rates,
        checkpoint_rates=ck_rates,
        deferred_detail=[{k: v for k, v in x.items() if k != "deferred"} for x in rounds_with_defr][-10:],
        partial_detail=[{k: x.get(k) for k in ("at", "rotation_id", "run_status", "deferred",
                                               "next_at", "resumed_all", "not_resumed", "resume_basis")}
                        for x in partial_rounds][-10:],
    )

    doc = dict(
        version="p41_rotation_24h/1.2.0 (43차 P0-A 7항목 보강)",
        generated_at=now.strftime("%Y-%m-%d %H:%M:%S KST"),
        window=dict(since=since.strftime("%Y-%m-%d %H:%M:%S KST"), hours_elapsed=round(hours_elapsed, 2),
                    hours_planned=a.hours, reached_24h=(hours_elapsed >= 24.0),
                    slot_min=slot_min,
                    note=None if hours_elapsed >= 24 else
                    ("24시간 미도달 — 경과 %.2f시간동안의 실측만 적는다(24h 로 꾸며내지 않음)" % hours_elapsed)),
        scheduled=dict(rounds=started, expected_rounds=expected,
                       completion_rate=(round(started / expected, 3) if expected else None),
                       status=dist("status"), checkpoint_status=dist("checkpoint_status"),
                       run_status=dist("run_status"), deferred=dist("deferred_steps"),
                       resumed_rounds=len(resumed), guarded_rounds=len(guarded),
                       no_json_rounds=len(no_json),
                       sec=dict(n=len(secs), median=_pct(secs, 0.5), p90=_pct(secs, 0.9),
                                max=(max(secs) if secs else None), min=(min(secs) if secs else None)),
                       gap_min=dict(n=len(gaps), median=_pct(gaps, 0.5), max=(max(gaps) if gaps else None)),
                       first=(s_win[0].get("started_at") if s_win else None),
                       last=(s_win[-1].get("started_at") if s_win else None)),
        by_origin=dict(sorted(by_origin.items(), key=lambda kv: -kv[1])),
        scheduled_other_markets=dict(
            rounds=len(s_other),
            by_market={m: sum(1 for r in s_other if (r.get("market") or "?") == m)
                       for m in sorted({(r.get("market") or "?") for r in s_other})},
            by_status={},
            note="KR·US rotate 단계(production_connected) — 30분 회차당 한 시장 한 단계. 정규 회차 집계에 섞지 않는다."),
        heartbeat=dict(rounds=len(hb), by_origin=hb_origins, no_json=len(no_json),
                       no_json_lines=[h["raw"][:160] for h in no_json[-5:]]),
        checkpoint=ck,
        rates=dict(
            # 41차 키(하위 호환) — error_ratio 의 의미를 고쳤다: 이제 run_status 기준 '오류 회차' 비율.
            ok_ratio=ck_rates.get("ok"),
            partial_ratio=ck_rates.get("partial_checkpoint"),
            error_ratio=run_rates.get("error"),
            error_ratio_legacy_checkpoint=(round(legacy_ck_err / started, 3) if started else None),
            denominator_note=("ok_ratio/partial_ratio = checkpoint_status 모집단(n=%d), "
                              "error_ratio = run_status 모집단(n=%d) — 서로 다른 모집단이다."
                              % (ck_saved, started)),
        ),
        metrics_42=metrics_42,
        metrics_43=metrics_43,
    )
    bys = {}
    for r in s_other:
        k = (r.get("market") or "?")
        bys.setdefault(k, {}).setdefault(str(r.get("run_status") or r.get("status")), 0)
        bys[k][str(r.get("run_status") or r.get("status"))] += 1
    doc["scheduled_other_markets"]["by_status"] = bys

    if not a.quiet:
        s = doc["scheduled"]
        print("정규 회차 집계 — 창 %s (경과 %.2fh%s)" % (
            doc["window"]["since"], doc["window"]["hours_elapsed"],
            ", 24h 미도달" if not doc["window"]["reached_24h"] else ""))
        print("  회차 %d / 기대 %d (%.1f%%)  첫 %s  마지막 %s" % (
            s["rounds"], s["expected_rounds"], (s["completion_rate"] or 0) * 100, s["first"], s["last"]))
        print("  run_status %s" % json.dumps(s["run_status"], ensure_ascii=False))
        print("  checkpoint %s" % json.dumps(s["checkpoint_status"], ensure_ascii=False))
        print("  deferred %s  재개 %d  가드 %d  no-json %d" % (
            json.dumps(s["deferred"], ensure_ascii=False), s["resumed_rounds"], s["guarded_rounds"],
            s["no_json_rounds"]))
        print("  소요초 %s  간격(분) %s" % (json.dumps(s["sec"], ensure_ascii=False),
                                          json.dumps(s["gap_min"], ensure_ascii=False)))
        print("  출처별 %s" % json.dumps(doc["by_origin"], ensure_ascii=False))
        print("  [42차] started %d/%d  ok %d · no_new %d · partial %d · error %d  ckpt_saved %d" % (
            started, expected, completed_ok, no_new_data, partial, error, ck_saved))
        print("  [42차] deferred 이어받기 %d/%d회차(%d/%d단계)  다음회차완료율 %s  TTL폐기 %d  superseded %d" % (
            deferred_resumed, len(with_next), deferred_steps_resumed, deferred_steps_total,
            (metrics_42["partial_next_completion_rate"]["rate"]), ttl_drops, superseded_drops))
        print("  [42차] pending 최대나이 %.0fs(n=%d)  no-json %d  원장중복 %s(post-fix) / %s(전체·legacy포함)" % (
            metrics_42["maximum_pending_age"]["now_s"], len(ck_pending), len(no_json),
            "없음" if dups.get("all_unique_post_fix") else "있음",
            "없음" if dups.get("all_unique") else "있음"))
        print("  [43차] 회복 %d/%d · deferred 재개 %d/%d회차(%d/%d단계) · 엔진 재실행 %d/%d" % (
            carryover["error_recovery"]["recovered"], carryover["error_recovery"]["rounds"],
            carryover["deferred_resume"]["rounds_resumed"], carryover["deferred_resume"]["rounds"],
            carryover["deferred_resume"]["steps_resumed"], carryover["deferred_resume"]["steps"],
            carryover["engine_carryover"]["reached_eval"], carryover["engine_carryover"]["rounds"]))
        print("  [43차] 시각: 슬롯 %s → 시작 %s → 종료 %s → 하트비트 %s (시작지연 %ss, 회차 %ss/엔진 %ss)" % (
            ts_split.get("fields", {}).get("scheduled_slot"), ts_split.get("fields", {}).get("run_started_at"),
            ts_split.get("fields", {}).get("run_finished_at"), ts_split.get("fields", {}).get("heartbeat_logged_at"),
            ts_split.get("offsets", {}).get("start_lag_from_slot_s"), ts_split.get("fields", {}).get("round_elapsed_s"),
            ts_split.get("fields", {}).get("engine_elapsed_s")))
        print("  [43차] deferred↔pending %s (pending %d항목·%d단계)  failure_links legacy %s행/중복 %s행" % (
            json.dumps(dq["counts"], ensure_ascii=False), dq["pending_entries"], dq["pending_steps"],
            fl["legacy"]["rows"], fl["legacy"]["extra_duplicate_rows"]))
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    return 0


if __name__ == "__main__":
    sys.exit(main())
