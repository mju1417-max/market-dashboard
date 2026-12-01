#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""94차 #20171 — 수정 **전** 원본 복원(백업) 스크립트.

이번 작업에서 넣은 문자열을 역으로 되돌려 `.pre_94th_20171` 사본을 만든다.
역치환이 하나라도 실패하면 그 파일은 쓰지 않고 사유를 남긴다(거짓 백업 금지).
"""
import json
import shutil
from pathlib import Path

WS = Path("<WORKSPACE>")
OUT = WS / "research" / "backups_94th_p91"
OUT.mkdir(parents=True, exist_ok=True)
res = {}


def rev(rel, steps):
    src = WS / rel
    text = src.read_text(encoding="utf-8")
    log = []
    for kind, *args in steps:
        if kind == "cut":
            start, end = args
            i = text.find(start)
            if i < 0:
                res[rel] = dict(ok=False, reason="cut_start_not_found", detail=start[:100], done=log)
                return
            j = text.find(end, i)
            if j < 0:
                res[rel] = dict(ok=False, reason="cut_end_not_found", detail=end[:100], done=log)
                return
            text = text[:i] + text[j + len(end):]
            log.append("cut")
        else:
            new, old = args
            if new not in text:
                res[rel] = dict(ok=False, reason="new_not_found", detail=new[:140], done=log)
                return
            text = text.replace(new, old, 1)
            log.append("replace")
    p = OUT / (src.name + ".pre_94th_20171")
    p.write_text(text, encoding="utf-8")
    shutil.copy2(src, OUT / (src.name + ".after_94th_20171"))
    res[rel] = dict(ok=True, pre=str(p.relative_to(WS)), steps=len(log))


GATE_NEW = '''        else:
            # 94차 #20171 2항: **서명을 먼저 재고** 재평가 필요 여부를 가른다.
            #   예산이 없어도 ① DEV 입력이 같으면 `no_new_data`(정상 대기)로 정직하게 끝낼 수 있고,
            #   ② 재평가가 필요할 때만 `budget_stop` + run_key 를 남겨 다음 회차가 체크포인트에서 잇는다.
            try:
                _sg = dev_sig_of(c, code, split)
            except Exception as _exc:                       # 서명 실패는 예산 중단으로 오해하지 않는다
                _sg = None
                out["sig_error"] = "%s: %s" % (type(_exc).__name__, str(_exc)[:120])
            if _sg is not None:
                # 진행 중 회차에 run_key 를 미리 남긴다 — 감시자(timeout_guard)가 끊어도 재개 실마리가 남는다.
                publish_rotation_progress(c, code, run_key=_sg["data_sig"], data_sig=_sg["data_sig"],
                                          snapshot=_sg["input_snapshot_id"],
                                          eval_needed=bool(_sg["eval_pending"]))
            if _sg is not None and _sg["eval_pending"] and deadline - time.monotonic() < MIN_EVAL_SEC:
                # 남은 예산이 입력 확인·272 격자 평가에 부족 + 실제로 재평가가 필요하다 → 중단·인계
                out["status"] = "budget_stop"
                out["budget_skipped_eval"] = True
                out["eval_needed"] = True
                out["eval_gate"] = "budget_stop_eval_pending"
                out["run_key"] = _sg["data_sig"]
                out["data_sig"] = _sg["data_sig"]
                out["input_snapshot_id"] = _sg["input_snapshot_id"]
                out["dev_rows_at_start"] = _sg["dh"]["n_rows"]
                out["dev_symbols_at_start"] = _sg["dh"]["n_symbols"]
                out["dev_content"] = _sg["dh"]["content"]
                out["prior_status_of_run_key"] = _sg["prev_status"]
                out["note"] = ("예산 부족(%.1fs 남음 < %.1fs) — 재평가가 필요한 입력(run_key %s)인데 격자를 "
                               "시작하지 않았다. run_key 를 남겼으니 다음 회차가 이 입력으로 재개한다 "
                               "(이전 회차에서 이미 시험한 후보는 candidate_trials 로 건너뛴다)"
                               % (deadline - time.monotonic(), MIN_EVAL_SEC, _sg["data_sig"]))
            else:
                if _sg is not None:
                    out["eval_needed"] = bool(_sg["eval_pending"])
                    out["eval_gate"] = "eval_needed" if _sg["eval_pending"] else "same_dev_signature"
                    out["prior_status_of_run_key"] = _sg["prev_status"]
'''

GATE_OLD = '''        elif deadline - time.monotonic() < MIN_EVAL_SEC:
            # 40차 P0-1: 남은 예산이 입력 해시·272 격자 평가에 부족하면 **여기서 멈추고 정직하게 남긴다**.
            #   예전에는 이 단계가 예산을 무시해 회차가 셸 timeout 에 SIGKILL(=no-json) 됐다.
            out["status"] = "budget_stop"
            out["budget_skipped_eval"] = True
            out["note"] = ("예산 부족(%.1fs 남음 < %.1fs) — 입력 해시/평가 생략, 다음 회차가 체크포인트에서 재개"
                           % (deadline - time.monotonic(), MIN_EVAL_SEC))
        else:
'''

AUTO_STEPS = [
    ("cut", "def dev_sig_of(c, code, split):",
     '    return _sig_prev_status(c, run_key) not in ("completed", "no_dev_change")\n'),
    ("cut", "def publish_rotation_progress(c, code, *, run_key, data_sig", "            pass\n"),
    ("replace", GATE_NEW, GATE_OLD),
    ("replace",
     '''            out["status"] = "ingest_partial"
            out["eval_gate"] = "ingest_partial"
        elif split is None:
            out["status"] = "waiting_for_days"
            out["eval_gate"] = "waiting_for_days"''',
     '''            out["status"] = "ingest_partial"
        elif split is None:
            out["status"] = "waiting_for_days"'''),
    ("replace",
     '''                out["status"] = "no_new_data"
                out["eval_needed"] = False
                out["eval_gate"] = "same_dev_signature"
                out["prior_status_of_run_key"] = prev[0]
                out["note"] =''',
     '''                out["status"] = "no_new_data"
                out["note"] ='''),
    ("replace",
     '''               gate=dict(GATE), sec=0.0,
               eval_needed=None, eval_gate=None, prior_status_of_run_key=None)''',
     '''               gate=dict(GATE), sec=0.0)'''),
]

ROT_STEPS = [
    ("replace",
     '''                      "budget_skipped_eval", "eval_needed", "eval_gate", "prior_status_of_run_key")}''',
     '''                      "budget_skipped_eval")}'''),
    ("cut",
     "    # 94차 #20171 2항: `budget_stop` 은 **재평가가 필요한데 예산이 모자란** 회차만 가리킨다.",
     '    pending_eval = bool(status == "budget_stop" and eng.get("run_key"))\n'),
    ("cut", "    elif pending_eval:\n        # 재평가가 필요한데 예산이 모자랐다",
     '  "같은 run_key 로 272 격자를 이어 시험한다(이전 회차에서 시험한 후보는 candidate_trials 로 건너뜀)")))\n'),
    ("replace",
     '''    if pending_eval:
        deferred.append(5)
        _step(c, rid, 5, "store_pass_fail", "deferred",
              dict(reason="eval_pending", run_key=eng.get("run_key"),
                   note="평가(4단계)가 아직 끝나지 않아 저장할 통과·실패가 없다 — 다음 회차가 평가 후 수행"))
        _stage("store_pass_fail", "deferred", t_s5, 1.0, reason="eval_pending")
    elif do_ledger_steps and step_eng.get("run_key") and _budget_ok(0.6):''',
     '''    if do_ledger_steps and step_eng.get("run_key") and _budget_ok(0.6):'''),
    ("replace",
     '''    if pending_eval or not _budget_ok(0.8):''',
     '''    if not _budget_ok(0.8):'''),
    ("replace",
     '''              dict(reason=("eval_pending" if pending_eval else "budget"),
                   remaining_s=round(_remaining(), 2)))
        _stage("shadow_register", "deferred", t_s6, 0.8,
               reason=("eval_pending" if pending_eval else "budget"))''',
     '''              dict(reason="budget", remaining_s=round(_remaining(), 2)))
        _stage("shadow_register", "deferred", t_s6, 0.8, reason="budget")'''),
    ("replace",
     '''    if pending_eval or not _budget_ok(0.6):''',
     '''    if not _budget_ok(0.6):'''),
    ("replace",
     '''              dict(reason=("eval_pending" if pending_eval else "budget"),
                   remaining_s=round(_remaining(), 2)))
        _stage("failure_link", "deferred", t_s7, 0.6,
               reason=("eval_pending" if pending_eval else "budget"))''',
     '''              dict(reason="budget", remaining_s=round(_remaining(), 2)))
        _stage("failure_link", "deferred", t_s7, 0.6, reason="budget")'''),
    ("replace",
     '''    # 94차 #20171 2항: 중단 사유를 한 필드로 분리한다 — `no_new_data`(정상 대기)와
    #   `budget_stop`(재평가 대기·예산 부족)을 로그·게시에서 바로 구분하기 위해서다.
    stop_reason = ("completed" if status == "completed" else
                   "no_new_data" if status == "no_new_data" else
                   "budget_stop_eval_pending" if pending_eval else
                   ("ingest_partial" if status == "ingest_partial" else status))
    checkpoint = dict(market=code, rotation_id=rid, at=now_s(), checkpoint_status=checkpoint_status,
                      status=status, run_status=run_status, deferred_steps=deferred,
                      stop_reason=stop_reason, eval_pending=pending_eval,
                      eval_gate=eng.get("eval_gate"),''',
     '''    checkpoint = dict(market=code, rotation_id=rid, at=now_s(), checkpoint_status=checkpoint_status,
                      status=status, run_status=run_status, deferred_steps=deferred,'''),
    ("replace",
     '''               stop_reason=stop_reason, eval_pending=pending_eval,
               eval_gate=eng.get("eval_gate"),
               checkpoint_status=checkpoint_status, deferred_steps=deferred,''',
     '''               checkpoint_status=checkpoint_status, deferred_steps=deferred,'''),
    # ── _emergency_finish 역치환(원복 시 원래 동작으로 돌아가게)
    ("replace",
     '''    """하드 마감 도달 — 원장·체크포인트에 '예산으로 중단됨'을 남기고 JSON 을 출력한 뒤 종료.

    94차 #20171 2항 보완: 예전에는 이 경로가 체크포인트의 `run_key`·`input_snapshot_id`·`engine` 을
    **None/빈 값으로 덮어써** 다음 회차가 무엇을 이어할지 몰랐다(12:08 실측: def=[5,6,7,8], run_key=null).
    이제는 ① 원장의 진행 중 행에서 run_key 를, ② 파일 체크포인트에서 엔진 요약·pending 을 읽어
    보존하고, `stop_reason=timeout_guard` 로 사유를 분리한다(no_new_data 와 섮이지 않게).
    """''',
     '''    """하드 마감 도달 — 원장·체크포인트에 '예산으로 중단됨'을 남기고 JSON 을 출력한 뒤 종료."""'''),
    ("replace",
     '''               deferred_steps=[5, 6, 7, 8], rotation_id=None, stop_reason="timeout_guard",''',
     '''               deferred_steps=[5, 6, 7, 8], rotation_id=None,'''),
    ("replace",
     '''    carry = {}
    try:
        c = sqlite3.connect(str(ctx.get("db")), timeout=0.5)
        try:
            c.execute("pragma busy_timeout=500")
            row = c.execute("select rotation_id, run_key, data_sig, tested, passed, input_snapshot_id,"
                            " deferred_steps, stages_json from rotation_runs where status='running'"
                            " and owner_pid=? order by started_at desc limit 1", (os.getpid(),)).fetchone()
            if row:
                out["rotation_id"] = row[0]
                carry = dict(run_key=row[1], data_sig=row[2], tested=row[3], passed=row[4],
                             input_snapshot_id=row[5])
                try:
                    stg = json.loads(row[7]) if row[7] else []
                except Exception:
                    stg = []
                # 이번 회차에 실제로 무엇을 했는지(단계 요약)를 남긴다 — run_key 가 비어 있어도 흔적은 보존.
                carry["stages"] = stg if isinstance(stg, list) else []
                c.execute''',
     '''    try:
        c = sqlite3.connect(str(ctx.get("db")), timeout=0.5)
        try:
            c.execute("pragma busy_timeout=500")
            row = c.execute("select rotation_id from rotation_runs where status='running'"
                            " and owner_pid=? order by started_at desc limit 1", (os.getpid(),)).fetchone()
            if row:
                out["rotation_id"] = row[0]
                c.execute'''),
    ("replace",
     '''    if carry.get("run_key"):
        out["run_key"] = carry["run_key"]
        out["data_sig"] = carry.get("data_sig")
        out["input_snapshot_id"] = carry.get("input_snapshot_id")
    try:
        if ctx.get("state_dir"):
            prev = load_checkpoint(ctx["state_dir"], ctx.get("market")) or {}
            prev_engine = prev.get("engine") if isinstance(prev.get("engine"), dict) else {}
            eng_keep = dict(prev_engine)
            for k_ in ("run_key", "data_sig", "tested", "passed"):
                if carry.get(k_) not in (None, [], {}):
                    eng_keep[k_] = carry[k_]
            save_checkpoint''',
     '''    try:
        if ctx.get("state_dir"):
            save_checkpoint'''),
    ("replace",
     '''                deferred_steps=[5, 6, 7, 8],
                stop_reason="timeout_guard", eval_pending=bool(carry.get("run_key")),
                run_key=carry.get("run_key"), input_snapshot_id=carry.get("input_snapshot_id"),
                data_cutoff=prev.get("data_cutoff"),
                resume_decision=dict(decision="timeout_guard",
                                     note="체크포인트의 run_key·엔진 요약은 보존된다(덮어쓰지 않음)"),''',
     '''                deferred_steps=[5, 6, 7, 8], run_key=None, input_snapshot_id=None, data_cutoff=None,
                resume_decision=dict(decision="timeout_guard"),'''),
    ("replace",
     '''                engine=eng_keep, sec=ctx.get("guard_s"), total_budget_s=ctx.get("budget_s"),''',
     '''                engine={}, sec=ctx.get("guard_s"), total_budget_s=ctx.get("budget_s"),'''),
]

rev("research/auto_researcher.py", AUTO_STEPS)
rev("research/generation_rotation.py", ROT_STEPS)

CHECK_STEPS = [
    ("replace",
     '''ck = (load("rotation_checkpoint.json").get("markets") or {}).get("UP") or {}
# 94차 #20171 2항: **재평가 대기(eval_pending)** 를 직접 본다. 예전 조건(status=budget_stop)만으로는
#   DEV 입력이 그대로인(재평가 불필요) 회차도 평가 우선으로 돌려 30~50초를 낭비했고,
#   정상 대기(no_new_data)와 예산 중단(budget_stop)이 기록에서 섮였다.
dfr = (rot.get("deferred_steps") or []) + ((ck.get("deferred_steps") or []) if isinstance(ck, dict) else [])
ep = bool(rot.get("eval_pending")) or bool((ck.get("eval_pending") if isinstance(ck, dict) else False)) or (4 in dfr)
# 호환: eval_pending 을 남기지 않는 예전 회차 파일은 종전 조건(92차 #19791)으로 판단한다.
pending = ep or (rot.get("status") == "budget_stop" and not eng.get("tested"))
print(1 if (pending or (ck.get("deferred_steps") or [])) else 0)''',
     '''ck = (load("rotation_checkpoint.json").get("markets") or {}).get("UP") or {}
# 92차 #19791: 직전 회차가 budget_stop(tested=0)이면 무조건 평가 우선으로 돌린다.
#   예전 조건은 run_key/deferred_steps를 요구해, 적재만 하고 내린 회차(엔진이 digest 전에 멈춤)가
#   평가 우선을 못 만들고 매 회차 다시 접재만 하는 livelock이 있었다(08:38 실측).
pending = (rot.get("status") == "budget_stop" and not eng.get("tested"))
print(1 if (pending or (ck.get("deferred_steps") or [])) else 0)'''),
    ("replace",
     '''    print("status=%s new=%s panel=%s tested=%s passed=%s frozen=%s sec=%s ingest=%s rot=%s gen=%s shadow=%s ckpt=%s def=%s stop=%s eval=%s" % (''',
     '''    print("status=%s new=%s panel=%s tested=%s passed=%s frozen=%s sec=%s ingest=%s rot=%s gen=%s shadow=%s ckpt=%s def=%s" % ('''),
    ("replace",
     '''        d.get("checkpoint_status"), (",".join(str(x) for x in dfr) if dfr else "-"),
        d.get("stop_reason"), (e.get("eval_gate") or ("needed" if d.get("eval_pending") else "-"))))''',
     '''        d.get("checkpoint_status"), (",".join(str(x) for x in dfr) if dfr else "-")))'''),
    ("replace",
     '''           # 94차 #20171 2항: 정상 대기(no_new_data)와 예산 중단(budget_stop)을 사유로 분리해 남긴다.
           stop_reason=rot.get("stop_reason"), eval_pending=rot.get("eval_pending"),
           eval_gate=rot.get("eval_gate"),
''',
     ""),
    ("replace",
     '''                             "sec_ingest", "sec_eval", "ingest_done", "run_key", "eval_needed",
                             "eval_gate", "prior_status_of_run_key")},''',
     '''                             "sec_ingest", "sec_eval", "ingest_done")},'''),
]
rev("scheduled-actions/🔬-자가발전-패턴-연구/check.sh", CHECK_STEPS)
print(json.dumps(res, ensure_ascii=False, indent=1))
