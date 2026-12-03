#!/usr/bin/env python3
"""research/kr_daily_step.py — 한국장 일간 재탐색을 **회차당 한 단계**씩 실행하는 러너.

P0-6: 기존에는 AI 보고 회차가 열려야만 daily_rerun 이 돌았다(하루 401초 = 183.8+153.7+64.3).
그래서 예약 check(60초 상한) 안에서 쓸 수 있도록:
  · 작업을 단계(surge / lab / report)로 쪼개고, 회차마다 **아직 안 끝난 한 단계만** 돈다
  · 단계마다 자체 `timeout`(기본 40초)과 엔진 내부 예산을 준다 — 셸 상한을 넘기지 않는다
  · 진행 상황은 `--state` 안 progress json 에 남기고, 실패는 오류 꼬리와 함께 기록해 다음 회차가 재시도한다
  · 장 마감·데이터 워터마크가 확인되지 않으면 아무것도 하지 않는다(아직 안 끝난 날을 채점하지 않는다)
  · 산출물은 모두 `--state` 안(샌드박스에서 유일하게 쓰기 가능한 곳)에 둔다

종료코드
  0  처리할 것이 없었다(이미 완료/창 밖/워터마크 미도달)
  3  한 단계를 성공적으로 마쳤다(다음 단계는 다음 회차)
  4  한 단계가 실패했다(재시도 예약)
  2  같은 날 같은 단계가 연속 3회 실패 — 사람/AI 가 봐야 한다
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import safe_ro  # research/ 안전 읽기 도우미 — WAL 1분봉 DB 를 읽기전용 샌드박스에서도 읽는다

KST = timezone(timedelta(hours=9))
WS = Path("/workspace")
RES = WS / "research"
KR_1M = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
STEPS = ("lab", "report", "surge")   # lab(세션청크·재개) → report(요약) → surge(장시간 1회 시도)
WINDOW_HM = ("1605", "1930")     # 장 마감(15:30)+정산(15:46) 이후 ~ 늦은 저녁


def now_kst():
    return datetime.now(KST)


def load(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)


def watermark():
    """한국 1분봉 DB 의 마지막 봉 날짜(KST) — 오늘 장이 실제로 수집됐는지 확인한다.

    2026-12-03 DOT01: `mode=ro` 단독 오픈은 WAL 전환 뒤 읽기전용 샌드박스(state/ 밖)에서
    `-shm` 을 만들 수 없어 첫 조회가 실패한다(S3: `attempt to write a readonly database`).
    `safe_ro.open_ro_simple` 은 `-wal` 이 깨끗할 때만 immutable 로 폴백하고, `-wal` 이 남아
    있으면(크래시·미체크포인트) 예외를 그대로 올려 **구값을 조용히 쓰지 않는다**.
    """
    if not KR_1M.exists():
        return {"db": str(KR_1M), "last_date": None, "error": "db_missing"}
    try:
        c = safe_ro.open_ro_simple(KR_1M, timeout=5)
        try:
            row = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()
        finally:
            c.close()
        last = (row[0] or "")[:10] or None
        return {"db": str(KR_1M), "last_date": last}
    except Exception as exc:
        return {"db": str(KR_1M), "last_date": None,
                "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}


def run_step(step, state_dir, budget):
    """단계 하나를 자식 프로세스로 실행(하드 타임아웃). 산출물 경로는 state 안으로 돌린다."""
    env = dict(os.environ)
    # 격자 캐시(LAB_DIR)도 state 안으로 — 샌드박스는 research/ 가 읽기전용이라 재생성이 실패한다.
    # 기존 캐시가 있으면 한 번만 복사해 두고 그 위에서 재개/재생성한다.
    labdir = state_dir / "lab"
    if step == "lab":
        labdir.mkdir(parents=True, exist_ok=True)
        for suf in ("grid.npy", "obs.npy", "meta.json", "grid_progress.json"):
            src = RES / ".lab" / ("KR_%s" % suf)
            dst = labdir / ("KR_%s" % suf)
            if src.exists() and not dst.exists():
                try:
                    shutil.copyfile(src, dst)
                except Exception:
                    pass
    if step == "surge":
        # 후보 memmap 상한은 '직전 결과의 kept_rows×1.6'에서 온다 → 직전 세대 파일을 state 로 복사해 둔다
        # (없으면 cap 이 무한대가 되어 ulimit -f 512MB 에 걸린다: OSError 27 File too large).
        dst = state_dir / "evolved_rules_kr.json"
        src = RES / "evolved_rules.json"
        if not dst.exists() and src.exists():
            try:
                shutil.copyfile(src, dst)
            except Exception:
                pass
    env.update({
        "PYTHONUNBUFFERED": "1",
        "LAB_DIR": str(labdir),
        "SURGE_TMP": str(state_dir / "tmp_surge"),
        "TMPDIR": str(state_dir / "tmp"),
        "SURGE_OUT": str(state_dir / "evolved_rules_kr.json"),
        "LAB_CHUNK_ROOT": str(state_dir / "lab_chunks"),
        "LAB_OUT_DIR": str(state_dir),
        "DAILY_OUT": str(state_dir / "daily"),
    })
    logs = state_dir / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    stamp = now_kst().strftime("%Y%m%d_%H%M%S")
    if step == "surge":
        # 단계 실행기(제30차 P0-A): 40초 창에 맞춰 PENDING→…→PUBLISHED 를 여러 회차로 나눠 완주한다.
        # 워크스페이스는 state/surge_stage (체크포인트·배치·병합 산출물).
        ws_surge = state_dir / "surge_stage"
        cmd = [sys.executable, str(RES / "surge_miner.py"), "--market", "KR",
               "--stage", "next", "--max-seconds", str(max(12, int(min(budget - 4, 36)))),
               "--workspace", str(ws_surge)]
        limit = min(budget, 45)
    elif step == "lab":
        # 세션 청크 모드: 격자(캐시) → 남은 세션 → 전부 끝났으면 KR 최종 JSON 원자적 교체.
        # 격자가 오래됐으면(새 거래일) 재생성도 이 예산 안에서 조금씩 이어진다.
        cmd = [sys.executable, str(RES / "strategy_lab.py"), "--market", "KR",
               "--session-chunks", "--finalize",
               "--grid-seconds", str(max(12, budget - 22)),
               "--max-seconds", str(max(12, budget - 14))]
        limit = min(budget, 52)
    else:
        cmd = [sys.executable, str(RES / "daily_rerun.py"), "--market", "kr", "--skip-run"]
        limit = min(budget, 30)
    log = logs / ("%s_%s.log" % (step, stamp))
    t0 = time.time()
    with open(log, "wb") as fh:
        try:
            p = subprocess.run(cmd, cwd=str(WS), stdout=fh, stderr=subprocess.STDOUT,
                               timeout=limit, env=env)
            rc = p.returncode
        except subprocess.TimeoutExpired:
            rc = -9
        except Exception as exc:                    # pragma: no cover
            fh.write(("\n[runner] %s: %s\n" % (type(exc).__name__, exc)).encode())
            rc = -1
    tail = ""
    try:
        tail = log.read_text(encoding="utf-8", errors="replace")[-400:]
    except Exception:
        pass
    res = {"rc": rc, "seconds": round(time.time() - t0, 1), "log": str(log), "tail": tail}
    if step == "surge":
        # 마지막 JSON 줄에서 단계 상태를 읽는다(러너가 항상 한 줄 JSON 을 남긴다).
        try:
            lines = [x for x in log.read_text(encoding="utf-8", errors="replace").splitlines() if x.strip()]
            data = json.loads(lines[-1])
            res["surge"] = {k: data.get(k) for k in ("action", "stage", "status", "completed_count",
                                                     "total_count", "left")}
            res["surge_published"] = data.get("stage") == "PUBLISHED"
            res["partial"] = (rc == 0 and not res["surge_published"])
        except Exception:
            pass
    if step == "lab" and rc == 0:
        # strategy_lab 은 마지막 줄에 결과 JSON 을 남긴다 — 격자/세션이 아직 안 끝났으면 '진행 중'
        try:
            lines = [x for x in log.read_text(encoding="utf-8", errors="replace").splitlines() if x.strip()]
            data = json.loads(lines[-1])
            item = (data if isinstance(data, dict) else (data[-1] if data else {})) or {}
            if item.get("grid_partial") or (item.get("complete") is False and not item.get("missing")):
                res["partial"] = True
                res["grid_partial"] = bool(item.get("grid_partial"))
            elif item.get("complete") is False:
                res["partial"] = True          # 세션 일부만 계산됨
            res["lab"] = {k: item.get(k) for k in ("complete", "sessions", "done", "missing",
                                                   "n_candidates", "data_cutoff")}
        except Exception:
            pass
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True, help="액션의 state 디렉터리")
    ap.add_argument("--budget", type=float, default=40.0, help="이 회차 파이썬에 주는 예산(초)")
    ap.add_argument("--force", action="store_true", help="창·워터마크 검사를 건너뛰고 단계를 돌린다")
    a = ap.parse_args()
    state = Path(a.state)
    if not state.is_absolute():
        state = (WS / state).resolve()
    state.mkdir(parents=True, exist_ok=True)
    prog_path = state / "progress.json"
    now = now_kst()
    today = now.strftime("%Y-%m-%d")
    hm = now.strftime("%H%M")

    prog = load(prog_path, {}) or {}
    if prog.get("date") != today:
        prog = {"date": today, "steps": {}, "created_at": now.isoformat(timespec="seconds")}
    prog.setdefault("steps", {})

    wm = watermark()
    prog["watermark"] = wm
    in_window = (WINDOW_HM[0] <= hm <= WINDOW_HM[1]) and now.weekday() < 5

    def done(step):
        # not_finished(장시간 엔진)도 '오늘은 더 시도하지 않음'으로 본다 — 매 회차 재시도로 예산을 태우지 않는다.
        return (prog["steps"].get(step) or {}).get("status") in ("ok", "not_finished")

    pending = [s for s in STEPS if not done(s)]
    out = {"date": today, "at": now.strftime("%Y-%m-%dT%H:%M:%S"), "step": None,
           "action": "idle", "watermark": wm, "pending": pending, "in_window": in_window}
    if not pending:
        prog["done"] = True
        save(prog_path, prog)
        out["action"] = "already_done"
        print(json.dumps(out, ensure_ascii=False))
        return 0
    if not a.force:
        if not in_window:
            save(prog_path, prog)
            out["action"] = "outside_window"
            print(json.dumps(out, ensure_ascii=False))
            return 0
        if wm.get("error"):
            # 2026-12-03 DOT01: DB **읽기 실패**는 '아직 오늘 봉이 안 왔다'(watermark_pending)와 다르다.
            #   종전에는 둘 다 조용히 watermark_pending 이 되어, 그날 lab/report/surge 가 통째로 비는데도
            #   아무 신호가 없었다. 같은 날 **1회만** 경보(exit 2)하고, 이후 회차는 action=watermark_error
            #   로 하트비트에만 남긴다(5분마다 AI 를 깨우지 않는다).
            first = prog.get("watermark_error_alarm_date") != today
            prog["watermark_error"] = dict(wm, at=out["at"], alarmed=first)
            if first:
                prog["watermark_error_alarm_date"] = today
            save(prog_path, prog)
            out["action"] = "watermark_error"
            print(json.dumps(out, ensure_ascii=False))
            return 2 if first else 0
        if wm.get("last_date") != today:
            save(prog_path, prog)
            out["action"] = "watermark_pending"
            print(json.dumps(out, ensure_ascii=False))
            return 0

    step = pending[0]
    st = prog["steps"].get(step) or {"attempts": 0}
    if int(st.get("attempts", 0)) >= 3 and st.get("status") == "error":
        # 84차: 같은 원인으로 3회 실패하면 **하루 한 번만** 경보하고 재시도를 멈춘다.
        #   종전에는 매 5분 회차가 exit 2 로 다시 열려 같은 알림이 반복됐다(중복 재시도 억제 위반).
        already = st.get("gave_up_alarm") is True
        st["status"] = "not_finished"          # done() 이 True → 오늘은 더 시도하지 않는다
        st["gave_up_alarm"] = True
        st["gave_up_at"] = now.strftime("%Y-%m-%dT%H:%M:%S")
        st["gave_up_reason"] = "같은 단계 3회 연속 실패 — 중복 재시도 억제(84차)"
        prog["steps"][step] = st
        save(prog_path, prog)
        out.update(step=step, action="gave_up", attempts=st.get("attempts"),
                   alarm=not already, last_error=st.get("tail", "")[-200:])
        print(json.dumps(out, ensure_ascii=False))
        return 2 if not already else 0
    res = run_step(step, state, a.budget)
    st.update(res)
    if step == "surge":
        attempts = int(st.get("attempts") or 0) + 1
        st["attempts"] = attempts
        cpc = None
        try:
            cpc = load(state / "surge_stage" / "checkpoint.json", {}) or {}
        except Exception:
            pass
        st["surge_stage"] = cpc.get("stage") if cpc else None
        if res.get("surge_published"):
            st["status"] = "ok"
        elif res["rc"] == 0 and attempts < 25:
            st["status"] = "partial"            # 정상 진행 — 다음 회차가 이어간다(시도 횟수로 벌하지 않는다)
            st["note"] = "staged 진행 중: %s" % (st.get("surge_stage") or "?")
        elif res["rc"] == 0:
            st["status"] = "not_finished"        # 25회를 넘기면 오늘은 여기서 멈춘다
            st["note"] = "오늘 %d회 시도에도 PUBLISHED 미도달(%s)" % (attempts, st.get("surge_stage"))
        else:
            st["status"] = "error"
    elif res.get("partial"):
        st["status"] = "partial"          # 진행 중 — 시도 횟수로 세지 않는다(다음 회차 이어감)
    elif res["rc"] == 0:
        st["status"] = "ok"
        st["attempts"] = int(st.get("attempts") or 0) + 1
    else:
        st["status"] = "error"
        st["attempts"] = int(st.get("attempts") or 0) + 1
    st["at"] = now.strftime("%Y-%m-%dT%H:%M:%S")
    prog["steps"][step] = st
    prog.setdefault("history", []).append({"at": st["at"], "step": step, "rc": res["rc"],
                                          "s": res["seconds"]})
    prog["history"] = prog["history"][-40:]
    prog["done"] = all(done(s) for s in STEPS)
    save(prog_path, prog)
    act = ("step_partial" if res.get("partial") else
           ("step_not_finished" if st["status"] == "not_finished" else
            ("step_ok" if res["rc"] == 0 else "step_error")))
    out.update(step=step, action=act,
               rc=res["rc"], seconds=res["seconds"], attempts=st["attempts"],
               next_pending=[s for s in STEPS if not done(s)],
               note=(res["tail"][-200:] if res["rc"] != 0 else None))
    print(json.dumps(out, ensure_ascii=False))
    if res["rc"] == 0:
        return 3
    return 4


if __name__ == "__main__":
    sys.exit(main())
