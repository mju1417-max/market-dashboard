#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p41_fault_child.py — 41차 P0-B(E) **장애주입 전용** 자식 프로세스.

운영 코드(`generation_rotation.py`, `auto_researcher.py`)에는 이 파일 말고 아무 장애 스위치도 없다.
격리 사본 DB에서만 쓰고, 부모(`verify_p41_checkpoint.py`)가 이 프로세스를 띄운 뒤 상태를 검사한다.

ROT_FAULT_AT (환경변수)
  after_eval    평가 엔진이 결과를 돌려준 **직후** (원장 단계 ⑤~⑦ 전)
  after_step5   ⑤ store_pass_fail 이 원장에 기록된 **직후**
  before_ckpt   체크포인트 파일 쓰기 **직전**
  after_ckpt    체크포인트 파일 쓰기 **직후**
종료: 각 지점에서 SIGKILL(자기 자신) — 셸 timeout 과 같은 '예외를 남길 기회조차 없는' 중단을 흉내 낸다.
"""
from __future__ import annotations

import json
import os
import signal
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))

import generation_rotation as GR          # noqa: E402
import auto_researcher as AR              # noqa: E402

FAULT = (os.environ.get("ROT_FAULT_AT") or "").strip()


def _note(tag, **kw):
    rec = dict(fault=tag, pid=os.getpid(), at=GR.now_s())
    rec.update(kw)
    try:
        sys.stdout.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
        sys.stdout.flush()
    except Exception:
        pass


def _kill(tag, **kw):
    _note(tag, **kw)
    os.kill(os.getpid(), signal.SIGKILL)


if FAULT == "after_eval":
    _orig_run_one = AR.run_one

    def run_one(*a, **k):
        out = _orig_run_one(*a, **k)
        _kill("after_eval", engine_status=(out or {}).get("status"), run_key=(out or {}).get("run_key"),
              tested=(out or {}).get("tested"))
        return out

    AR.run_one = run_one

elif FAULT == "after_step5":
    _orig_step = GR._step

    def _step(c, rid, no, name, status, detail):
        _orig_step(c, rid, no, name, status, detail)
        if int(no) == 5:
            _kill("after_step5", rotation_id=rid, step_name=name, step_status=status)
        return None

    GR._step = _step

elif FAULT in ("before_ckpt", "after_ckpt"):
    _orig_save = GR.save_checkpoint

    def save_checkpoint(state_dir, data, **kw):
        if FAULT == "before_ckpt":
            _kill("before_ckpt", rotation_id=(data or {}).get("rotation_id"),
                  deferred=(data or {}).get("deferred_steps"),
                  run_key=(data or {}).get("run_key"))
        ok = _orig_save(state_dir, data, **kw)
        _kill("after_ckpt", rotation_id=(data or {}).get("rotation_id"),
              deferred=(data or {}).get("deferred_steps"),
              run_key=(data or {}).get("run_key"), wrote=bool(ok))
        return ok

    GR.save_checkpoint = save_checkpoint


if __name__ == "__main__":
    _note("started", fault=FAULT or "none")
    rc = GR.main(sys.argv[1:])
    _note("finished", rc=rc)
    sys.exit(rc)
