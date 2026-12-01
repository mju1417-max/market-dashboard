#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/prod_panel_drain.py — KR·US 연구 패널 적재 백로그를 **회차 상한과 무관하게** 한 번에 따라잡는다.

왜 필요한가
  `production_connected` 의 rotate 회차는 셸 60초 상한 안에서 10~32초만 쓴다. 그런데 단계가 멈춰
  있던 동안(2026-11-25~29) 쌓인 백로그는 KR 약 1일치·US 약 2일치로, 회차 예산 몇 배에 해당한다.
  이 상태에서는 rotate 가 계속 `ingest_partial` 로 끝나고(4일 정지의 원인) 272 격자 평가도 못 돈다.
  이 스크립트는 auto_researcher 의 **증분 적재기(AR.ingest)** 를 그대로 쓰되, 예산을 길게 줘서
  체크포인트를 끝까지 민다. 적재 위치·유니버스·필터는 운영 회차와 같은 함수를 쓴다.

지키는 경계
  · 쓰기 대상은 `--db` 원장(research_panel·ingest_checkpoint) 하나뿐. 운영 1분봉 DB 는 mode=ro.
  · `knowledge.db.rotation.lock` flock 을 잡고 돌아, 예약 회차의 rotate 와 겹치지 않는다(겹치면 그 회차는 busy_skip).
  · AI 호출 0(순수 파이썬). 과거 봉은 패널(모델 학습 표본)에만 들어가고 Shadow 신호로 소급 기록되지 않는다.

사용
  python3 research/prod_panel_drain.py --db scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db \
      --markets KR,US --step 40 --total 240
"""
from __future__ import annotations

import argparse
import datetime as _dt
import fcntl
import json
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import auto_researcher as AR        # noqa: E402
import production_connected as PC   # noqa: E402

KST = _dt.timezone(_dt.timedelta(hours=9))


def _f(t):
    return _dt.datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d %H:%M") if t else None


def main(argv=None):
    ap = argparse.ArgumentParser(description="KR·US 연구 패널 적재 백로그 따라잡기(0원)")
    ap.add_argument("--db", required=True, help="지식 원장(knowledge.db)")
    ap.add_argument("--markets", default="KR,US")
    ap.add_argument("--step", type=float, default=40.0, help="한 번의 AR.ingest 예산(초)")
    ap.add_argument("--total", type=float, default=240.0, help="이 실행 전체 예산(초)")
    ap.add_argument("--lock-wait", type=float, default=90.0, help="flock 대기 상한(초)")
    a = ap.parse_args(argv)

    db = Path(a.db).resolve()
    markets = [m.strip().upper() for m in a.markets.split(",") if m.strip()]
    t_all0 = time.monotonic()
    lock_path = Path(str(db) + ".rotation.lock")
    lock_fh = open(lock_path, "a+")
    waited = 0.0
    while True:                                  # 예약 회차 rotate 와 겹치지 않게 잡는다
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError:
            if waited >= a.lock_wait:
                print(json.dumps(dict(status="lock_busy", waited_sec=round(waited, 1)),
                                 ensure_ascii=False))
                return 3
            time.sleep(2.0)
            waited += 2.0
    out = dict(status="ok", db=str(db), markets={})
    try:
        c = AR.connect(db)
        for m in markets:
            t0 = time.monotonic()
            syms = PC.universe_symbols(m, 60, db_path=str(db))
            AR.set_universe({m: syms})
            conn = AR.op_conn(m)
            before = AR.get_ckpt(c, m, "panel") or {}
            rows0 = c.execute("select count(*) from research_panel where market=?", (m,)).fetchone()[0]
            steps, total_new, done, last = 0, 0, False, None
            try:
                while time.monotonic() - t_all0 < a.total:
                    r = AR.ingest(c, conn, m, time.monotonic() + a.step, lambda *x: None)
                    steps += 1
                    total_new += int(r.get("new") or 0)
                    done = bool(r.get("done"))
                    if done:
                        break
                    if r.get("resume_at") is None:      # 더 진행할 것이 없음(백필 미완 등)
                        last = r
                        break
            finally:
                conn.close()
            after = AR.get_ckpt(c, m, "panel") or {}
            rows1 = c.execute("select count(*) from research_panel where market=?", (m,)).fetchone()[0]
            pmax = c.execute("select max(bar_ts) from research_panel where market=?", (m,)).fetchone()[0]
            bl = PC._panel_backlog(m, str(db))
            out["markets"][m] = dict(symbols=len(syms), steps=steps, done=done,
                                     new_rows=total_new, panel_rows=[rows0, rows1],
                                     ckpt_before=_f(before.get("last_bar_ts")),
                                     ckpt_after=_f(after.get("last_bar_ts")),
                                     panel_max=_f(pmax),
                                     backlog_sec_after=bl.get("backlog_sec"),
                                     backlog_min_after=(
                                         round((bl.get("backlog_sec") or 0) / 60.0, 1)),
                                     sec=round(time.monotonic() - t0, 1))
        c.close()
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        lock_fh.close()
    out["sec"] = round(time.monotonic() - t_all0, 1)
    print(json.dumps(out, ensure_ascii=False, default=str))
    return 0 if all(v.get("done") for v in out["markets"].values()) else 2


if __name__ == "__main__":
    sys.exit(main())
