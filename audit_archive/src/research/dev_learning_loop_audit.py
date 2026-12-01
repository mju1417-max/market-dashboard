#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/dev_learning_loop_audit.py — auto_researcher 학습 순환 실측(18차 P0-4 → 19차 갱신).

18차 때는 "DEV 고정 + 매 회차 같은 272개 재평가"를 **문제로** 측정했다. 19차 운영반영으로
DEV 는 확장(롤링)되고 실행 키는 DEV **내용** 해시가 됐으므로, 이 감사는 이제 그 **작동**을 잰다.

무엇을 확인하나(추정 금지, 전부 DB·코드 원문에서)
  ① DEV/HOLD 국면과 세대(panel_generation·split_cycle·holdout_history)
  ② 세대 비교 — 과거 DEV(11-16~17, 14,053행)와 현재 DEV(확장)의 행·종목·기간, 후보 변화
  ③ 내용 기반 중복 억제 — data_sig 별 run 1개·candidate_trials ≤272행, 같은 입력 재실행 시 +0행
  ④ 과거 세대 보존 — research_panel_archive · 기존 candidate_trials/strategy_registry 불변
  ⑤ 코드 근거(확장 분할·내용 해시·아카이브·자동 롤) 원문 인용

사용: python3 research/dev_learning_loop_audit.py [--runs 8] [--json research/dev_learning_loop_audit_20261120.json]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import auto_researcher as AR          # noqa: E402

LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
CHK = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "check.sh"
OLD_DEV_ROWS = 14053                  # 18차 시점 DEV(2026-11-16~17) 행 수 — 보존 비교 기준


def line_of(path: Path, pat: str, after=0):
    """코드 원문 인용 — 패턴이 처음 나오는 줄과 그 줄 번호(증거로 그대로 싣는다)."""
    lines = path.read_text(encoding="utf-8").splitlines()
    for i, ln in enumerate(lines):
        if pat in ln and i >= after:
            return dict(lineno=i + 1, text=ln.strip()[:200])
    return dict(lineno=None, text=None)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=8)
    ap.add_argument("--json", default=str(R / "dev_learning_loop_audit_20261120.json"))
    a = ap.parse_args(argv)
    c = sqlite3.connect("file:%s?mode=ro" % LEDGER, uri=True)
    meta = dict(c.execute("select key, value from research_meta where market='UP'").fetchall())
    cols = {r[1] for r in c.execute("PRAGMA table_info(research_runs)")}
    has_sig = "data_sig" in cols
    runs = c.execute(
        "select run_key, started_at, finished_at, status, n_new_rows, n_panel_total, n_dev_rows,"
        " n_dev_days, n_tested, n_passed, base_rate, "
        + ("data_sig, panel_gen" if has_sig else "NULL, NULL")
        + " from research_runs where market='UP' order by finished_at desc, rowid desc limit ?",
        (a.runs,)).fetchall()
    out_runs = []
    for r in runs:
        key = r[0]
        trials = c.execute("select count(*), count(distinct candidate_key) from candidate_trials"
                           " where run_key=?", (key,)).fetchone()
        sig = c.execute("select group_concat(candidate_key||':'||coalesce(n_sel,'')||':'||"
                        "coalesce(precision,'')||':'||coalesce(binom_p,''), '|')"
                        " from (select * from candidate_trials where run_key=? order by candidate_key)",
                        (key,)).fetchone()[0] or ""
        out_runs.append(dict(run_key=key, started=r[1], finished=r[2], status=r[3],
                             n_new_rows=r[4], n_panel_total=r[5], n_dev_rows=r[6],
                             n_dev_days=r[7], n_tested=r[8], n_passed=r[9], base_rate=r[10],
                             data_sig=r[11], panel_gen=r[12],
                             trials_rows=trials[0], trials_candidates=trials[1],
                             metrics_sig=hashlib.sha1(sig.encode()).hexdigest()[:16]))
    # 세대 표
    gens = [dict(zip(["market", "gen", "panel_version", "data_sig", "dev_start", "dev_end",
                      "hold_start", "hold_end", "n_dev_rows", "n_dev_symbols", "n_trials",
                      "n_passed", "n_frozen", "note", "created_at"], r))
            for r in c.execute("select * from research_generations where market='UP' order by gen")]
    arch = [dict(gen=r[0], rows=r[1], days=r[2])
            for r in c.execute("select gen, count(*), count(distinct day_i) from research_panel_archive"
                               " where market='UP' group by gen order by gen")]
    # 현재 DEV 실측 + 내용 해시 재현
    d0 = int(meta.get("dev_day_i_start", 0))
    d1 = int(meta.get("dev_day_i_end", 0))
    dh = AR.dev_content_hash(c, "UP", d0, d1)
    dev_rows = c.execute("select count(*) from research_panel where market='UP' and day_i between ? and ?",
                         (d0, d1)).fetchone()[0]
    dev_syms = c.execute("select count(distinct symbol) from research_panel where market='UP'"
                         " and day_i between ? and ?", (d0, d1)).fetchone()[0]
    after = c.execute("select count(*) from research_panel where market='UP' and day_i > ?",
                      (d1,)).fetchone()[0]
    old = c.execute("select count(*) from research_runs where market='UP' and n_dev_rows=?",
                    (OLD_DEV_ROWS,)).fetchone()[0]
    old_trials = c.execute("select count(*) from candidate_trials where run_key in"
                           " (select run_key from research_runs where market='UP' and n_dev_rows=?)",
                           (OLD_DEV_ROWS,)).fetchone()[0]
    cnt = {t: c.execute("select count(*) from %s" % t).fetchone()[0]
           for t in ("research_panel", "research_panel_archive", "research_generations",
                     "candidate_trials", "research_runs", "holdout_ledger", "strategy_registry")}
    # 중복 억제: 같은 data_sig 로 두 번 평가됐는가
    dup_sig = [dict(data_sig=k, n=N) for k, N in c.execute(
        "select coalesce(data_sig, run_key), count(*) from research_runs where market='UP'"
        " group by coalesce(data_sig, run_key) having count(*) > 1")]
    over272 = [r[0] for r in c.execute(
        "select run_key from (select run_key, count(*) n from candidate_trials group by run_key)"
        " where n > 272")]
    c.close()

    # 현재 DEV 입력으로 data_sig 를 다시 계산해 최신 run 과 일치하는지(내용 해시 재현성)
    recomputed_sig = None
    latest = out_runs[0] if out_runs else {}
    if latest.get("data_sig"):
        label_def = f"lab=+{AR.TP_PCT:.0f}%/-{abs(AR.SL_PCT):.0f}%|hold={AR.HOLD}min|net_d0"
        recomputed_sig = hashlib.sha1("|".join([
            AR.PANEL_VERSION, AR.GRID_VERSION, AR.ENGINE_VERSION, label_def,
            f"{meta.get('dev_start')}~{meta.get('dev_end')}", f"rows={dh['n_rows']}",
            f"content={dh['content']}", f"syms={dh['symbols']}({dh['n_symbols']})",
            f"budget={AR.BUDGET_PER_DAY}|cd={AR.COOLDOWN_SEC}",
            json.dumps(AR.GATE, sort_keys=True)]).encode()).hexdigest()[:16]
    doc = dict(
        dev_window=dict(day_i=[d0, d1], dev_start=meta.get("dev_start"), dev_end=meta.get("dev_end"),
                        hold_start=meta.get("hold_start"), hold_end=meta.get("hold_end"),
                        split_version=meta.get("split_version"), split_cycle=meta.get("split_cycle"),
                        split_frozen_at=meta.get("split_frozen_at"),
                        holdout_history=json.loads(meta.get("holdout_history") or "[]"),
                        panel_generation=int(meta.get("panel_generation", 1) or 1),
                        panel_archived_gen=meta.get("panel_archived_gen"),
                        panel_repanel_at=meta.get("panel_repanel_at")),
        dev_content=dh, panel_rows_dev=dev_rows, panel_symbols_dev=dev_syms,
        panel_rows_after_dev=after,
        runs=out_runs,
        generations=gens, archive=arch,
        duplicate_data_sigs=dup_sig, runs_over_272=over272,
        old_generation=dict(dev_rows=OLD_DEV_ROWS, runs=old, trials_rows=old_trials,
                            preserved=(old > 0 and old_trials == old * 272)),
        latest_sig_recomputed=recomputed_sig,
        latest_sig_matches=(recomputed_sig == latest.get("data_sig")) if recomputed_sig else None,
        counts=cnt,
        code=[
            dict(where="auto_researcher.py:분할 고정(meta 있으면 유지)", **line_of(Path(AR.__file__), 'if not force and meta_get(c, code, "split_version")')),
            dict(where="auto_researcher.py:DEV day_i 저장", **line_of(Path(AR.__file__), 'meta_set(c, code, "dev_day_i_start"')),
            dict(where="auto_researcher.py:자동 국면 갱신(완결일 기준)", **line_of(Path(AR.__file__), "def maybe_roll_split")),
            dict(where="auto_researcher.py:새 HOLD는 이전 HOLD 이후만", **line_of(Path(AR.__file__), "hold_days[0][0] <= h1")),
            dict(where="auto_researcher.py:DEV 내용 해시", **line_of(Path(AR.__file__), "def dev_content_hash")),
            dict(where="auto_researcher.py:입력 식별자=내용 해시", **line_of(Path(AR.__file__), "data_sig = hashlib.sha1(")),
            dict(where="auto_researcher.py:같은 입력이면 재평가 생략", **line_of(Path(AR.__file__), 'prev and prev[0] in ("completed", "no_dev_change")')),
            dict(where="auto_researcher.py:패널 세대 아카이브", **line_of(Path(AR.__file__), "def archive_panel")),
            dict(where="auto_researcher.py:재패널(체크포인트 되감기)", **line_of(Path(AR.__file__), "def repanel")),
            dict(where="auto_researcher.py:경계 1봉 수리(121봉 허용)", **line_of(Path(AR.__file__), "if Ls < 61 + HOLD")),
            # 25차: 예약 실행이 generation_rotation.py 로 바뀌어도 같은 인자 계열을 가리키게 한다.
            dict(where="🔬 check.sh:스케줄 실행 인자", **line_of(CHK, "--market upbit --budget")),
        ])
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in doc.items() if k not in ("runs", "code")},
                     ensure_ascii=False, indent=1))
    print("saved", a.json)
    return 0


if __name__ == "__main__":
    sys.exit(main())
