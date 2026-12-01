#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/p73_gen3_replay.py — 제73차: **공개 커밋 이력 재생**으로 GEN3 연속 회차를 집계.

무엇을 하나
  공개 대시보드 저장소(mju1417-max/market-dashboard)의 `data/status.json` 커밋 이력에서
  최근 발행본을 가져와, `p73_ops_preflight.extract_sample()` 로 **그 발행 시각 기준**으로 판정한다.
  회차 키는 preflight 와 동일하게 `last_run_at`(run_id) 이며, 같은 회차가 여러 번 발행돼도 1회로 센다.

왜 따로 남기나
  HANDOFF_P73 §3: "연속 12회는 last_run_at 으로 고유 회차를 집계. 단 GitHub 과거 커밋 재생은
  실시간 연속 관측과 별개로 구분." → 이 파일은 **재생(replay)** 이며, 이번 세션의 **실시간 관측(live)**
  표본은 `p73_gen3_history.json` 에 따로 쌓인다. 두 수치를 섞어 '실시간 12회'라고 말하지 않는다.

읽기 전용: 공개 HTTPS GET 만 한다. 저장소·대시보드·원장을 고치지 않는다.
"""
from __future__ import annotations

import json
import sys
import urllib.request
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research/.p73_inbox"))
import p73_ops_preflight as P  # noqa: E402

REPO = "mju1417-max/market-dashboard"
PATH = "data/status.json"
OUT = WS / "research/.p73_work/p73_gen3_history_replay.json"
OUT_REPORT = WS / "research/.p73_work/p73_gen3_replay_report.json"
UA = {"User-Agent": "p73-readonly-audit", "Accept": "application/vnd.github+json"}


def get(url: str, raw: bool = False):
    req = urllib.request.Request(url, headers=UA if not raw else {"User-Agent": UA["User-Agent"]})
    with urllib.request.urlopen(req, timeout=12) as r:
        body = r.read()
    return body if raw else json.loads(body.decode("utf-8"))


def main() -> int:
    n_commits = int(sys.argv[1]) if len(sys.argv) > 1 else 18
    commits = get(f"https://api.github.com/repos/{REPO}/commits?path={PATH}&per_page={n_commits}")
    rows = []
    for c in commits:
        sha = c["sha"]
        if OUT.exists():
            pass
        try:
            st = json.loads(get(f"https://raw.githubusercontent.com/{REPO}/{sha}/{PATH}", raw=True))
        except Exception as e:  # 발행본 하나가 깨져도 나머지로 판정한다
            rows.append({"sha": sha[:10], "commit_at": c["commit"]["committer"]["date"],
                         "fetch_error": f"{type(e).__name__}: {e}"})
            continue
        gen_at = P.parse_time(st.get("generated_at"))
        s = P.extract_sample(st, now=gen_at) if gen_at else {"ok": False, "errors": ["bad_generated_at"]}
        P.update_history(OUT, s)
        rows.append({"sha": sha[:10], "commit_at": c["commit"]["committer"]["date"],
                     "generated_at": st.get("generated_at"), "run_id": s.get("run_id"),
                     "ok": s.get("ok"), "errors": s.get("errors"),
                     "scanned": s.get("scanned"), "universe": s.get("universe"),
                     "scan_ratio": s.get("scan_ratio"), "seed_ok": s.get("seed_ok"),
                     "candle_to": s.get("candle_to")})
    hist = json.loads(OUT.read_text(encoding="utf-8"))
    runs = P.evaluate_12_runs(hist)
    gaps = []
    times = [P.parse_time(x["run_id"]) for x in hist["samples"]]
    gaps = [(b - a).total_seconds() for a, b in zip(times, times[1:])]
    rep = {
        "repo": REPO, "path": PATH, "source": "github_commit_replay (실시간 관측과 구분)",
        "n_commits_fetched": len(commits), "n_samples": len(hist["samples"]),
        "evaluate_12_runs": runs,
        "run_id_gaps_s": gaps,
        "max_gap_s": max(gaps) if gaps else None,
        "min_scan_ratio": min((s["scan_ratio"] for s in hist["samples"]), default=None),
        "heartbeat_rows": rows,
        "note": "재생 표본은 발행 시각 기준으로 판정했고 실제 수집기 DB 신선도는 재생 대상이 아니다"
                "(그 시점 DB는 남아 있지 않다).",
    }
    OUT_REPORT.write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in rep.items() if k != "heartbeat_rows"}, ensure_ascii=False, indent=2))
    print("--- rows ---")
    for r in rows:
        print(r["sha"], r.get("generated_at"), r.get("run_id"), "ok=", r.get("ok"),
              "ratio=", r.get("scan_ratio"), r.get("errors") or "")
    return 0


if __name__ == "__main__":
    sys.exit(main())
