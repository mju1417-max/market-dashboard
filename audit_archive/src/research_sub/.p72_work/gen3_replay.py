#!/usr/bin/env python3
"""GEN3 12개 서로 다른 실회차 추적 — (a) 공개 저장소에 실제 게시된 status.json 스냅숏 재생
(b) 이번 창에서의 실시간 폴링. 둘을 분리해 기록한다.

재생(replay)은 각 스냅숏의 generated_at/커밋 시각을 '그 시점의 now'로 두고
p72_ops_preflight.extract_sample 을 그대로 호출한다(같은 판정 규칙).
"""
from __future__ import annotations

import json
import subprocess
import sys
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

W = Path(__file__).resolve().parent
sys.path.insert(0, str(W.parent / ".p72_inbox"))
import p72_ops_preflight as P  # noqa: E402

KST = timezone(timedelta(hours=9))
REPO = "mju1417-max/market-dashboard"
OUT = W / "p72_gen3_replay.json"


def commits(per_page=30):
    p = subprocess.run(["gh", "api",
                        f"repos/{REPO}/commits?path=data/status.json&per_page={per_page}",
                        "--jq", r'.[] | [.sha, .commit.committer.date] | @tsv'],
                       capture_output=True, text=True)
    if p.returncode != 0:
        raise SystemExit("gh api failed: " + p.stderr[-400:])
    out = []
    for line in p.stdout.strip().splitlines():
        sha, at = line.split("\t")
        out.append((sha, datetime.fromisoformat(at.replace("Z", "+00:00")).astimezone(KST)))
    return out


def fetch(sha: str) -> dict | None:
    url = f"https://raw.githubusercontent.com/{REPO}/{sha}/data/status.json"
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            return json.loads(r.read(3_000_000).decode())
    except Exception:
        return None


def replay(list_n=16):
    rows = []
    for sha, at in commits(30):
        st = fetch(sha)
        if not st:
            continue
        s900 = P.extract_sample(st, now=at, max_candle_age_s=900)
        s1800 = P.extract_sample(st, now=at, max_candle_age_s=1800)
        rows.append(dict(sha=sha[:10], published_at=at.isoformat(), generated_at=st.get("generated_at"),
                         run_id=s900.get("run_id"), scanned=s900.get("scanned"),
                         universe=s900.get("universe"), ratio=s900.get("scan_ratio"),
                         seed_ok=s900.get("seed_ok"), truncated=s900.get("truncated"),
                         candle_to=s900.get("candle_to"),
                         candle_lag_s=(P.parse_time(s900.get("at")) - P.parse_time(s900.get("candle_to"))).total_seconds()
                         if s900.get("candle_to") and s900.get("at") else None,
                         errors_900=s900.get("errors"), errors_1800=s1800.get("errors"),
                         run_count=s900.get("run_count")))
    rows.sort(key=lambda r: r["run_id"] or "")
    # run_id 중복 제거(같은 회차가 두 번 게시된 경우)
    by_run = {}
    for r in rows:
        if r.get("run_id"):
            by_run[r["run_id"]] = r
    uniq = [by_run[k] for k in sorted(by_run)]
    last12 = uniq[-12:]

    def hist(samples, key):
        return dict(schema=1, samples=[dict(ok=not s[key], errors=s[key], run_id=s["run_id"],
                                            scan_ratio=s["ratio"], scanned=s["scanned"],
                                            universe=s["universe"], seed_ok=s["seed_ok"],
                                            truncated=s["truncated"], at=s["generated_at"],
                                            candle_to=s["candle_to"])
                                       for s in samples])

    v900 = P.evaluate_12_runs(hist(last12, "errors_900"))
    v1800 = P.evaluate_12_runs(hist(last12, "errors_1800"))
    # 스캔·시드 조건만 본 판정(수집봉 신선도 게이트 제외)
    core = [{k: v for k, v in s.items()} for s in last12]
    core_bad = [s["run_id"] for s in last12
                if s["seed_ok"] is not True or s["truncated"] is True
                or (s["ratio"] or 0) < 0.90]
    return dict(n_fetched=len(rows), n_unique_runs=len(uniq), window=last12,
                verdict_default_gate=v900, verdict_candle1800=v1800,
                core_failures=core_bad, core_pass=(len(core_bad) == 0),
                gaps_s=[(P.parse_time(b["run_id"]) - P.parse_time(a["run_id"])).total_seconds()
                        for a, b in zip(last12, last12[1:])])


def main():
    res = replay()
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items() if k != "window"}, ensure_ascii=False, indent=1))
    print("\n--- window ---")
    for s in res["window"]:
        print(s["run_id"], s["scanned"], "/", s["universe"], round(s["ratio"] or 0, 4),
              "seed", s["seed_ok"], "trunc", s["truncated"], "lag", s["candle_lag_s"],
              "err900", s["errors_900"])


if __name__ == "__main__":
    main()
