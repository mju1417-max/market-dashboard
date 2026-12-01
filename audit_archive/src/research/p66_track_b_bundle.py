#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_b_bundle.py — 제66차 트랙B 백데이터 묶음 + GitHub 게시 가능성 실측.

- 게시 점검은 **읽기 전용**(`gh api` GET 만). push·저장소 생성·설정 변경 없음.
- 결과: research/.p66_track_b/github_check.json, research/evaluation_summaries/gpt_66th_track_b_20261123.json
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
OUT = ROOT / ".p66_track_b"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_66th_track_b_20261123.json"
KST = timezone(timedelta(hours=9))
REPO = "mju1417-max/market-dashboard"


def now_kst():
    return datetime.now(KST).replace(microsecond=0).isoformat()


def gh_json(*args):
    try:
        r = subprocess.run(["gh", "api", *args], capture_output=True, text=True, timeout=60)
        if r.returncode != 0:
            return {"error": (r.stderr or "").strip()[:300]}
        return json.loads(r.stdout)
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}"}


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def github_check():
    repo = gh_json(f"repos/{REPO}")
    contents = gh_json(f"repos/{REPO}/contents")
    dirs = {}
    for name in ("research/reports", "research/evaluation_summaries", "research/test_results", "data", "monitor"):
        v = gh_json(f"repos/{REPO}/contents/{name}")
        dirs[name] = ({"error": v.get("error")} if isinstance(v, dict) and v.get("error")
                      else {"n": len(v), "sample": [{"name": x["name"], "size": x["size"]} for x in v[:6]]})
    rate = gh_json("rate_limit")
    payload_like = {
        "repo": {k: repo.get(k) for k in ("full_name", "private", "size", "default_branch",
                                          "pushed_at", "created_at", "permissions")},
        "root_contents": ([{"name": x["name"], "type": x["type"], "size": x["size"]} for x in contents]
                          if isinstance(contents, list) else contents),
        "dirs": dirs,
        "rate_limit": (rate.get("rate") if isinstance(rate, dict) else rate),
    }
    # 게시 후보 크기
    arts = {}
    for p in (ROOT / "reports" / "gpt_66th_track_b_20261123.md",
              ROOT / "evaluation_summaries" / "gpt_66th_track_b_20261123.json",
              ROOT / "test_results" / "verify_p66_track_b_20261123.json"):
        arts[str(p.relative_to(ROOT))] = p.stat().st_size if p.exists() else None
    big = {}
    for p in (OUT / "close5.npy", OUT / "cumulative_ledger.db", OUT / "research_ledger.db"):
        big[str(p.relative_to(ROOT))] = p.stat().st_size if p.exists() else None
    panel_bytes = sum(f.stat().st_size for f in (ROOT / ".p65_track_b" / "panel").glob("part_*.parquet"))
    out = {
        "built_kst": now_kst(), "mode": "read_only(gh api GET)",
        "measured": payload_like,
        "limits_documented": {
            "file_warning_mib": 50, "file_block_mib": 100, "browser_upload_mib": 25,
            "repo_recommended_gib": 1, "repo_strong_recommended_gib": 5,
            "source": "https://docs.github.com/en/repositories/working-with-files/managing-large-files/about-large-files-on-github",
            "free_plan_private_repos": "개인 무료 계정도 비공개 저장소 무제한(기능 일부 제한) · GitHub Free는 공개 저장소만 Pages 배포 가능",
            "free_plan_source": "https://docs.github.com/en/get-started/learning-about-github/githubs-plans"},
        "candidate_files": arts,
        "excluded_large": {**big, ".p65_track_b/panel/*.parquet": panel_bytes},
        "veto": {"push_performed": False, "repo_created": False, "settings_changed": False},
        "verdict": {
            "publish_technically_possible": bool((repo.get("permissions") or {}).get("push")),
            "size_ok": all(v is not None and v < 100 * 1024 * 1024 for v in arts.values()),
            "raw_data_must_stay_out": panel_bytes > 100 * 1024 * 1024,
            "private_repo_recommended_when_edge_confirmed": True,
            "note": "권한 admin·파일 크기 여유 확인. 원자료·패널·DB는 100MiB 제한/저장소 비대화로 제외. "
                    "전략 수익구조가 드러나므로 수익성 확인 후에는 비공개 저장소 권고. 이번 회차 변경 0건."},
    }
    (OUT / "github_check.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    return out


def main():
    ghc = github_check()
    ece = jload(OUT / "ece_calibration.json", {})
    causal = jload(OUT / "causal_display.json", {})
    expect = jload(OUT / "exclusive_expectation.json", {})
    ledger = jload(OUT / "ledger_retention.json", {})
    query = jload(OUT / "query_check.json", {})
    events = jload(OUT / "c1_unique_events.json", {})
    port = jload(OUT / "c1_portfolio.json", {})
    verify = jload(ROOT / "test_results" / "verify_p66_track_b_20261123.json", {})

    def strip_ev(d):
        d = json.loads(json.dumps(d))
        for s in d.get("splits", {}).values():
            s.pop("_ev", None)
        return d

    bd = {
        "report_id": "gpt_66th_track_b_20261123",
        "generated_at_kst": now_kst(),
        "directive": "research/directives/gpt_66th_directive_20261123.md · 1부 P0 1~4 / P1 5~7 · 2부 3·4·5-A",
        "verdict_summary": {
            "ece_fixed_match_gpt": ece.get("correction_summary", {}).get("all_gpt_match"),
            "ece_after_fix": ece.get("correction_summary", {}).get("ece_after_fix"),
            "ece_before_fix": ece.get("correction_summary", {}).get("ece_before_fix"),
            "ledger_preservation_share": ledger.get("first_prediction_preservation", {}).get("preserved_share"),
            "ledger_duplicate_identical": ledger.get("duplicate_run", {}).get("identical"),
            "ledger_interrupt_resume_identical": ledger.get("interrupt_resume", {}).get("matches_full_build"),
            "exclusive_bias_pp": {k: v.get("old_vs_realized", {}).get("bias_pp")
                                  for k, v in expect.get("horizons", {}).items()},
            "c1_oos_events": events.get("splits", {}).get("OOS", {}).get("n_events"),
            "c1_oos_24h_net_pct": events.get("splits", {}).get("OOS", {}).get("24h_close", {}).get("net_mean_pct"),
            "c1_oos_72h_tp10sl5_net_pct": events.get("splits", {}).get("OOS", {}).get("72h_tp10sl5", {}).get("net_mean_pct"),
            "c1_row_level_65th": events.get("row_vs_event", {}).get("p65_row_level_OOS"),
            "promotion": port.get("promotion"),
            "github_publish_verdict": ghc.get("verdict"),
            "verify": {"pass": verify.get("pass"), "total": verify.get("total"),
                       "all_pass": verify.get("all_pass")},
        },
        "p0_3_1_ece": ece,
        "p0_3_2_causal_display": causal,
        "p0_3_3_ledger_retention": ledger,
        "p0_3_4_exclusive_expectation": expect,
        "p1_5_unique_events": strip_ev(events),
        "p1_6_portfolio": port,
        "p1_7_promotion": port.get("promotion"),
        "p2_5a_github": ghc,
        "p2_5a_query": query,
        "boundaries": {"auto_order": 0, "paid_service": 0, "new_scheduled_action": 0,
                       "source_deleted": 0, "p65_p64_unmodified": True,
                       "push_performed": False},
        "artifacts": {str(p.relative_to(ROOT)): p.stat().st_size
                      for p in sorted(OUT.glob("*.json")) + sorted(ROOT.glob("p66_track_b_*.py"))},
    }
    BACKDATA.write_text(json.dumps(bd, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"backdata": str(BACKDATA), "bytes": BACKDATA.stat().st_size,
                      "github": ghc.get("verdict")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
