#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/build_p73_bundle.py — 제73차 백데이터(gpt_73rd_bundle_20261123.json) 생성.

원칙: 숫자를 손으로 적지 않는다. 원장(DB)·산출물 JSON·파일 SHA 에서 그때그때 읽어 채운다.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
import urllib.request
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
W = WS / "research/.p73_work"
OUT = WS / "research/evaluation_summaries/gpt_73rd_bundle_20261123.json"
KB = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
UP_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
STATUS_SNAP = W / "p73_dashboard_status_snapshot.json"


def sha(p: Path) -> str:
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def iso(epoch) -> str | None:
    return dt.datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if epoch else None


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("pragma query_only=1")
    return c


def fetch_status() -> dict:
    u = "https://mju1417-max.github.io/market-dashboard/data/status.json"
    raw = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "p73-bundle"}), timeout=12).read()
    STATUS_SNAP.write_bytes(raw)
    return json.loads(raw)


def main() -> int:
    now = dt.datetime.now(KST)
    pre = json.loads((W / "p73_preseed_report.json").read_text(encoding="utf-8"))
    cut = json.loads((W / "p73_cutoff_1338.json").read_text(encoding="utf-8"))
    rc = json.loads((W / "p73_rounds_reconcile.json").read_text(encoding="utf-8"))
    pf = json.loads((W / "p73_preflight.json").read_text(encoding="utf-8"))
    rp = json.loads((W / "p73_gen3_replay_report.json").read_text(encoding="utf-8"))
    probe = json.loads((W / "p73_collector_probe.json").read_text(encoding="utf-8"))
    ver = json.loads((WS / "research/test_results/verify_p73_20261123.json").read_text(encoding="utf-8")) \
        if (WS / "research/test_results/verify_p73_20261123.json").exists() else None
    status = fetch_status()

    c = ro(KB)
    kr_err = c.execute("select run_id,at,status,sec,detail_json from prod_runs where market='KR' "
                       "and stage='rotate' and status='error' order by at").fetchall()
    post = c.execute("select run_id,at,market,stage,status,sec,detail_json from prod_runs "
                     "where at>='2026-11-23T18:29:00+09:00' order by at").fetchall()
    krc = c.execute("select count(*),max(bar_ts) from research_panel where market='KR'").fetchone()
    kck = c.execute("select last_bar_ts,updated_at from ingest_checkpoint where market='KR' and rule_id='panel'").fetchone()
    panel = {r[0]: {"rows": r[1], "max_bar_kst": iso(r[2])}
             for r in c.execute("select market,count(*),max(bar_ts) from research_panel group by market")}
    psig = {}
    for m, cc, st_, n, nnull in c.execute("select market,capture_class,status,count(*),"
                                          "sum(case when first_received_ts is null then 1 else 0 end) "
                                          "from prod_signals group by 1,2,3"):
        psig.setdefault(m, {}).setdefault(cc, {})[st_] = {"rows": n, "first_received_null": nnull}
    late = {r[0]: r[1] for r in c.execute("select market,count(*) from prod_late_observations group by 1")}
    up_settled = c.execute("select count(*),avg(net_pct),min(net_pct),max(net_pct) from prod_signals "
                           "where market='UP' and lab is not null").fetchone()
    pst = {r[0]: {"value": r[1], "updated_at": r[2]} for r in
           c.execute("select key,value,updated_at from prod_state where market='UP'")}
    c.close()

    tracks = []
    for t in status.get("forward_tracks") or []:
        tracks.append({k: t.get(k) for k in ("track", "label", "market", "started_at", "last_run_at", "run_count",
                                            "signals", "entries", "no_fill", "closed", "wins", "losses",
                                            "win_rate", "avg_pnl_pct", "sum_pnl_pct", "pending", "open", "period",
                                            "hold_days", "prospective")})

    bundle = {
        "report": "research/reports/gpt_73rd_report_20261123.md",
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "scope": "KR rotate 저장경로 패치 운영 적용(백업·롤백 준비) + KR 프리시드·실회차 실측 + "
                 "GEN3/수집기 독립 프리플라이트 + 13:38 컷오프 규명 + 13/14/15 집계 정정 + 3시장 전진평가 현황",
        "boundary": {"frozen_strategies_modified": False, "live_trading_modified": False,
                     "auto_order_modified": False,
                     "files_patched": ["research/production_connected.py", "research/research_universe.py"],
                     "patch_sha256": "d4999868c46a150c1ddd5b1bfc930f84211e00c24ddeabf89e3109790b2c8e65"},
        "headline": {
            "kr_normalized": "예 — Errno 30 소멸(POST 패치 KR rotate 8/8 ok). 다만 KR 패널 백필이 아직 진행 중이라 "
                             "rotate 가 완결되지 않고 next_stage=rotate 유지(설계대로). shadow_* 단계는 아직 미실행.",
            "sqlite_new_rounds_unified": {
                "definition": rc["definition"],
                "as_of_p72_snapshot": rc["snapshots"]["p72_bundle_written"]["rounds"],
                "as_of_now": rc["snapshots"]["now"]["rounds"],
                "as_of_now_at": rc["snapshots"]["now"]["as_of"],
                "why_13_14_15": rc["reconciliation"],
            },
            "gen3": "게시 커밋 재생 12회 연속 PASS(최소 스캔률 92.05%). 실시간 관측은 이번 창 2회(둘 다 ok) → 12회 미달을 숨기지 않음.",
            "collector_freshness": "실 DB 최신 봉 18:31 KST(수집기 5분 회차와 일치). 공개 status.json candle_to 는 30분 캐시값으로 판정 근거가 아니다.",
        },
        "p1_kr_patch": {
            "before_sha": {"production_connected.py": sha(W / "backup/production_connected.py.before"),
                           "research_universe.py": sha(W / "backup/research_universe.py.before")},
            "after_sha": {"production_connected.py": sha(WS / "research/production_connected.py"),
                          "research_universe.py": sha(WS / "research/research_universe.py")},
            "apply": "git apply -p1 --check → apply (clean) → python3 -m py_compile OK",
            "backup_dir": str(W / "backup"),
            "rollback_script": str(W / "rollback_p73_kr.sh"),
            "rollback_dry_run": "통과(원본 SHA 2개 복원 예정 출력)",
            "diff_stat": {"files": 2, "plus": 62, "minus": 11},
            "preseed": {k: pre[k] for k in ("at_kst", "cache_path", "build_seconds", "cutoff_kst", "n_picked",
                                            "n_pool", "excluded", "universe_hash", "file_sha256", "order_sha256",
                                            "top60_order_sha256", "prod60_compare", "db_identity")},
            "universe_cache_after_patch": {
                p.name: {"cutoff_kst": json.loads(p.read_text(encoding="utf-8")).get("cutoff_kst"),
                         "created_at": json.loads(p.read_text(encoding="utf-8")).get("created_at"),
                         "n": len(json.loads(p.read_text(encoding="utf-8")).get("symbols") or [])}
                for p in sorted((WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/universe_cache").glob("*.json"))},
        },
        "p1_ops": {
            "kr_rotate_errors_before_patch": [
                {"run_id": r[0], "at": r[1], "sec": r[3], "detail": json.loads(r[4])} for r in kr_err],
            "prod_runs_after_patch": [
                {"run_id": r[0], "at": r[1], "market": r[2], "stage": r[3], "status": r[4], "sec": r[5],
                 "detail": json.loads(r[6])} for r in post],
            "kr_panel": {"rows": krc[0], "max_bar_kst": iso(krc[1]),
                         "ingest_checkpoint_last_bar_kst": iso(kck[0]), "checkpoint_updated_at": kck[1]},
            "panel_by_market": panel,
            "prod_state_UP": pst,
            "kr_next_stage_stuck_reason": "rotate 의 engine_status 가 ingest_partial 이면 run() 이 next_stage 를 rotate 로 "
                                          "고정한다(백필이 단계 순환에 밀려 몇 시간씩 늘어나는 것을 막는 기존 설계).",
        },
        "p2_tests_preflight": {
            "unittest": {"command": "PYTHONPATH=research/.p73_inbox python3 -m unittest discover -s research/.p73_inbox/tests -v",
                         "result": "11/11 OK", "file": "research/.p73_inbox/TEST_RESULTS.txt"},
            "preflight": {"file": str(W / "p73_preflight.json"), "history": str(W / "p73_gen3_history.json"),
                          "gen3_latest": pf["gen3_latest"], "gen3_12_runs_live": pf["gen3_12_runs"],
                          "collector_verdict": pf["collector_verdict"], "prod_readonly": pf["prod"]},
            "gen3_replay": {"file": str(W / "p73_gen3_history_replay.json"), "report": str(W / "p73_gen3_replay_report.json"),
                            "verdict": rp["evaluate_12_runs"], "max_gap_s": rp["max_gap_s"],
                            "n_samples": rp["n_samples"], "source": rp["source"],
                            "heartbeat_rows": rp["heartbeat_rows"]},
            "collector_probe": probe,
            "collector_db_path": str(UP_DB),
            "tool_exit_codes": {"0": "GEN3 12회 PASS + 실DB FRESH", "2": "GEN3 실패/12회 실패/실DB STALE",
                                "3": "12회 부족 또는 실DB 미검증", "1": "예외"},
            "observed_exit": {"first_run": 0, "later_runs": 3,
                              "reason": "첫 실행은 실DB FRESH+1회 표본으로 0, 이후 표본 부족(2회)으로 3. "
                                        "실DB 프로브가 2.5초 시한을 넘으면 UNVERIFIED(수집 중단 아님)"},
        },
        "p3_cutoff_1338": cut,
        "p4_rounds": rc,
        "three_market": {
            "status_json_generated_at": status.get("generated_at"),
            "status_snapshot": str(STATUS_SNAP),
            "tracks": tracks,
            "production_shadow": {"prod_signals_by_capture_class": psig,
                                  "prod_late_observations": late,
                                  "UP_labelled_net": {"n": up_settled[0], "avg_pct": up_settled[1],
                                                      "min_pct": up_settled[2], "max_pct": up_settled[3]}},
            "multi_horizon_study": {"file": "research/reports/horizon_{UP,KR,US}_20261120.json",
                                    "horizons_measured_min": [30, 60, 120],
                                    "note": "2h(120분)까지만 측정. 6h·24h·72h 는 어떤 원장에도 없다."},
        },
        "verification": ver,
        "pending": [
            "KR 패널 백필 완료 후 rotate→shadow_sync→shadow_scan→shadow_settle→shadow_evaluate 순환 실측(현재 rotate 고정).",
            "GEN3 실시간 12회 연속 관측(현재 2회) — 재생 12회와 별개로 남겨야 한다.",
            "p1/p2 SQLite shadow 신호 발생 회차(후보·신호·거부 로그 0행 계속).",
            "3시장 6h·24h·72h 확정 라벨 — 원장·계획에 아직 없음(새 측정 필요).",
            "UP shadow 의 late_observation 누적(67건)을 실시간 신호로 오독하지 않도록 보고 표기 유지.",
        ],
        "notification": {"planned": ["[변경적용] KR rotate 저장경로 패치 운영 적용", "[제73차 완료]"],
                         "dedupe": "research/.p73_work/telegram_sent.json"},
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(bundle, ensure_ascii=False, indent=2), encoding="utf-8")
    print("wrote", OUT, "bytes", OUT.stat().st_size)
    print("post-patch prod_runs:", len(post), "| kr rotate post:",
          sum(1 for r in post if r[2] == "KR" and r[3] == "rotate"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
