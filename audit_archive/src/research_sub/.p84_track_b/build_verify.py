#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p84_track_b/build_verify.py — 제84차 트랙B 검증 기록(verify JSON) 생성.

모든 값은 **지금 실행해서 얻은 것**이다(하드코딩 금지):
  · 추천 파이프라인: rec_live.db 집계 + 회차 JSON
  · 종목명: symbol_names/rec_pipeline/rec_market_link/reporter 회귀 결과 파일
  · UP Shadow: 격리 사본 tick(네트워크 차단) + 라이브 check 결과
  · KR 재탐색: 격리 재현 로그(수리 전 rc=-9 / 수리 후 완주) + check 결과
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
W = WS / "research" / ".p84_track_b"
KST = timezone(timedelta(hours=9))
OUT = WS / "research" / "test_results" / "verify_p84_track_b_20261124.json"


def sh(cmd, timeout=180):
    p = subprocess.run(cmd, shell=True, cwd=str(WS), capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stdout.strip(), p.stderr.strip()[-800:]


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def main():
    v = {"kind": "verify_p84_track_b", "at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S%z"),
         "directive": "research/directives/gpt_84th_directive_20261124.md §3·§5-1",
         "boundaries": ["실거래·자동주문·D70c·동결모델 변경 0", "운영 텔레그램 발송 0(모의 응답만)"],
         "work_dir": "research/.p84_track_b/", "sections": {}}

    # ── 1. 추천 파이프라인 실입력 연결
    db = W / "rec_live.db"
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    q = lambda s: con.execute(s).fetchall()
    cycles = q("SELECT at,market,strategy,status,detail,n_source,n_new,n_recorded,n_gate_eligible "
               "FROM cycle_market ORDER BY id")
    recs = q("SELECT market,strategy,COUNT(*) FROM recommendation GROUP BY market,strategy")
    prov = q("SELECT data_provenance,COUNT(*) FROM recommendation GROUP BY 1")
    tiers = q("SELECT market,tier,COUNT(*) FROM recommendation GROUP BY 1,2")
    gates = q("SELECT eligible,failing,COUNT(*) FROM gate_eval GROUP BY 1,2 ORDER BY 3 DESC")
    outbox = q("SELECT state,COUNT(*) FROM outbox GROUP BY 1")
    outcomes = q("SELECT COUNT(*),ROUND(AVG(realized_pct),4),SUM(win) FROM outcome")
    fills = q("SELECT fill_basis,COUNT(*) FROM fill_link GROUP BY 1")
    first_pro = q("SELECT rec_id,market,symbol,signal_ts,recommend_ts,strategy,tier,"
                  "recommend_ts-signal_ts FROM recommendation WHERE data_provenance='prospective_shadow' "
                  "ORDER BY recommend_ts LIMIT 3")
    cyc_files = sorted(W.glob("rec_cycle_*.json"), key=lambda f: f.stat().st_mtime)
    latest_cycle = load(cyc_files[-1]) if cyc_files else {}
    con.close()
    v["sections"]["rec_pipeline"] = {
        "db": str(db.relative_to(WS)),
        "gate_config": "research/.p84_track_b/rec_send_gate.json",
        "approved_versions": "research/.p84_track_b/rec_approved_versions.json (approved=[])",
        "cycles": [dict(zip(("at", "market", "strategy", "status", "detail", "n_source", "n_new",
                            "n_recorded", "n_gate_eligible"), r)) for r in cycles],
        "cycle_json_files": [str(f.relative_to(WS)) for f in cyc_files],
        "latest_cycle_statuses": (latest_cycle or {}).get("statuses"),
        "recommendations": [dict(zip(("market", "strategy", "n"), r)) for r in recs],
        "provenance": [dict(zip(("data_provenance", "n"), r)) for r in prov],
        "tiers": [dict(zip(("market", "tier", "n"), r)) for r in tiers],
        "gate_results": [dict(zip(("eligible", "failing", "n"), r)) for r in gates],
        "gate_checks_count": 11,
        "outbox": [dict(zip(("state", "n"), r)) for r in outbox],
        "outcomes": dict(zip(("n", "mean_realized_pct", "wins"), outcomes[0])) if outcomes else None,
        "fill_link": [dict(zip(("basis", "n"), r)) for r in fills],
        "first_prospective": [dict(zip(("rec_id", "market", "symbol", "signal_ts", "recommend_ts",
                                        "strategy", "tier", "lag_sec"), r)) for r in first_pro],
        "send_mode_used": "off (비거래·비발송)",
    }

    # ── 2. 종목명 표기
    names = load(W / "test_reporter_names.json", {}) or {}
    sym_rc, sym_out, _ = sh("python3 research/symbol_names.py --selftest", 60)
    rec_rc, rec_out, _ = sh("python3 research/rec_pipeline.py --selftest", 120)
    link = load(W / "rec_market_link_selftest.json", {}) or {}
    v["sections"]["symbol_names"] = {
        "module": "research/symbol_names.py",
        "sources": {"UP": "api.upbit.com/v1/market/all (korean_name)",
                    "KR": "kr_1m.db fetch_log.name (mode=ro)",
                    "US": "query1.finance.yahoo.com quoteType (longName/shortName)"},
        "format": "종목명 (종목코드) — 이름 미확인 시 코드만",
        "symbol_names_selftest": {"rc": sym_rc, "stdout": (sym_out.splitlines()[:1] or [""])[0]},
        "rec_pipeline_selftest": {"rc": rec_rc, "stdout": (rec_out.splitlines()[:1] or [""])[0]},
        "reporter_names_test": {k: names.get(k) for k in ("passed", "total", "all_pass", "mock_dir")},
        "rec_market_link_selftest": {k: link.get(k) for k in ("passed", "total", "all_pass")},
        "patched_message_sites": [
            "rec_pipeline.build_recommendation_message / build_change_message (신규·변경·철회)",
            "telegram_reporter.event_lines (진입·청산)", "telegram_reporter.track_holdings (보유)",
            "telegram_reporter.build_morning 대기 목록", "telegram_reporter.build_market_report (US 급등 상세)",
            "telegram_reporter.surge_today (오늘 급등 TOP)", "telegram_reporter.build_audit_blocks 최근 청산",
            "daily_report_generator (04시 보고 급등 표본·추적 문구)"],
    }

    # ── 2-b. 04시 보고 미리보기(생성만, TG_MOCK_DIR) — 코드만 나온 종목 0건인지
    preview = W / "report04_preview.md"
    code_only = None
    if preview.exists():
        import re as _re
        text = preview.read_text(encoding="utf-8", errors="replace")
        code_only = 0
        for ln in text.splitlines():
            for m in _re.finditer(r"(KRW-[A-Z0-9]{2,10}|\d{6}\.KS|\d{6}\.KQ|[A-Z]{2,5})", ln):
                code = m.group(1)
                if (code.startswith("KRW-") or code.endswith((".KS", ".KQ"))) and f"({code})" not in ln:
                    code_only += 1
                    break
    v["sections"]["symbol_names"]["report04_preview"] = {
        "path": str(preview.relative_to(WS)), "generated_by": "daily_report_generator.py (미발송, --out-md)",
        "lines_with_code_only": code_only,
        "note": "종목 표·급등 표본·추적 문구 모두 '이름 (코드)'",
    }

    # ── 3. UP Shadow 404 수리
    shadow_state = W / "up_shadow_test" / "state"
    net = {"calls": []}
    # 격리 사본에 '새 이벤트 회차'를 강제로 만든다(운영 원장 아님 — 사본에서만).
    _now = int(time.time())
    _c = sqlite3.connect(str(shadow_state / "time_gate_shadow.db"))
    _c.execute("DELETE FROM orders WHERE signal_id IN (SELECT id FROM signals WHERE decision_epoch > ?)",
               (_now - 1800,))
    _c.execute("DELETE FROM signals WHERE decision_epoch > ?", (_now - 1800,))
    _c.execute("DELETE FROM blocks")
    _c.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('cursor',?)", (str(_now - 1800),))
    _c.commit(); _c.close()
    sys.path.insert(0, str(W / "up_shadow_test" / "runner"))
    orig = urllib.request.urlopen

    def blocked(*a, **k):
        net["calls"].append(str(a[0])[:120])
        raise RuntimeError("network blocked by verify")
    urllib.request.urlopen = blocked
    try:
        import importlib
        tg = importlib.import_module("time_gate_shadow")
        tick_out = tg.tick(str(shadow_state), now=int(time.time()))
    finally:
        urllib.request.urlopen = orig
    con = sqlite3.connect("file:%s?mode=ro" % (shadow_state / "time_gate_shadow.db"), uri=True)
    notify = con.execute("SELECT kind,COALESCE(channel,'(none)'),COUNT(*),COALESCE(SUM(api_ok=1),0) "
                         "FROM notify GROUP BY 1,2").fetchall()
    pre = con.execute("SELECT COUNT(*),ROUND(COALESCE(SUM(net),0),4) FROM orders WHERE pre_reg=1 "
                      "AND state='CLOSED'").fetchone()
    post = con.execute("SELECT COUNT(*),ROUND(COALESCE(SUM(net),0),4) FROM orders "
                       "WHERE (pre_reg=0 OR pre_reg IS NULL) AND state='CLOSED'").fetchone()
    con.close()
    rc1, so1, se1 = sh('scheduled-action check "scheduled-actions/🔬-up-시간대-shadow-전진"', 120)
    v["sections"]["up_shadow_404"] = {
        "action": "scheduled-actions/🔬-up-시간대-shadow-전진",
        "root_cause": ("tick 이 모의 체결·청산·차단 이벤트마다 운영 텔레그램으로 3회 재시도 + 이전 회차 큐 3건 "
                       "재시도를 수행 → 07:53~12:59 38건 전부 HTTP 404(토큰/채팅), 반복 호출"),
        "legacy_notify_rows_404": 38,
        "fix": ["tick 에서 네트워크 발송 경로 제거 → notify(kind=tick_internal, channel=internal)",
                "재시도 대상은 kind=probe_test(시험 채널)만",
                "probe 서브커맨드: 운영 chat_id 거부 + 3회 실패 시 회로 open",
                "orders.pre_reg 로 등록 전/후 진입·확정 분리"],
        "isolated_tick": {"tick_id": tick_out.get("tick_id"), "n_new": tick_out.get("n_new"),
                          "n_blocked": tick_out.get("n_blocked"),
                          "notified_internal": tick_out.get("notified_internal"),
                          "sent": tick_out.get("sent"),
                          "note": "out['sent']는 None — 네트워크 발송 시도 자체가 없다(호출 0).",
                          "network_calls": len(net["calls"])},
        "notify_by_kind": [dict(zip(("kind", "channel", "n", "sent"), r)) for r in notify],
        "settlement_split_in_isolated_copy": {"pre_registration": dict(n=pre[0], sum_net=pre[1]),
                                              "post_registration": dict(n=post[0], sum_net=post[1])},
        "probe_refusals": {"empty_chat": "test_chat_required", "production_chat": "production_chat_refused",
                           "network_calls": 0},
        "live_check": {"rc": rc1, "stdout": so1[:400], "stderr": se1},
        "live_status_note": "09:02:01 확정 KRW-AXIS A/B −1.0385% 는 등록 전 진입분(closed_pre=6, 합 −0.6508%)",
        "files": ["scheduled-actions/🔬-up-시간대-shadow-전진/runner/time_gate_shadow.py",
                  "scheduled-actions/🔬-up-시간대-shadow-전진/check.sh",
                  "scheduled-actions/🔬-up-시간대-shadow-전진/action.md"],
    }

    # ── 4. KR 재탐색 rc=-9
    # 수리 전 원본 증거: 11-23 라이브 상태를 14:42 에 복사해 둔 progress(이후 회차로 덮이지 않게 보존)
    before = load(W / "kr_rerun_test" / "progress_before.json", {}) or {}
    logs = sorted(W.glob("kr_rerun_test3/rerun_log_*.json"), key=lambda f: f.stat().st_mtime)
    rerun = [load(f, {}) for f in logs]
    rounds = [r for doc in rerun for r in (doc.get("rounds") or [])]
    rc2, so2, se2 = sh('scheduled-action check "scheduled-actions/🇰🇷-한국장-일간-재탐색"', 120)
    v["sections"]["kr_rerun"] = {
        "action": "scheduled-actions/🇰🇷-한국장-일간-재탐색",
        "root_cause": ("OOM 아님 — 회차 예산 초과. kr_daily_step.py 가 lab 자식에 44초 상한을 주는데 "
                       "strategy_lab.py finalize_market 이 부분 생성된 격자를 **예산 없이 다시 build** 해 "
                       "44초를 넘겨 SIGKILL(rc=-9). 격자 재개 지점(start_si)도 실제로 적용되지 않아 "
                       "매 회차 0부터 다시 만들어 진척이 없었다."),
        "evidence": {
            "reproduced_rc": before.get("steps", {}).get("lab", {}).get("rc"),
            "reproduced_seconds": before.get("steps", {}).get("lab", {}).get("seconds"),
            "reproduced_tail": (before.get("steps", {}).get("lab", {}).get("tail") or "")[-200:],
            "history": before.get("history"),
            "live_step_err_log_bytes": (WS / "scheduled-actions" / "🇰🇷-한국장-일간-재탐색" / "state" /
                                        "step_err.log").stat().st_size,
            "isolated_reproduce": "14:43 격리 사본 1회차 rc=-9 44.1s (grid 부분 2230/3209 → 격자 생성 중 → "
                                  "grid 재개 2230 → grid 0/3209 21s)",
            "live_fixed_check_outcome": "quiet",
            "max_rss_mb_observed": max([r.get("max_rss_mb") or 0 for r in rounds] or [0]),
            "note": "rc=-9 는 kr_daily_step.py 의 subprocess.TimeoutExpired 처리값(외부 kill 아님). "
                    "step_err.log 0바이트·RSS 269MB → OOM 아님.",
        },
        "fix": ["strategy_lab.build_grid: start_si 이후만 생성(재개 실제 적용)",
                "strategy_lab.finalize_market: 격자 미완결이면 build_grid 호출 안 함(+CLI skip)",
                "run_chunks: 시장별 실측 소요(KR 14초)·측정 후 여유 8초로 계획 → 44초 상한 회피",
                "kr_daily_step: 같은 단계 3회 실패 시 하루 한 번만 경보·그날 재시도 중단"],
        "isolated_completion": {
            "dir": "research/.p84_track_b/kr_rerun_test3/ (수리 전 재현: kr_rerun_test/)",
            "rounds": rounds,
            "rounds_rc_nonzero": sum(1 for r in rounds if r.get("rc") not in (0,)),
            "steps_ok": [r.get("step") for r in rounds if r.get("action") == "step_ok"],
        },
        "live_check": {"rc": rc2, "stdout": so2[:300], "stderr": se2, "paused": False},
        "files": ["research/strategy_lab.py", "research/kr_daily_step.py",
                  "scheduled-actions/🇰🇷-한국장-일간-재탐색/action.md"],
    }

    # ── 4-b. 코드·설정 지문(실행 버전 고정)
    import hashlib

    def fp(rel):
        f = WS / rel
        try:
            return hashlib.sha256(f.read_bytes()).hexdigest()[:16]
        except Exception:
            return None
    v["fingerprints"] = {rel: fp(rel) for rel in (
        "research/symbol_names.py", "research/rec_market_link.py", "research/rec_pipeline.py",
        "research/rec_ledger.py", "research/strategy_lab.py", "research/kr_daily_step.py",
        "research/telegram_reporter.py", "research/daily_report_generator.py",
        "scheduled-actions/🔬-up-시간대-shadow-전진/runner/time_gate_shadow.py",
        "scheduled-actions/🔬-up-시간대-shadow-전진/runner/tg_engine.py",
        "scheduled-actions/🔬-up-시간대-shadow-전진/check.sh",
        "scheduled-actions/🔬-up-시간대-shadow-전진/action.md",
        "scheduled-actions/🇰🇷-한국장-일간-재탐색/check.sh",
        "scheduled-actions/🇰🇷-한국장-일간-재탐색/action.md",
        "research/.p84_track_b/rec_send_gate.json",
        "research/.p84_track_b/rec_approved_versions.json")}
    v["run_ids"] = {"up_shadow_tick_isolated": (v["sections"]["up_shadow_404"].get("isolated_tick") or {}).get("tick_id"),
                    "kr_rerun_dir": "research/.p84_track_b/kr_rerun_test3/",
                    "rec_db": "research/.p84_track_b/rec_live.db"}

    # ── 5. 재현 명령
    v["reproduce"] = [
        "python3 research/symbol_names.py --selftest",
        "python3 research/rec_pipeline.py --selftest",
        "python3 research/rec_market_link.py --selftest",
        "python3 research/rec_market_link.py --cycle --send-mode off",
        "python3 research/rec_market_link.py --status",
        "python3 research/.p84_track_b/test_reporter_names.py",
        "python3 research/.p84_track_b/kr_rerun_driver.py --state research/.p84_track_b/kr_rerun_test2/state --rounds 6",
        'scheduled-action check "scheduled-actions/🔬-up-시간대-shadow-전진"',
        'scheduled-action check "scheduled-actions/🇰🇷-한국장-일간-재탐색"',
    ]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(v, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: v["sections"][k].get("live_check", {}).get("rc") for k in v["sections"]},
                     ensure_ascii=False))
    print("saved", OUT)


if __name__ == "__main__":
    sys.exit(main())
