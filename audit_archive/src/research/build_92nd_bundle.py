#!/usr/bin/env python3
"""92차 백데이터 조립 — 보고서와 같은 숫자를 한 JSON에 담는다(재실행 가능)."""
import json
import datetime as dt
from pathlib import Path

R = Path("<WORKSPACE>/research")
OUT = R / "evaluation_summaries" / "gpt_92nd_ops_and_chronology_20261127.json"


def j(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def main():
    mdd = j(R / "reports" / ".p92_mdd.json", {})
    chr_ = j(R / "reports" / ".p92_chrono.json", {})

    def trim_variants(vs):
        """차단 거래 ID 전체 목록은 파일을 1MB 넘게 키운다 — 집계는 그대로 두고 표본만 남긴다."""
        out = {}
        for k, v in (vs or {}).items():
            v = json.loads(json.dumps(v))
            bs = v.get("blocked_stats") or {}
            ids = bs.get("ids") or []
            if len(ids) > 24:
                bs["ids_sample"] = ids[:12] + ids[-12:]
                bs["ids_truncated"] = len(ids)
                bs.pop("ids", None)
            v["blocked_stats"] = bs
            out[k] = v
        return out

    def trim_blocked(bs):
        bs = json.loads(json.dumps(bs or {}))
        ids = bs.get("ids") or []
        if len(ids) > 24:
            bs["ids_sample"] = ids[:12] + ids[-12:]
            bs["ids_truncated"] = len(ids)
            bs.pop("ids", None)
        return bs
    res = j(R / "evaluation_summaries" / "p92_research_ingest_20261127.json", {})

    # 정기 중단 실측(있으면 반영)
    st = Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state")
    absorbed = []
    for p in st.glob("absorbed_*.jsonl"):
        for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            if (r.get("at") or "").startswith("2026-11-27"):
                absorbed.append({"kind": r.get("kind"), "at": r.get("at"),
                                 "text_len": len(r.get("text") or ""),
                                 "head": (r.get("text") or "").splitlines()[0][:120]})
    sends = []
    try:
        for line in (st / "telegram_delivery.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            if (r.get("sent_at") or "") >= "2026-11-27T07:37":
                sends.append({"sent_at": r.get("sent_at"), "tag": (r.get("tag") or "")[:40],
                              "ok": r.get("ok")})
    except OSError:
        pass

    out = {
        "title": "92차 #19791 — 정기알림 중단·MDD 비교·연구 적재·시각 역전",
        "directive": "research/directives/gpt_92nd_ops_and_chronology_20261127.md",
        "generated_at_kst": dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).isoformat(timespec="seconds"),
        "boundary": {"live_enabled": False, "approved_versions": 0, "markets_enabled": {"UP": False, "KR": False, "US": False},
                     "live_orders": 0, "telegram_sent_by_this_work": 0, "frozen_strategy_changed": 0,
                     "ledger_rows_modified": 0},
        "item1_periodic_telegram_stop": {
            "policy": "#19680 / 92차 #19791",
            "change": {
                "file": "research/telegram_reporter.py",
                "backup": "research/backups_92nd/telegram_reporter.py.pre_p92_periodic_absorb_20261127_0737",
                "behavior": "periodic_due(급등 6건 미만·체결이벤트 없음) → build_market_report 본문을 absorbed_YYYYMMDD.jsonl(kind=periodic_digest)에 저장 → snapshot(periodic_absorbed_at/to/error) → pending 삭제 → rc=7(내부 기록). 보관 실패 시 pending 유지·rc=1.",
                "check_sh": "rc=7을 하트비트 internal로 분리(tg-sent와 구분)",
            },
            "mock_tests": [
                {"case": "정기 pending(급등2·체결1·진입1·보유1)", "rc": 7, "absorbed_lines": 1,
                 "kind": "periodic_digest", "chars": 267, "pending_deleted": True, "telegram_calls": 0},
                {"case": "정기 pending(closed_now 리스트 렌더)", "rc": 7, "absorbed_lines": 1,
                 "rendered": ["🔻 청산 테스트코인 +1.23% (익절)", "🔺 진입 진입코인 @123.40"], "telegram_calls": 0},
                {"case": "정기 슬롯 + 새 체결·청산 이벤트(2차 패치)", "rc": 7, "absorbed_lines": 1,
                 "kind": "periodic_digest", "event_line_included": True, "pending_deleted": True, "telegram_calls": 0},
                {"case": "슬롯 밖 실시간 이벤트(periodic_due=false) dry-run", "rc": 0,
                 "header": "[정기 · 🪙업비트]", "rendered_event": "KRW-X2 +2.00%", "telegram_calls": 0},
                {"case": "급등 7건 dry-run", "rc": 0, "header": "[속보 · 🪙업비트]", "telegram_calls": 0},
                {"case": "비정상 pending(closed_now=int) 본문 생성 실패", "rc": 7, "kind": "periodic_digest_raw",
                 "build_error": "TypeError:'int' object is not subscriptable", "pending_deleted": True, "telegram_calls": 0},
                {"case": "daily_due dry-run", "rc": 0, "header": "[일일결산 · 🪙업비트]", "telegram_calls": 0},
            ],
            "incident": {
                "at": "2026-11-27T08:03:35+09:00", "message_id": "1000", "tag": "[정기 · 🪙업비트]", "text_len": 527,
                "cause": "1차 패치는 이벤트가 없을 때만 보관했다. 08:00 슬롯 회차에 GEN3 모의 장부의 새 체결·청산이 있어 events가 비지 않아 발송됐다(헤더는 급등<6이라 [정기]).",
                "evidence": "reporter snapshot periodic_skipped_at이 06:07 그대로 = 1차 분기 미실행",
                "fix": "2차(08:05): periodic_due(30분 슬롯)면 이벤트 유무와 무관하게 보관. 슬롯 밖 실시간 이벤트·급등 속보(≥6)는 발송 유지",
                "disclosure": "테스트 발송이 아니라 정규 회차 발송이며, 사용자 폰에 실제 도달(message_id 1000)",
            },
            "live": {"absorbed_today": absorbed, "sends_after_patch": sends,
                     "periodic_sends_total_before_patch": 93, "last_periodic_send_before_patch": "2026-11-27T07:33:50+09:00"},
            "kept_paths": {
                "0400_report": {"marker": "research/.daily/auto_report_sent_20261127.json", "sent_at": "2026-11-27T04:06:06+09:00",
                                "message_id": 991, "mock": False},
                "recommendations": {"round_at": "2026-11-27T07:46:55", "status": "OK", "n_candidates": 3,
                                    "n_ready": 3, "n_eligible": 0, "n_sent": 0,
                                    "blocked_by": "live_disabled:gate.live_enabled=false", "n_changed": 1, "n_retracted": 2},
                "incident_watch": {"platform": "🛡️-파이프라인-정지-감시/check.sh (5분)",
                                   "external": "dashboard-repo/.github/workflows/watchdog.yml",
                                   "note": "플랫폼 예약 meta에 next_run_at 없음·state 11-18 이후 미갱신(외부 워크플로가 대체)"},
            },
        },
        "item2_mdd_gate_shadow": {
            "config": mdd.get("config"),
            "sample": mdd.get("sample"),
            "candle_coverage": mdd.get("candle_coverage"),
            "variants": trim_variants(mdd.get("variants")),
            "threshold_sweep_3slot": [dict(s, blocked=trim_blocked(s.get("blocked")),
                                                mtm=dict((s.get("mtm") or {}),
                                                         blocked=trim_blocked((s.get("mtm") or {}).get("blocked")))
                                                if s.get("mtm") else s.get("mtm"))
                                      for s in (mdd.get("threshold_sweep_3slot") or [])],
            "headline": mdd.get("headline"),
            "interpretation": {
                "basis_labels": {"realized": "청산 손익만 반영한 자본곡선(실현 손익 기준)",
                                 "mtm": "보유 포지션을 분봉 종가로 매분 평가(미실현 손익 포함 기준, 청산비용 0.1% 반영)"},
                "three_slot_verdict": "3슬롯 자본%에서 25% 게이트는 실현 7.431%·미실현 11.791% 모두 미달 → 0건 차단, 성과 완전 동일(null 게이트)",
                "one_slot_verdict": "전 자본 순차 복리에서는 MDD 89.08% → 게이트가 1,215건을 막아 손실 −65.27→−16.54%, MDD 25.28%로 제한(놓친 수익 531건 +951.84%p)",
                "operational_decision": "운영 적용 여부는 이 비교 결과를 본 뒤 결정 — 이번에 게이트·발송 자격 로직 변경 0",
            },
        },
        "item3_research_ingest": res,
        "item4_chronology": {
            "rule": chr_.get("rule"),
            "summary": chr_.get("summary"),
            "F_rows": chr_.get("F"),
            "GEN3_A_rows": chr_.get("GEN3_A"),
            "rows_note": "F·GEN3 전 행 포함(각 20행·80행). 원장 행은 수정하지 않았다.",
            "F_maturity": chr_.get("F_maturity"),
            "reconciliation": {
                "F_15": "07:26 스냅숏 진입 17 = 역전 15 + 수신미확인 2. 이후 2건 추가 → 현재 19 = 역전 17 + 미확인 2",
                "GEN3_9": "recv_lag_sec 기준으로는 9건 역전, bar_receipts 최초 수신 기준으로는 0건(판단이 26~56초 뒤)",
            },
            "correction_effect": {
                "F": {"entry_changed": 0, "pre_onset_before": 0, "pre_onset_after": 0,
                      "matured_n": 6, "pnl_before": -5.2132, "pnl_after": -5.2132,
                      "lost_decision_lead_median_sec": 205},
                "GEN3_A": {"entry_changed": 0, "matured_n": 64, "pnl_before": 17.706, "pnl_after": 17.706},
            },
        },
        "artifacts": {
            "report": "research/reports/gpt_92nd_ops_and_chronology_20261127.md",
            "backdata": str(OUT.relative_to("<WORKSPACE>")),
            "mdd_script": "research/mdd_gate_shadow_92.py",
            "chrono_script": "research/shadow_chronology_92.py",
            "chrono_verdicts": "scheduled-actions/🔬-up-shadow-entry-gap-r2/state/chronology_verdicts_20261127.json",
            "research_ingest": "research/evaluation_summaries/p92_research_ingest_20261127.json",
            "absorbed_line": "research/.daily/absorbed_20261127.jsonl (kind=research_infra_change)",
        },
    }
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("wrote", OUT, len(json.dumps(out, ensure_ascii=False)))


if __name__ == "__main__":
    main()
