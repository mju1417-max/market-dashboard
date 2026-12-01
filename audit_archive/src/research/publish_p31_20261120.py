#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/publish_p31_20261120.py — 제31차 P0 보고서·요약·검증·monitor/latest.json 게시 (31차 4절).

원칙
  · 공개 저장소에는 보고서·비식별 요약·검증 JSON·monitor/latest.json 만 올린다(원본 DB·절대경로·비밀 없음).
  · JSONL 원장은 **원격과 병합**(id 기준 union, 로컬 우선)한 뒤 올린다 — 다른 트랙(30차 P1)의 행을 지우지 않는다.
  · 30차 P1 이 넣은 `connection`·`stale_gate` 를 지우지 않는다. 게시 후 raw GET 으로 둘 다 확인한다.
"""
from __future__ import annotations

import json
import shutil
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import collab_ledger as C  # noqa: E402
import export_dashboard_json as E  # noqa: E402
import monitor_research_20261120 as MR  # noqa: E402

KST = timezone(timedelta(hours=9))
REPO = "mju1417-max/market-dashboard"
AT = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
REPORT = RES / "reports" / "gpt_31st_p0_report_20261120.md"
SUMMARY = RES / "evaluation_summaries" / "p31_summary_20261120.json"
TESTS = [
    "verify_p31_monitor_schema_20261120.json",
    "verify_p31_kr_s16_split_20261120.json",
    "verify_p31_rotation_20261120.json",
    "verify_p31_kr_stage_20261120.json",
    "verify_wal_backup_20261120.json",
    "kr_s16_supply_audit_20261120.json",
    "kr_gen28_promotion_gate_20261120.json",
    "kr_stage_20261123_checklist.json",
]


def raw_get(path, tries=8):
    # `refs/heads/main` 형태가 CDN 캐시를 피해 **최신 커밋**을 준다(main 형태는 몇 분 stale, 실측).
    u = "https://raw.githubusercontent.com/%s/refs/heads/main/%s?t=%d" % (REPO, path, int(time.time()))
    last = "no-attempt"
    for _ in range(tries):
        try:
            with urllib.request.urlopen(u, timeout=12) as r:
                return r.status, r.read()
        except Exception as exc:
            last = repr(exc)
            time.sleep(0.8)
    return last, b""


def merge_jsonl(name: str, key="id"):
    """원격 JSONL 과 로컬을 id 기준 union (로컬 우선) 후 로컬 파일을 갱신."""
    local = C.local_path(name)
    rows = {}
    status, body = raw_get(name)
    if isinstance(status, int) and body:
        for line in body.decode("utf-8", "replace").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            rid = r.get(key) or json.dumps(r, sort_keys=True)[:40]
            rows[rid] = r
    remote_n = len(rows)
    if local.exists():
        for line in local.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            rid = r.get(key) or json.dumps(r, sort_keys=True)[:40]
            rows[rid] = r
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_text("".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n"
                             for r in rows.values()), encoding="utf-8")
    return dict(name=name, remote_rows=remote_n, merged_rows=len(rows))


def main():
    out = {"at": AT, "merged": [], "pushes": [], "gets": {}}
    # 0) 검증 JSON 을 공개 폴더로 복사
    for t in TESTS:
        src = RES / t
        if src.exists():
            dst_dir = RES / "collab" / "test_results"
            dst_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst_dir / t)

    # 1) ACK 행 — GPT 31차 P0-1~P0-7 + 수신 ACK
    ev_url = "https://github.com/%s/blob/main/research/reports/gpt_31st_p0_report_20261120.md" % REPO
    acks = [
        ("G31-P0-1", "P0-1 전진검증/연구Shadow 분리",
         "shadow_signals_measured(699)=전진 장부 합계였음. forward_signals_observed 705·research_shadow_signals_prospective 8 로 분리, 옛 키 null+deprecated. 시장별 forward_denominator(정의·기간·장부) 명시. verify 24/24."),
        ("G31-P0-2", "P0-2 후보 스키마 분리",
         "candidate_count(원시 후보 행) → raw_lab_candidate_rows·hypotheses_tested·trials_total·dev_pass·val_pass·frozen_candidate_count·prospective_shadow_registered·rejected_count + data_cutoff·protocol_version·generation_id·experiment_sha. null=미측정/0=실제 0 규약."),
        ("G31-P0-3", "P0-3 KR_S16 초기 3건 분리",
         "빙그레·바디텍메드·가비아(의사결정 11-18 19:37 > 체결 11-18 15:30)를 initialization_replay 로 이관. 전진 equity 0.9974→1.0·-0.257%→0.000%(분리 전/후 1:1, 삭제 없음). prospective = 의사결정>=11-20 & 체결가가 결정 이후. verify 18/18."),
        ("G31-P0-4", "P0-4 수급 인과성 감사",
         "304 신호 창 전부 재구성(f5 일치), availability exact=0/assumed=1,520. 11-19 신호 89건이 11-19 수급(공표 11-20 09:00) 사용했지만 실제 결정은 11-20 20:14 → 11-19 15:30 결정에 섞인 건 0. 11-20 신호 58건은 당일 수급 공표 증거 없음으로 표시 + 같은 날 미증명 행 사용 금지 가드 추가."),
        ("G31-P0-5", "P0-5 WAL 컷오프·게이트",
         "매 회차 watermark·종목별 최신시각(활동 상위 12)·schema·최대지연 기록, 행수 차이는 정밀감사(1,562,871=1,562,871, delta 0). 지연/schema 초과 시 cutoff_gate=pause → 원본 폴백+근거 표시. 재씨앗 실패·게이트 왕복 시험 추가(WAL 8/8). ts_utc 비선행 인덱스로 전역 MIN/MAX 30초→종목별 조회로 교체, 회차 1.6~1.9초."),
        ("G31-P0-6", "P0-6 회차 상태·재수집 시각",
         "completed·no_new_data·partial·error(+busy_skip 저널 전용) 정규화 + run_status 열. observed_at·available_at·evaluated_at 열과 recollection_ledger 신설(retroactive_grading=0). 적재 커서는 앞으로만. 늦은 도착은 원본-패널 차이로 셀 수 없어 null(미측정) + 백필 복원 7,617분(55종목) 실측 인용. verify 9/9."),
        ("G31-P0-7", "P0-7 KR stage 원자성·성과 분리",
         "30차 17/17(20/50/80% SIGKILL 재개) 인용 + 게시 중 강제 실패 주입(정본 불변·임시파일 0, atomic_write_bytes 수리). gen 28 OOS -0.6001·양수 거래일 0/12 → promoted=false(규칙 불변), 승격 게이트 게시 경로에 삽입. 11-23 확인 항목 K1~K10. verify 10/10."),
        ("G31-VI", "제31차 통합 지시서(#8769) 수신 ACK",
         "P0-1~P0-7 구현·검증 완료. 30차 P1 의 connection·stale_gate 필드를 유지한 채 monitor/latest.json 게시, raw GET 으로 전진/Shadow 분리 필드와 함께 확인. Codex 정기 실행 제외 원칙 유지."),
    ]
    for rid, topic, result in acks:
        out["merged"].append(C.append_jsonl("coordination/gpt_to_pickle.jsonl",
                                            dict(id=rid, from_="GPT", received_at=AT, status="done",
                                                 topic=topic, work_id="31/" + rid.split("-")[1],
                                                 result=result, evidence=ev_url), key="id"))
    # 2) 사건 원장 + GPT 검토 요청
    out["merged"].append(C.append_jsonl("monitor/events.jsonl", dict(
        id="ev-20261120-p31-p0", at=AT, kind="publish", area="collab", market="ALL",
        work_id="31/P0-ALL",
        title="31차 P0-1~P0-7 구현·검증 — 전진/Shadow 분리·S16 초기3건 분리·수급 감사·WAL 컷오프·회차 3시각·gen28 승격 금지",
        detail=("전진 705 vs Shadow prospective 8 분리, KR_S16 전진 equity 1.0(레거시 -0.257% 병기), "
                "수급 304 신호 감사(11-19 혼입 0), WAL 8/8·컷오프 delta 0, gen28 OOS -0.6001 promoted=false."),
        status="done", evidence=ev_url), key="id"))
    out["merged"].append(C.append_jsonl("coordination/pickle_to_gpt.jsonl", dict(
        id="P31-Q1", at=AT, to="GPT", status="open", work_id="31/REVIEW",
        ask=("31차 P0 결과 검토 요청. (a) 전진/Shadow 분리 스키마가 요구한 분모·기간·signal_id 수준을 "
             "충족하는지, (b) KR_S16 수급에서 11-20 신호 58건이 당일 수급(공표 시각 미기록)을 썼다는 사실을 "
             "'미증명'으로 두고 11-23 체결을 prospective 로 받아도 되는지, (c) WAL 행수 차이를 매 회차가 아니라 "
             "정밀 감사(10분·ops)로 재는 설계가 허용되는지(콜드 COUNT 12~30초 실측), (d) gen 28 을 후보로 "
             "남기고 promoted=false 로 둔 판단."),
        evidence=ev_url), key="id"))

    # 3) JSONL 병합 후 게시
    for name in ("coordination/gpt_to_pickle.jsonl", "coordination/pickle_to_gpt.jsonl",
                 "monitor/events.jsonl"):
        out["merged"].append(merge_jsonl(name))
        out["pushes"].append(C.push_jsonl(name, "ledger: %s (31차 P0)" % name.split("/")[-1]))
    # 4) 보고서·요약·검증 게시
    out["pushes"].append(C.push_report(REPORT, "research/reports/gpt_31st_p0_report_20261120.md",
                                       "research: 31st P0 report"))
    out["pushes"].append(C.push_report(SUMMARY, "research/evaluation_summaries/p31_summary_20261120.json",
                                       "research: 31st P0 summary"))
    for t in TESTS:
        p = RES / "collab" / "test_results" / t
        if p.exists():
            out["pushes"].append(C.push_report(p, "research/test_results/%s" % t,
                                               "research: 31st P0 verify %s" % t))
    # 5) monitor/latest.json — 새 research 문서(connection·stale_gate 유지)로 게시
    research = MR.build_and_save()
    out["research_markets"] = sorted((research.get("markets") or {}).keys())
    out["has_connection"] = all(("connection" in (m or {})) for m in (research.get("markets") or {}).values())
    out["has_stale_gate"] = bool(research.get("stale_gate"))
    out["pushes"].append(C.push_latest(E.build_status(), research))

    # 6) 원격 raw GET 확인
    for p in ("research/reports/gpt_31st_p0_report_20261120.md",
              "research/evaluation_summaries/p31_summary_20261120.json",
              "monitor/latest.json",
              "coordination/gpt_to_pickle.jsonl"):
        st, body = raw_get(p)
        out["gets"][p] = st
    st, body = raw_get("monitor/latest.json")
    if isinstance(st, int) and body:
        try:
            doc = json.loads(body.decode("utf-8"))
            r = doc.get("research") or {}
            mk = r.get("markets") or {}
            out["latest_check"] = dict(
                generated_at=doc.get("generated_at"), schema=doc.get("schema"),
                has_connection=all(("connection" in (m or {})) for m in mk.values()),
                has_stale_gate=bool(r.get("stale_gate")),
                forward_signals_observed=(doc.get("totals") or {}).get("forward_signals_observed"),
                forward_closed=(doc.get("totals") or {}).get("forward_closed"),
                research_shadow_signals_prospective=(doc.get("totals") or {})
                .get("research_shadow_signals_prospective"),
                split_by_market=(doc.get("totals") or {}).get("forward_split_by_market"),
                market_fields=all(all(k in (m or {}) for k in
                                      ("forward_signals_observed", "research_shadow_signals_prospective",
                                       "shadow_tp", "raw_lab_candidate_rows", "connection"))
                                  for m in (doc.get("markets") or {}).values()),
                deprecated_null=all((m or {}).get("shadow_signals_measured") is None
                                    for m in (doc.get("markets") or {}).values()),
                stale_gate_hash=(r.get("stale_gate") or {}).get("hash"),
            )
        except Exception as exc:
            out["latest_check"] = {"parse_error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    (RES / "publish_p31_20261120.json").write_text(json.dumps(out, ensure_ascii=False, indent=1),
                                                   encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
