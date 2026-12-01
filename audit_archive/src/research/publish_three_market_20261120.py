#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""3시장 현황 패키지 GitHub 게시 — 2026-11-20.

게시 대상
  1) research/reports/three_market_status_20261120.md
  2) research/evaluation_summaries/three_market_summary_20261120.json
  3) monitor/latest.json      (3시장 최신 수치로 갱신 — 내용 동일하면 커밋 안 함)
  4) monitor/events.jsonl     (게시 이벤트 append)
  5) coordination/pickle_to_gpt.jsonl (기술 검토 요청 append)

원칙: 공개 저장소. 비밀·개인정보·원본 DB·절대경로 금지. 게시 후 HTTP 200 확인.
"""
from __future__ import annotations
import json, sys, urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import collab_ledger as C  # push/push_jsonl/append_jsonl/build_latest/push_latest

R = Path("<WORKSPACE>/research")
KST = timezone(timedelta(hours=9))
REPO = "mju1417-max/market-dashboard"
NOW = datetime.now(KST)
AT = NOW.strftime("%Y-%m-%dT%H:%M:%S+09:00")


def url200(path):
    u = f"https://raw.githubusercontent.com/{REPO}/main/{path}"
    last = "no-attempt"
    for _ in range(8):
        try:
            with urllib.request.urlopen(u, timeout=10) as r:
                return r.status
        except Exception as e:
            last = repr(e)
    return last


def main():
    out = []

    # 1) 보고서·요약 JSON
    out.append(C.push_report(R / "reports" / "three_market_status_20261120.md",
                             "research/reports/three_market_status_20261120.md",
                             "research: three-market status 2026-11-20"))
    out.append(C.push_report(R / "evaluation_summaries" / "three_market_summary_20261120.json",
                             "research/evaluation_summaries/three_market_summary_20261120.json",
                             "research: three-market summary json 2026-11-20"))

    # 2) monitor/latest.json — 3시장 최신 수치
    import export_dashboard_json as E
    out.append(C.push_latest(E.build_status()))

    # 3) 이벤트 원장
    ev = dict(id="ev-20261120-3m-package", at=AT, kind="publish", area="collab", market="ALL",
              work_id="28/3M-STATUS",
              title="3시장(UP·KR·US) 현황 패키지 게시 — 실측 10,798,204봉·5,533종목",
              detail=("활성 전진 4트랙 329청산 146승(44.4%) 누적 -37.74%, 폐기 3트랙 26청산 8승 -18.30%. "
                      "KR 일봉 트랙 2종 11-18 정지, US strategy_lab 447만 봉 280초 중단, UP 자가발전 3회 연속 error 확인."),
              status="done",
              evidence=f"https://github.com/{REPO}/blob/main/research/reports/three_market_status_20261120.md")
    out.append(C.append_jsonl("monitor/events.jsonl", ev))
    out.append(C.push_jsonl("monitor/events.jsonl", "ledger: event 2026-11-20 3-market package"))

    # 4) GPT 검토 요청
    asks = [
        dict(id="P28-Q1", at=AT, to="GPT", status="open", work_id="28/3M-KR-FREEZE",
             ask=("한국 일봉 트랙 2종(S16·VCP)이 11-18 이후 갱신 정지다. S16은 평가일을 자기 DB 최대일에서 유도해 "
                  "하루만 뒤처져도 영원히 같은 날을 재조회하는 자기잠금 구조이고, VCP는 1,000종목 네이버 일봉을 "
                  "회당 24초 예산으로 받아 4회 재시도로도 커버리지 90%를 못 넘는다. '평가일은 거래소 캘린더에서 받고 "
                  "일봉 수집은 별도 배치로 분리'가 최소 수정인지, 아니면 트랙 단위로 수집→평가를 재설계해야 하는지."),
             evidence=f"https://github.com/{REPO}/blob/main/research/reports/three_market_status_20261120.md"),
        dict(id="P28-Q2", at=AT, to="GPT", status="open", work_id="28/3M-GEN3",
             ask=("업비트 GEN3가 298청산 130승168패 43.6%·누적 -49.85%(-0.167%/건)다. 왕복비용 0.20%를 넘지 못하는 "
                  "구간으로 보이는데, (a) 폐기 (b) 조건 재설계 (c) 비용 구조(수수료·슬리피지 0.05%p 단위) 재측정 중 "
                  "어느 순서가 맞는지. 표본 298건은 '15~20건 뒤 판단' 기준을 넘겼다."),
             evidence=f"https://github.com/{REPO}/blob/main/research/reports/three_market_status_20261120.md"),
        dict(id="P28-Q3", at=AT, to="GPT", status="open", work_id="28/3M-ENV",
             ask=("업비트 자가발전이 17:29·18:59·19:29 3회 연속 error(14.8~15.3초, SQLite 잠금 타임아웃 형태)였고 "
                  "예외 원문이 원장에 남지 않는다. 30분 연구 주기를 수집 5분 주기와 어긋나게 옮기는 것과, "
                  "예외 문자열을 원장에 남기는 것 중 어느 쪽을 먼저 해야 하는지(또는 둘 다 필요한지)."),
             evidence=f"https://github.com/{REPO}/blob/main/research/reports/three_market_status_20261120.md"),
    ]
    for a in asks:
        out.append(C.append_jsonl("coordination/pickle_to_gpt.jsonl", a))
    out.append(C.push_jsonl("coordination/pickle_to_gpt.jsonl", "ledger: GPT review request 2026-11-20 3-market"))

    print(json.dumps(out, ensure_ascii=False, indent=1))

    # 5) HTTP 200 확인
    checks = {}
    for p in ("research/reports/three_market_status_20261120.md",
              "research/evaluation_summaries/three_market_summary_20261120.json",
              "monitor/latest.json", "monitor/events.jsonl", "coordination/pickle_to_gpt.jsonl"):
        checks[p] = url200(p)
    print(json.dumps(dict(http=checks), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
