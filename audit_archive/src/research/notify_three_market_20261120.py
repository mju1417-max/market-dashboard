#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""3시장 패키지 게시 통지 1건 발송 — 텔레그램 [변경적용]."""
import json, sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T
import collab_ledger as C

KST = timezone(timedelta(hours=9))
now = datetime.now(KST)

msg = "\n".join([
    "<b>[변경적용] 3시장(UP·KR·US) 현황 패키지 GitHub 게시 완료</b>",
    "",
    f"· 보고서 research/reports/three_market_status_20261120.md (커밋 022163d)",
    f"· 요약 JSON research/evaluation_summaries/three_market_summary_20261120.json (906b202)",
    "",
    f"<b>실측</b> 합 10,798,204봉 · 5,533종목",
    f"· 업비트 1,538,894봉/302 · 한국 4,688,350봉/3,156 · 미국 4,570,960봉/2,076",
    "",
    "<b>전진검증</b>",
    f"· 활성 4트랙 329청산 146승(44.4%) 순 -37.74%",
    f"· 폐기 3트랙 26청산 8승 순 -18.30%",
    f"· 플러스 트랙은 미국 GEN16 하나 (+16.06%, 10건 7승)",
    "",
    "<b>이번에 새로 확인한 결함 3건</b>",
    "① 한국 S16·VCP 일봉이 11-18에서 멈춤 → 두 트랙 평가 정지",
    "② 미국 전략랩 447만 봉에서 280초 상한으로 매일 실패",
    "③ 업비트 자가발전 17:29·18:59·19:29 3회 연속 error(원인 문구 미기록)",
    "",
    "GPT 검토 요청 3건 등록(P28-Q1~Q3). 공개 저장소 비밀·개인정보 스캔 통과.",
])

tg = T.Telegram()
ok = tg.send(msg)
print(json.dumps(dict(ready=tg.ready, sent=ok, reason=tg.reason), ensure_ascii=False))

row = dict(id="tg-" + now.strftime("%Y%m%d%H%M%S"), at=now.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           market="ALL", ok=bool(ok), type="변경적용",
           content="(본문 미기록 — 비식별 이력만)")
print(json.dumps(C.append_jsonl("monitor/telegram_reports.jsonl", row), ensure_ascii=False))
print(json.dumps(C.push_jsonl("monitor/telegram_reports.jsonl", "ledger: telegram notice 2026-11-20 3-market"), ensure_ascii=False))
