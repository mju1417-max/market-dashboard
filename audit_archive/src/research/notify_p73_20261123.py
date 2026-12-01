#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p73_20261123.py — 제73차 텔레그램 알림 2건(각각 중복 가드).

  --which change : [변경적용 · KR rotate 저장경로 패치 운영 적용]
  --which done   : [제73차 완료] KR 정상화·GEN3/수집기·컷오프·집계 정정
  옵션: --dry-run  (본문만 출력) / --force (가드 무시)

가드: research/.p73_work/telegram_sent.json (which 별 1회). 토큰은 읽기만 하고 출력하지 않는다.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

W = WS / "research/.p73_work"
MARK = W / "telegram_sent.json"
BUNDLE = WS / "research/evaluation_summaries/gpt_73rd_bundle_20261123.json"


def build_change() -> str:
    B = json.loads(BUNDLE.read_text(encoding="utf-8"))
    p = B["p1_kr_patch"]
    o = B["p1_ops"]
    pre = p["preseed"]
    post = [r for r in o["prod_runs_after_patch"] if r["market"] == "KR" and r["stage"] == "rotate"]
    return "\n".join([
        "<b>[변경적용 · KR rotate 저장경로 패치 운영 적용]</b>",
        "",
        "· 적용 파일 <b>2개</b>: <code>production_connected.py</code>·<code>research_universe.py</code>",
        f"  SHA {p['before_sha']['production_connected.py'][:8]}→<b>{p['after_sha']['production_connected.py'][:8]}</b>"
        f" / {p['before_sha']['research_universe.py'][:8]}→<b>{p['after_sha']['research_universe.py'][:8]}</b>"
        " (기대값 일치·py_compile OK)",
        f"· 백업·롤백 준비 완료(<code>rollback_p73_kr.sh</code> dry-run 통과) · diff +62/-11",
        f"· KR 150종목 프리시드(빌드 {pre['build_seconds']}초, 예산 11초 초과 위험 제거) · 컷오프 {pre['cutoff_kst'][:16].replace('T',' ')}",
        f"· <b>Errno 30 소멸</b>: 패치 후 KR rotate <b>{len(post)}회 연속 ok</b>, 오류 0 (전부 research=ro 샌드박스)",
        "· UP·US·동결 전략·실거래·자동주문 <b>무변경</b>",
    ])


def build_done() -> str:
    B = json.loads(BUNDLE.read_text(encoding="utf-8"))
    o = B["p1_ops"]
    kp = o["kr_panel"]
    r = B["p4_rounds"]
    pfx = B["p2_tests_preflight"]["preflight"]
    v = B.get("verification") or {}
    return "\n".join([
        "<b>[제73차 완료] KR 정상화 · GEN3/수집기 감시 · 13:38 컷오프 · 13/14/15 정정</b>",
        "",
        "<b>1) KR 운영</b>",
        f"· rotate Errno 30 소멸({len([x for x in o['prod_runs_after_patch'] if x['market']=='KR' and x['stage']=='rotate'])}회 연속 ok)",
        f"· 패널 백필 진행: KR {kp['rows']:,}행 · 최신봉 {kp['max_bar_kst'][5:16].replace('T',' ')} (아직 rotate 고정, shadow 4단계는 미실행)",
        "",
        "<b>2) GEN3 · 수집기</b>",
        f"· 단위시험 <b>11/11 PASS</b> · GEN3 {pfx['gen3_latest']['scanned']}/{pfx['gen3_latest']['universe']}"
        f"({pfx['gen3_latest']['scan_ratio']*100:.2f}%)·시드 ok·무절단",
        f"· 게시 커밋 재생 <b>12회 연속 PASS</b>(최소 92.05%) / 실시간 관측 2회뿐 → 12회 미달 <b>숨기지 않음</b>",
        f"· 실 수집봉 최신 {B['p2_tests_preflight']['collector_probe']['verified']['latest_kst'][11:16]}"
        f"(나이 {B['p2_tests_preflight']['collector_probe']['verified']['age_s']}초) — 공개 candle_to 는 30분 캐시값",
        "",
        "<b>3) 정정 2건</b>",
        "· 13:38 컷오프 = <b>11-23 15:30</b>(관측보다 111분55초 <b>미래 라벨</b>) — 72차 '세션 종료 후 봉' 표현 정정",
        f"· SQLite 신규 회차: 17:59 기준 <b>{r['snapshots']['p72_bundle_written']['rounds']}개</b>"
        f" / 지금 기준 <b>{r['snapshots']['now']['rounds']}개</b> (13·14·15 는 서로 다른 스냅숏)",
        "",
        "<b>4) 3시장 전진평가</b>",
        "· UP GEN3 44.8%승 <b>-0.134%</b>/건 · US GEN16 41.9% <b>-0.139%</b>/건 → 비용차감 후 플러스 전략 없음",
        "· KR 은 청산 0건(S16 신호 332·미체결 320) → <b>KR 성적은 아직 없음</b>",
        "· 운영 shadow 수신 증명 <b>0%</b>(first_received_ts 전부 NULL) · 6h/24h/72h 라벨 미측정",
        "",
        f"<b>독립검증 {v.get('n_pass')}/{v.get('n_checks')} PASS</b> · 보고서·백데이터·감사 ZIP 반환",
    ])


def main() -> int:
    which = "done"
    for a in sys.argv[1:]:
        if a.startswith("--which="):
            which = a.split("=", 1)[1]
    dry = "--dry-run" in sys.argv
    force = "--force" in sys.argv
    text = build_change() if which == "change" else build_done()
    if dry:
        print(text)
        return 0
    state = json.loads(MARK.read_text(encoding="utf-8")) if MARK.exists() else {}
    if state.get(which, {}).get("sent") and not force:
        print(json.dumps({"skipped": True, "which": which, "reason": "already_sent",
                          "at": state[which].get("at")}, ensure_ascii=False))
        return 0
    tg = T.Telegram()
    ok = tg.send(text)
    state[which] = {"sent": bool(ok), "at": str(T.now_kst()), "chars": len(text),
                    "reason": None if ok else getattr(tg, "reason", "unknown")}
    MARK.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(state[which], ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
