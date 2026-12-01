#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p66_track_a_20261123.py — [제66차 트랙A 완료] 텔레그램 1건(중복 방지).

- 기존 `research/telegram_reporter.py` 의 Telegram 유틸만 재사용한다(토큰은 읽기만, 출력 없음).
- 발송 기록: `research/.p66_track_a/telegram_sent.json` — 이미 보냈으면 다시 보내지 않는다.
- 사용: python3 research/notify_p66_track_a_20261123.py [--dry-run] [--force]
"""
import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

SUMMARY = WS / "research/evaluation_summaries/gpt_66th_track_a_20261123.json"
MARK = WS / "research/.p66_track_a/telegram_sent.json"


def build() -> str:
    S = json.loads(SUMMARY.read_text(encoding="utf-8"))
    a = S["audit"]
    g = S["gen3_repro"]
    sm = g["isolated"]["summary"]
    tp = g["timing_probe"]["cold"]
    H = json.loads((WS / "research/.p66_track_a/healthcheck.json").read_text(encoding="utf-8"))
    mk = a["summary"]
    up, kr, us = mk["UP"], mk["KR"], mk["US"]
    tr = a["states"]
    return "\n".join([
        "<b>[제66차 트랙A 완료]</b> GEN3 장애·3시장 감사·이상감지",
        "",
        "<b>1) GEN3 근본 원인(확정)</b> 당일 고/저 시드 집계가 PK를 못 써 "
        "<b>인덱스 전체 스캔</b> → 콜드에서 30초+ 미완료 vs 1.6초 상한 → "
        "<code>interrupted</code> → <code>day_seed.ok=false</code> → <code>scanned=0</code>·신호 0. "
        "실패 시 진척 미저장 → 다음 회차가 처음부터 재시도(0종목 지속).",
        f"· 실측: 웜 0.126~0.131초 / 콜드 <b>30.06초 상한 미완료</b> / 종목별 seek "
        f"<b>{tp['by_symbol_4h_first']['seconds']}초→{tp['by_symbol_4h_second']['seconds']}초</b>",
        f"· 격리 14회차: 수정 전 <b>{sm['before_productive_cycles']}/14 생산·신호 {sm['before_signals']}</b> → "
        f"수정 후 <b>{sm['after_productive_cycles']}/14·신호 {sm['after_signals']}</b>"
        f"({sm['after_first_recovery_cycle']}회차 복구) · 정상조건 완전 동일",
        f"· 패치 <code>{g['patch']['patch_path'].split('/')[-1]}</code> "
        f"{g['patch']['patch_bytes']:,}B · git apply {g['patch']['apply_rc']} · py_compile "
        f"{g['patch']['py_compile_rc']} → <b>운영 적용 승인 대기</b>",
        "",
        "<b>2) 3시장 7단계 감사</b>",
        f"· <b>UP</b> 봉 {up['rows']:,}·302종목·최신 04:05 → 7단계 OK. 단 fetch_log 드리프트 "
        f"+130,245봉(6.98%)·자가발전 UP prod <b>53.3시간 정지</b>·p1p2 DB열기 실패 반복",
        f"· <b>KR</b> 봉 {kr['rows']:,}·3,156종목·금 15:44 마감(주말 정상) · KR_S16 대기 58(월 개장 체결 구조)",
        f"· <b>US</b> 봉 {us['rows']:,}·2,171종목·금 애프터 마감(주말 정상) · GEN16 31청산 −0.139%/건",
        "· 공통: 02:30:34~04:00:41 <b>90분 전면 정지</b>(8개 액션 동시·04:00 리셋 일치, 한도 정지 추정). "
        "UP 공백은 봉 단위 전부 백필",
        "",
        f"<b>3) 이상 감지 15항목 / 50판정</b> → <b>{H['verdict']}</b> "
        f"(PASS {H['counts']['PASS']}·WARN {H['counts']['WARN']}·DEGRADED {H['counts']['DEGRADED']}·INFO {H['counts']['INFO']}) · "
        "주요 DEGRADED: 하트비트 공백, UP prod 53.3h, 예약 check 실패(채점·p1p2)",
        "· 기존 <code>🛡️ 정지감시</code>는 <b>미등록(draft)</b>·감시 1항목뿐 → 이번 류 장애 못 잡음",
        "",
        "<b>4) 승인 필요</b> ① 패치 적용(P0) ② replica sync 예산/순서(P0) ③ GEN3 max-runtime 5초(P1) "
        "④ 자가발전 UP prod 복구(P1) ⑤ p1p2 CANTOPEN 재시도(P1) ⑥ fetch_log 카운터(P2) ⑦ 감시 5분 등록(P2)",
        "",
        "검증 <code>verify_p66_track_a_20261123.json</code> · 운영 파일 무변경(읽기 전용만)",
    ])


def main() -> int:
    dry = "--dry-run" in sys.argv
    force = "--force" in sys.argv
    msg = build()
    if dry:
        print(msg)
        print("\nchars=%d" % len(msg))
        return 0
    prev = {}
    try:
        prev = json.loads(MARK.read_text(encoding="utf-8"))
    except Exception:
        prev = {}
    if prev.get("sent_at") and not force:
        print(json.dumps({"skipped": "already_sent", **prev}, ensure_ascii=False))
        return 0
    tg = T.Telegram()
    if not tg.ready:
        print(json.dumps({"sent": False, "reason": tg.reason}, ensure_ascii=False))
        return 3
    ok = tg.send(msg)
    rec = {"sent_at": T.datetime.now(T.KST).isoformat() if hasattr(T, "datetime") else None,
           "ok": ok, "chars": len(msg), "reason": tg.reason}
    try:
        import datetime as _dt
        rec["sent_at"] = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=9))).isoformat()
    except Exception:
        pass
    MARK.parent.mkdir(parents=True, exist_ok=True)
    MARK.write_text(json.dumps(rec, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(rec, ensure_ascii=False))
    return 0 if ok else 3


if __name__ == "__main__":
    sys.exit(main())
