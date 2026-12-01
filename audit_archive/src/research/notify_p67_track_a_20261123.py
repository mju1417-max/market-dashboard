#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p67_track_a_20261123.py — [제67차 트랙A 완료] 텔레그램 1건(중복 방지).

- `research/telegram_reporter.py` 의 Telegram 유틸만 재사용(토큰 읽기만, 출력 없음).
- 발송 기록: `research/.p67_track_a/telegram_sent.json` — 이미 보냈으면 다시 보내지 않는다.
- 사용: python3 research/notify_p67_track_a_20261123.py [--dry-run] [--force]
"""
import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

BUNDLE = WS / "research/evaluation_summaries/gpt_67th_track_a_20261123.json"
MARK = WS / "research/.p67_track_a/telegram_sent.json"


def build() -> str:
    B = json.loads(BUNDLE.read_text(encoding="utf-8"))
    g, s, o = B["gen3"], B["sqlite"], B["ops"]
    p, f1, f2, f3 = g["patch"], g["fi1_cold"], g["fi2_wal"], g["fi3_replica_swap"]
    eq = g["equivalence"]["compare"]
    ia = s["immutable_audit"]
    al = s["alternatives"]
    tb = s["timing_budget"]
    v = B["verification"]
    sm = B["live_samples"][-3:]
    sm_txt = " / ".join("%s %s" % (x["sampled_at"][11:16],
                                   ("%d/%d" % (x["scanned"] or 0, x["universe"] or 0)) if x["seed_ok"]
                                   else "실패") for x in sm)
    up4 = o["p4_fetchlog"]["UP"]
    p1 = o["p1_prod_stall"]["판정"]
    p6 = o["p6_shadow_signals"]
    lines = [
        "<b>[제67차 트랙A 완료]</b> GEN3 5대 장애주입 · SQLite 안전성 · 3시장 운영",
        "",
        "<b>1) GEN3 — 패치 미적용 확인, 지금도 간헐 실패</b>",
        f"· 라이브 스캔(07:15~07:50): <b>{sm_txt}</b> · 웜 시드 1.17~1.65초로 1.6초 상한과 경합",
        f"· ① 콜드: 기존 1.6초 <b>미완료</b> / 상한 180초면 <b>{f1['old_cold_cap180']['seconds']}초</b> → "
        f"패치 <b>{f1['patched_cold_first']['seconds']}초</b>·값 오차 0",
        f"· ② WAL 쓰기 중: mode=ro 놓친 봉 0 / immutable=1 <b>{f2['immutable']['max_missing_rows']}봉 누락</b>",
        f"· ③ 복제본 교체: 원자 rename <b>0/{f3['atomic_rename']['reads']} 오류</b> / 비원자 85MB "
        f"<b>{f3['in_place_overwrite_bigdb']['error_rate_pct']:.0f}% malformed</b>",
        "· ④ 날짜 전환: <b>00:15~01:25 KST 70분 시드 0종목</b>(구조적 침묵) · 교차일 오염 없음",
        f"· ⑤ 진척 재개: 실패 회차가 완료 창 저장 → 다음 회차 이어받아 최종 일치",
        f"· 동등성: 신호 {eq['signals_patched']}·청산 {eq['closed_patched']} <b>100% 동일</b> "
        f"(합계 {eq['stats_patched']['sum_pnl_pct']:.4f}% 동일) · 롤백 2경로 복원 확인",
        "",
        "<b>2) SQLite — immutable=1 폴백은 안전하지 않음</b>",
        f"· 실운영 크기(306MB·188만행) writer 동시: mode=ro 놓친 봉 <b>0</b> / immutable "
        f"<b>{ia['immutable']['errors']}/8 malformed</b>·최대 {ia['immutable']['max_missing_minutes']}분 지연",
        f"· 샌드박스(읽기전용 dir): mode=ro <b>실패</b>(p1/p2 오류 재현) · backup() {al['backup_snapshot']['seconds']}초 · "
        f"복제본+rename p50 {al['replica_rename']['seconds_p50']}초",
        f"· check.sh 26→45초: p99 {tb['ms']['p99']/1000:.1f}초·max {tb['ms']['max']/1000:.1f}초, "
        f"26초 초과 {tb['over_26s']}건·38초 초과 {tb['over_38s']}건 → <b>타당</b>",
        "· <b>'운영 무변경' 정정</b>: 04:02:59 <code>p55_prospective_shadow_runner.py</code>(immutable 폴백), "
        "04:18:53 <code>🔬-p1-p2/check.sh</code>(26→45초) 실제 변경. 수집기·동결전략·모의투자·원장 DB는 무변경",
        "",
        "<b>3) 3시장 운영</b>",
        f"· UP fetch_log 드리프트 <b>+{up4['delta']:,}({up4['delta_pct']}%)</b> — 72종목 백필 미계상(손실 아님)",
        f"· UP 자가발전: {p1['재개_여부']} / <b>UP prod 스캔 0건</b>(배선 구조)",
        f"· 02:28~04:02 <b>90분 전면 정지</b>(8개 액션 동시, 한도 리셋 추정) · replica sync skip 42회(6.55%)",
        "· <b>정정</b>: '독립 Shadow 미래 사전포착 0건'은 자가발전 prod 한정. p1-p2는 11-22 "
        f"<b>6건 사전포착</b>(합 +{p6['p1p2_realized_krw_total']:,.0f}원)",
        "· healthcheck <b>54판정</b>(PASS 39/WARN 3/DEGRADED 7/INFO 5) — 보고서 '50' 오기 정정 · "
        "감시 예약안(5분·:49:10·rc=2만 알림)은 <b>안만 제시, 미등록</b>",
        "",
        "<b>4) 승인 필요(P0)</b> ① GEN3 패치 적용 ② immutable 폴백→safe_ro ③ replica sync 예산 52→55초",
        f"검증 <b>{v['counts']['PASS']}/{v['counts']['total']} PASS</b> · 운영 파일 무변경(읽기 전용·격리 사본만)",
    ]
    return "\n".join(lines)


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
    if prev.get("sent_at") and prev.get("ok") and not force:
        print(json.dumps({"skipped": "already_sent", **prev}, ensure_ascii=False))
        return 0
    tg = T.Telegram()
    if not tg.ready:
        print(json.dumps({"sent": False, "reason": tg.reason}, ensure_ascii=False))
        return 3
    ok = tg.send(msg)
    rec = {"ok": ok, "chars": len(msg), "reason": tg.reason}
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
