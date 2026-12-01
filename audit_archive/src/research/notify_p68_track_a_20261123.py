#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p68_track_a_20261123.py — [제68차 트랙A 완료] 텔레그램 1건(중복 방지).

- `research/telegram_reporter.py` 의 Telegram 유틸만 재사용(토큰 읽기만, 출력 없음).
- 발송 기록: `research/.p68_track_a/telegram_sent.json` — 이미 보냈으면 다시 보내지 않는다.
- 사용: python3 research/notify_p68_track_a_20261123.py [--dry-run] [--force]
"""
import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import telegram_reporter as T  # noqa: E402

BUNDLE = WS / "research/evaluation_summaries/gpt_68th_track_a_20261123.json"
MARK = WS / "research/.p68_track_a/telegram_sent.json"


def build() -> str:
    B = json.loads(BUNDLE.read_text(encoding="utf-8"))
    s = B["p0_1_sqlite"]
    w = s["fi1_wal_race"]
    rl = s["fi3_route_latency"]
    inv = s["fi5_invariance"]
    md = B["p0_3_midnight"]
    A, C = md["methods"]["A"]["summary"], md["methods"]["C"]["summary"]
    tr = B["p0_d_selfdev"]
    iso_ = tr["isolated"]
    ops = B["p1_d_ops"]
    lg = ops["stall"]["longest"]
    hc = ops["healthcheck"]
    v = B["meta"]["verification"]
    fr = w["fixed"]
    ahead = fr.get("ahead_s") or fr.get("lag_s") or []
    lines = [
        "<b>[제68차 트랙A 완료]</b> SQLite·GEN3·자정공백·UP자가발전·감시",
        "",
        "<b>1) P0-1 SQLite — immutable 폐기 수정안</b>",
        f"· 실운영 크기 WAL 동시쓰기: immutable <b>{w['immutable']['errors']}/{w['immutable']['n']} malformed</b>"
        f"·최대 {w['immutable']['max_missing']}봉 누락 / mode=ro·수정안 <b>0오류·0누락</b>",
        f"· 패치 {s['patch']['bytes']:,}B·{s['patch']['hunks']}hunk(+{s['patch']['added']}/−{s['patch']['removed']})"
        f"·롤백 2경로 복원 확인 · 신호·체결·청산 회귀 {inv['regression']['orig_pass']}/35 동일",
        f"· 경로 지연: 원본 ro {rl['mode_ro']['sec']}초 / backup 기본 <b>{rl['snapshot']['sec']}초</b> →"
        f" 진행콜백+15초 상한 <b>{rl['snapshot_bounded'].get('sec')}초</b>",
        "· <b>복제본 bar_receipts 가 11-21 에 정지</b>(5,872행 vs 원본 301,587) → 영수증 없으면"
        " <code>data_incomplete:receipts_missing</code> 으로 명시 차단(조용한 0신호 방지)",
        "",
        "<b>2) P0-2 GEN3 — 승인 패키지</b>",
        "· forward_tracker 해시 67차 기록과 동일(<code>7644cecb</code>) · 패치 apply/롤백 재검증 완료",
        f"· 라이브는 <b>지금도 day_seed.ok=false</b> (09:15·09:25·09:30 universe 0 → 탐지 생략)",
        "",
        "<b>3) P0-3 자정 공백 — 70분 무탐지는 사실이 아님</b>",
        f"· 라이브 01:00~01:30 신호 <b>{B['p0_2_gen3']['live']['n_01_00_01_30']}건</b> · 4일 시뮬 01:00–01:25 "
        f"<b>{A['bucket_stats']['01:00-01:25']['n']}건</b>",
        f"· 실제 제약은 정의의 60분 최소 관측(00:00–01:00) · A≡B(시드는 이 구간에서 무영향)",
        f"· C(전일 초기화+교차일)로 00–01시 개방: {C['bucket_stats']['00:00-01:00']['n']}건 "
        f"<b>평균 {C['bucket_stats']['00:00-01:00']['mean_pct']}%·승률 "
        f"{C['bucket_stats']['00:00-01:00']['win_rate']*100:.1f}%</b>"
        f"(전체 {C['mean_net_pct']}%, CI {C['boot_ci95']}) → <b>경제성 없음</b>",
        f"· 관측부족 왜곡: pos 편향 {md['distortion']['mean_pos_bias']}·게이트 뒤집힘 "
        f"{md['distortion']['gate_flip_rate']}",
        "",
        "<b>4) P0-D UP prod — 배선 누락 + 격리 완주</b>",
        "· 원인: <code>prod_markets</code> 기본값 [KR,US]·GLOBAL 상태 부재 → UP prod 11-20 22:51 이후 <b>0회</b>",
        f"· 격리 원장에서 [UP,KR,US] 로 rotate(<b>272 격자 평가</b>)→sync→scan(8회)→settle→evaluate→rotate 완주"
        f" · <b>prospective {iso_['post']['prospective']}건</b>·라벨 {iso_['post']['labelled']}건",
        "· 부작용: 5단계×3시장 = <b>7.5시간</b> 순환(단계 수 조정 필요)",
        "",
        "<b>5) P1-D 운영 감시</b>",
        f"· 02:28~04:02 8개 액션 동시 정지(개별 89.7~91.9분·자가발전 119.7분) · 보수 기준 "
        f"{lg['frm'][11:16]}~{lg['to'][11:16]} <b>{lg['duration_min']}분·{lg['max_silent']}개</b>",
        f"· UP 1분봉 공백 90분 <b>전부 백필</b> · KR/US 는 정규장 밖",
        f"· 복제본 오늘 ok {ops['replica']['today_counts']['ok']}·no-json {ops['replica']['today_counts']['nojson']}"
        f"·skip {ops['replica']['today_counts']['skip']} <b>경보 없음</b>",
        f"· 자가발전 UP 12h 21회 중 budget_stop 9·completed 1·passed 0 · 격자 272×3 전부 기각(등록 0)",
        "· healthcheck 54판정: PASS {}/WARN {}/DEGRADED {}/INFO {} → {}".format(
            hc['counts'].get('PASS'), hc['counts'].get('WARN'), hc['counts'].get('DEGRADED'),
            hc['counts'].get('INFO'), hc['verdict']) +
        " · DEGRADED 4(GEN3×2·UP prod·수집기 실패)",
        "",
        f"<b>회귀검증 {v['pass_']}/{v['total']} PASS</b> · P0-A/B/C/D·P1-D 전부 PASS",
        "· 운영 변경은 <b>전부 승인 대기</b>(GEN3 패치·p55 읽기경로·prod_markets 1행·감시 등록)",
    ]
    return "\n".join(lines)


def main() -> int:
    dry = "--dry-run" in sys.argv
    force = "--force" in sys.argv
    text = build()
    if dry:
        print(text)
        return 0
    if MARK.exists() and not force:
        prev = json.loads(MARK.read_text(encoding="utf-8"))
        if prev.get("sent"):
            print(json.dumps({"skipped": True, "reason": "already_sent", "at": prev.get("at")},
                             ensure_ascii=False))
            return 0
    tg = T.Telegram()
    ok = tg.send(text)
    out = {"sent": bool(ok), "at": str(T.now_kst()), "chars": len(text),
           "reason": None if ok else getattr(tg, "reason", "unknown")}
    MARK.parent.mkdir(parents=True, exist_ok=True)
    MARK.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
