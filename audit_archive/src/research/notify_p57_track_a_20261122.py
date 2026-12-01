#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_p57_track_a_20261122.py — [변경적용 · 57차 트랙A(안정화패치·10분실행검증)] 텔레그램 1건."""
import json
import sys
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T  # noqa: E402

S = json.loads(Path("<WORKSPACE>/research/evaluation_summaries/gpt_57th_track_a_20261122.json")
               .read_text(encoding="utf-8"))
p = S["item1_patch"]
b = S["item1_before_ops"]
st = S["item1_stress"]
du = S["item2_duration"]
op = S["item2_options"]
ar = S["item1_archive"]
modes = op["modes"]


def pick(prefix):
    for k, v in modes.items():
        if k.startswith(prefix):
            return v
    return {}


one_min = pick("예약 청크 1분")
host = pick("상주 호스트 24시간 연속")
free = pick("상주 호스트 24시간 연속(무료")

msg = "\n".join([
    "<b>[변경적용 · 57차 트랙A(안정화패치·10분실행검증)]</b>",
    f"· 독립검증 <b>{S['verdict']['verification']}</b> · 운영 수집기·동결·예산·원장·운영 check.sh <b>무변경</b> "
    "(REST 0 · 429 Δ0 · 새 예약 0)",
    f"· 패치 <code>{p['patch_sha256'][:16]}…</code> · 적용결과=스테이징본 바이트 동일 "
    f"<code>{p['staged_sha256'][:16]}…</code> · 예산 {p['worst_case_budget_s']}초 &lt; 60초",
    "",
    "<b>1) flock+mktemp 패치 최종본(적용 대기)</b>",
    f"· 8동시: 고유 출력 <b>{st['before']['unique_outputs']} → {st['after']['unique_outputs']}</b> · "
    f"실행구간 겹침 <b>{st['before']['overlap_pairs']}쌍 → {st['after']['overlap_pairs']}쌍</b> · 임시파일 잔여 "
    f"<b>{len(st['before']['temp_leftovers'])} → {len(st['after']['temp_leftovers'])}</b>",
    f"· 변경 전 결함: 8개 중 5~6개가 <b>남의 tick_id</b>를 자기 것으로 읽음(무경보 통과) · 현재 운영은 "
    f"tick {b['ticks']}회·오류 {b['error_ticks']}·겹침 {b['overlaps']}·중복차단 {b['round_duplicates_blocked']}건",
    f"· 예약 샌드박스 실측: flock <code>/usr/bin/flock</code> 동작·2개 동시에서 1초 대기 · "
    f"적용은 <code>git apply</code> 한 줄(sha <code>ebdb7b8f…</code> 확인)",
    "",
    "<b>2) 10분(600초) 단일 연속 수집 — 불가</b>",
    f"· shell 300초 상한: 600초 요청 → <b>{du['measured_max_continuous_s']:.0f}초</b>에서 강제 종료(끊김 없이 받다 잘림)",
    f"· 예약 check 60초 상한: 75초 요청 → <b>{du['scheduled_cap']['killed_at_s']:.0f}초</b>에서 끊김(스케줄러가 '60s wall clock')",
    "· 백그라운드 <code>&</code>·<code>setsid</code> 둘 다 <b>셸 종료와 함께 사망</b>",
    f"· 300종목 실측: <b>{du['ws300']['msgs_per_sec']:.0f} msg/s</b> · 5단 저장 {op['basis']['stored_bytes_per_s']/1000:.0f} KB/s "
    f"(gz 0.54GB/일) · 구독 워밍업 3초 내 300종목",
    "",
    "<b>3) 운영 비교(관측 커버리지 / 저장 / 비용)</b>",
    f"· 현행 5분 tick {pick('현행')['coverage']*100:.1f}% · 0원",
    f"· <b>예약 청크 1분</b> {one_min['coverage']*100:.1f}% · gz 30일 {one_min['storage_gb_per_30d_gz']}GB · <b>0원</b>",
    f"· <b>상주 호스트 24h</b> 100% · gz 30일 {host['storage_gb_per_30d_gz']}GB · <b>약 {host['cost_krw_month']:,}원/월</b>"
    f"(무료 티어 {free['cost_krw_month']}원·유휴 회수 위험)",
    "· 1분봉은 REST 백필로 <b>복구 가능</b>, 5단 호가·체결은 <b>복구 불가</b>(공백=영구 미관측) → 상주 호스트 필요성의 유일한 축",
    "",
    f"<b>4) 14일 아카이브</b>: {ar['verdict']} (참조 액션 {len(ar['scheduled_action_references'])}건)",
    "",
    "<b>결정 필요</b>: ① 패치 적용 승인 ② 1분 청크 예약 ③ 상주 호스트 ④ 아카이브 자동 적재 위치",
])


def main():
    dry = "--dry-run" in sys.argv
    if dry:
        print(msg)
        return 0
    tg = T.Telegram()
    if not tg.ready:
        print("telegram not ready:", tg.reason)
        return 3
    ok = tg.send(msg)
    print(json.dumps({"sent": ok, "reason": tg.reason, "chars": len(msg)}, ensure_ascii=False))
    return 0 if ok else 3


if __name__ == "__main__":
    sys.exit(main())
