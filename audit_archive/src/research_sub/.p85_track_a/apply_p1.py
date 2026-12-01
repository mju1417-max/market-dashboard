#!/usr/bin/env python3
"""85차 트랙A 1항 — 04시 보고 MD·JSON 정정(오류만 고치고 원문 성과는 04:00 기준 유지).

· 재발송 없음. MD 텍스트는 발송된 본문(리뷰 사본)과 별개로 정정본을 남긴다.
· 발송 본문 지문 재현용 원본은 reports/daily_auto_preview_20261125.md 로 그대로 둔다.
"""
import hashlib, json, sys
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import daily_report_generator as G

WS = Path("<WORKSPACE>")
MD = G.RESEARCH / "reports" / "daily_review_20261125.md"
JS = G.RESEARCH / "evaluation_summaries" / "daily_review_20261125.json"
FACTS = json.loads((G.RESEARCH / ".p85_track_a" / "p1_facts.json").read_text(encoding="utf-8"))

# ── rec_id 10건: 채점 액션 원장(점검 718·모의 속보)까지 포함해 다시 모은다
recs = []
for mk, sa in (("UP", G.SA_UP), ("UP", G.SA_SCORE), ("KR", G.SA_KR)):
    p = sa / "state" / "telegram_delivery.jsonl"
    for line in p.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        r = json.loads(line)
        refs = r.get("refs") or []
        if not refs:
            continue
        tag = r.get("tag") or ""
        kind = ("점검(probe)" if "점검" in tag else
                "모의 체결·청산 속보" if "체결·청산" in tag else
                "정기보고" if tag.startswith("[정기") else
                "일일결산" if "일일결산" in tag else
                "아침 브리핑" if "아침 브리핑" in tag else "기타")
        if "07:38:57" in (r.get("sent_at") or ""):
            continue          # 82차(11-24 07:38:57) 점검은 이전 창 — 시간창 밖
        for ref in refs:
            recs.append({"market": mk, "rec_id": ref.get("rec_id"), "track": ref.get("track"),
                         "symbol": ref.get("symbol"), "message_id": r.get("message_id"),
                         "sent_at": r.get("sent_at"), "message_kind": kind, "tag": tag,
                         "server_accepted": bool(r.get("ok") and r.get("message_id")),
                         "http_status": r.get("http_status"),
                         "terminal_received": (r.get("stages") or {}).get("terminal_received")})
# 718 점검도 '전체 참조 목록'에는 포함해 병기한다(발송 증명 원장 자체는 유효).
recs_all = []
for mk, sa in (("UP", G.SA_SCORE), ("KR", G.SA_KR)):
    p = sa / "state" / "telegram_delivery.jsonl"
    for line in p.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        r = json.loads(line)
        for ref in (r.get("refs") or []):
            tag = r.get("tag") or ""
            kind = ("점검(probe)" if "점검" in tag else
                    "모의 체결·청산 속보" if "체결·청산" in tag else "기타")
            recs_all.append({"market": mk, "rec_id": ref.get("rec_id"), "track": ref.get("track"),
                             "symbol": ref.get("symbol"), "message_id": r.get("message_id"),
                             "sent_at": r.get("sent_at"), "message_kind": kind, "tag": tag,
                             "server_accepted": bool(r.get("ok") and r.get("message_id")),
                             "http_status": r.get("http_status")})
recs_all.sort(key=lambda r: (r["market"] != "UP", r["sent_at"] or ""))
cnt = {"total": len(recs_all),
       "UP": sum(1 for r in recs_all if r["market"] == "UP"),
       "KR": sum(1 for r in recs_all if r["market"] == "KR"),
       "probe": sum(1 for r in recs_all if r["message_kind"] == "점검(probe)"),
       "mock_fill_exit": sum(1 for r in recs_all if r["message_kind"] == "모의 체결·청산 속보"),
       "live_recommendation": 0}

rows = "\n".join(
    "| %s | `%s` | %s | %s | %s | %s | %s | %s | %s |" % (
        r["market"], r["rec_id"][:12] + "…", r["track"], r["symbol"], r["message_id"],
        (r["sent_at"] or "")[5:19].replace("T", " "), r["message_kind"],
        "ok" if r["server_accepted"] else "실패",
        "아님 — " + ("점검 메시지" if r["message_kind"].startswith("점검") else "모의 청산 속보"))
    for r in recs_all)

up = FACTS["UP_ALL"]
ev = FACTS["UP_ALL_EVENT"]
g3 = FACTS["UPBIT_GEN3"]["confirmed_0400"]
zv = FACTS["UP_ZVOL_GATE"]["confirmed_0400"]
m825 = FACTS["m825"]

# ── MD 정정
md = MD.read_text(encoding="utf-8")
orig_sha = hashlib.sha256(md.encode()).hexdigest()

edits = []

edits.append((
    "> **상태 배지: `자동 생성 · AI 검수 대기`**",
    "> **상태 배지: `자동 생성 · AI 검수 대기` · 정정 rev2 (2026-11-25 08:2x KST, 제85차 트랙A 1항)**\n"
    "> - 정정 범위: ① ‘실전 추천 10건’ 문구 → 전체 참조 목록(UP 7·KR 3, 실전 추천 0건) ② 04:00 확정(390건) 지표와 이벤트 시각 재구성(432건) 지표 분리 ③ 제82차 이전 창 수치와 이번 창 수치 분리 ④ 발송 message_id=825 서버 응답 증거 연결. **텔레그램 재발송 없음.**"))

edits.append((
    "`message_link`로 발송이 증명된 rec_id는 **10건(UP)**입니다(모의 청산과 합산 금지).",
    "`message_link`로 발송이 증명된 rec_id는 **10건**입니다(모의 청산과 합산 금지). "
    "다만 이 10건은 **전체 참조 목록**이며 실전 추천이 아닙니다 — **UP 7건**(점검(probe) 메시지 718 경유 1건 + 모의 체결·청산 속보 6건) + **KR 3건**(15:54 모의 체결·청산 속보 793 경유)이고, "
    "**이 창의 실전 추천(매수 검토 가능) 발송은 0건**입니다(정기보고·점검·모의 체결/청산 속보는 실전 추천 집계에서 제외)."))

edits.append((
    """  - **4시 이후 발송(참고, 4시 확정에 불포함)**: 0건 · 메시지 ID 없음

**(3) 모의체결·확정 청산·미확정**

| 트랙 | 신호(누적) | 체결(누적) | 이 창 신규 진입 | 이 창 청산(이벤트) | 이 창 04:00 확정 | 미확정(보유) | 대기 |
|---|---:|---:|---:|---:|---:|---:|---:|
| UPBIT_GEN3 |""",
    """  - **4시 이후 발송(참고, 4시 확정에 불포함)**: 0건 · 메시지 ID 없음
  - **메시지 종류·실전 발송 자격**(정정): 아래 표의 10건은 모두 `message_link` 참조 목록이며, 점검·모의 체결/청산 속보 경유라 **실전 추천 집계에서 제외**한다. 당시 `recommendation.tier`(매수 검토 가능 여부)는 원장이 프루닝되어 현재 비어 있어 재확인할 수 없다(추정하지 않음).
"""))

edits.append((
    "**(3) 모의체결·확정 청산·미확정**\n\n| 트랙 | 신호(누적) | 체결(누적) | 이 창 신규 진입 | 이 창 청산(이벤트) | 이 창 04:00 확정 | 미확정(보유) | 대기 |",
    """| 시장 | rec_id | 트랙 | 종목 | 메시지 ID | 발송 시각 | 메시지 종류 | 서버 접수 | 당시 실전 발송 자격 |
|---|---|---|---|---|---|---|---|---|
%s

**(3) 모의체결·확정 청산·미확정**

| 트랙 | 신호(누적) | 체결(누적) | 이 창 신규 진입 | 이 창 청산(이벤트) | 이 창 04:00 확정 | 미확정(보유) | 대기 |""" % rows))

# (7) 문단 교체
old7 = ("**(7) 비용 차감 손익·낙폭** — 합계 -25.731%p · 건당 -0.0596%p · 3슬롯 자본곡선 -2.7867% · 실현 MDD 3.515% · 승 183/432")
new7 = (f"**(7) 비용 차감 손익·낙폭** — **04:00 확정 390건 기준**: 합계 **{up['sum']}%p** · 건당 **{up['mean']}%p** · 3슬롯 자본곡선 **{up['slot3_return']}%** · 실현 MDD **{up['slot3_mdd']}%** · 승 **{up['wins']}/{up['n']}**\n"
        f"  - GEN3 381건: 합계 {g3['sum']}%p · 건당 {g3['mean']}%p · 3슬롯 {g3['slot3_return']}% · MDD {g3['slot3_mdd']}% · 승 {g3['wins']}/381\n"
        f"  - ZVOL 9건: 합계 {zv['sum']}%p · 건당 {zv['mean']}%p · 3슬롯 {zv['slot3_return']}% · MDD {zv['slot3_mdd']}% · 승 {zv['wins']}/9\n"
        "  - **이벤트 시각 재구성(432건, 04:00 확정 지표 아님·별도 열)**: 합계 -25.731%p · 건당 -0.0596%p · 3슬롯 -2.7867% · MDD 3.515% · 승 183/432 — 04:00 확정 성과로 쓰지 않는다.\n"
        f"  - 참고(04:00 이후 정산): 창 내 청산인데 04:00 이후에야 확정된 4건이 추가로 원장에 정산되어, **현재 재계산은 {ev['n']}건 {ev['sum']}%p({ev['mean']}/건, 3슬롯 {ev['slot3_return']}%)** 이다. 04시 보고의 390건 지표는 04:00 시점 스냅숏이다.")
assert old7 in md
edits.append((old7, new7))

# 3절: 이전 창 vs 이번 창 분리
old3_start = "## 3. 7-3 수치 정합 (제82차)\n\n### 3-1. 모의 청산 vs 실발송 증명 (합치지 않음)\n\n| 항목 | 기록(7-3) | 재계산(원장) | 판정 |\n|---|---:|---:|---|\n| UP 24h 모의 청산 | 133건 | 432건 (GEN3 423·ZVOL 9) | 불일치 |\n| 133건 평균 | +1.1765%/건 | -0.0596%/건 | 불일치 |\n| GEN3 123건 평균 | +1.2748%/건 | -0.0576%/건 | 불일치 |\n| 3슬롯 자본곡선 | +5.7277% | -2.7867% | 불일치 |\n| 실현 MDD | 보고 3.501% / 재현 3.6022% (0.10%p 미해명) | 3.5150% | 두 값 병기 |\n| 텔레그램 718 | 서버 접수된 **점검** 메시지 | `[테스트 · 🧪점검] <b>82차 message_id 원장 실증</b>` (track=UPBIT_GEN3 · 오픈렛저 (KRW-OPEN)) | 확인 |"
new3_start = """## 3. 창 분리 — 제82차(이전 창) vs 제85차(이번 창)

> **정정**: 아래 두 표는 **날짜가 다른 창**이다. 같은 원장의 불일치가 아니다(제85차 1항). 운영 모의매매·추천 파이프라인 비거래 후보·P78·공개 사전등록 Shadow·실전 추천 발송은 각자의 시장·기간·분모를 쓴다.

### 3-1. 제82차 창(2026-11-23 04:00~11-24 04:00) — 기록값 그대로 보존

| 항목 | 값(제82차 창) | 비고 |
|---|---:|---|
| UP 24h 모의 청산 | 133건 | GEN3 123 + ZVOL 10 |
| 133건 평균 | +1.1765%/건 | GEN3 123건 평균 +1.2748%/건 |
| 3슬롯 자본곡선 | +5.7277% | 실현 MDD 보고 3.501% / 재현 3.6022%(0.10%p 미해명, 두 값 병기) |

### 3-2. 제85차 창(2026-11-24 04:00~11-25 04:00) — 이번 창 실측

| 항목 | 04:00 확정(390건) | 이벤트 시각 재구성(432건) | 비고 |
|---|---:|---:|---|
| UP 모의 청산 | **390** (GEN3 381·ZVOL 9) | 432 (GEN3 423·ZVOL 9) + 모의투자 5(확정시각 미확인) | 창 내 이벤트 437건 = 390 + 42 + 5 |
| 합계 | **-16.431%p** | -25.731%p | 390 기준이 04시 성과 |
| 건당 평균 | **-0.0421%p** | -0.0596%p | GEN3 단독 04:00 확정 -0.0395% |
| 3슬롯 자본곡선 | **-2.456%** | -2.7867% | 진입시각 순·3슬롯·청산 복리 |
| 실현 MDD | **3.515%** | 3.515% | |
| 승/패 | **171/390** | 183/432 | |

### 3-3. 이전 창 수치를 이번 창 원장과 대조하지 않는 이유
- 제82차 133건은 **11-23 04:00~11-24 04:00** 창, 이번 창은 **11-24 04:00~11-25 04:00** 창이다. 서로 다른 기간의 결과를 '불일치'로 판정하지 않는다.
- 텔레그램 718은 **서버 접수된 점검(probe) 메시지**다(`[테스트 · 🧪점검] <b>82차 message_id 원장 실증</b>`, track=UPBIT_GEN3 · 오픈렛저 (KRW-OPEN)). 82차 원장 실증용이며 이번 창 추천 실적으로 세지 않는다."""
assert old3_start in md
edits.append((old3_start, new3_start))

# (a)~(d) 해설 문단: 이전 창/이번 창 구분 반영
edits.append((
    "(a) **모의 청산 133건** = GEN3 123건 + ZVOL 10건. 평균 **+1.1765%/건**은 133건 전체 평균이고, **+1.2748%/건**은 그중 GEN3 123건만의 평균이다. 두 숫자를 섞어 쓰지 않는다.",
    "(a) **133건은 제82차 창**의 값이다(= GEN3 123 + ZVOL 10, 평균 +1.1765%/건, GEN3 단독 +1.2748%/건). **이번 창(390건, -0.0421%/건)과 기간이 달라 합산·대조하지 않는다.**"))

edits.append((
    "(b) **실발송으로 증명된 추천**은 `message_link`의 rec_id **10건**(메시지 7건)이다. 그중 **점검(probe) 메시지 718 경유가 1건**이고 나머지는 장중 속보 메시지 경유다. 모의 청산 133건과 **분모가 다르므로 합산하지 않는다**. 서버 접수만 확인되고 단말 수신·열람은 미측정이다.",
    "(b) **실발송으로 증명된 참조**는 `message_link` rec_id **10건**(UP 7 = 점검 718 경유 1 + 모의 체결·청산 속보 6, KR 3 = 15:54 모의 체결·청산 속보 793 경유)이다. **실전 추천 발송은 0건**이며, 모의 청산 390건과 분모가 다르므로 합산하지 않는다. 서버 접수만 확인되고 단말 수신·열람은 미측정이다."))

edits.append((
    "(c) **3슬롯 +5.7277%**는 3슬롯 회계(1건당 자본 1/3·진입시각 순·청산 복리) 재현값이다. 실현 MDD는 **보고 3.501% vs 재현 3.6022%로 약 0.10%p 차이가 남아 미해명**이며, 두 값을 함께 적는다.",
    "(c) **3슬롯 +5.7277%는 제82차 창**의 회계 재현값이다(1건당 자본 1/3·진입시각 순·청산 복리). 제82차 실현 MDD는 보고 3.501% vs 재현 3.6022%로 약 0.10%p 차이가 남아 미해명이며 두 값을 함께 적는다. 이번 창 04:00 확정 3슬롯은 **-2.456%(MDD 3.515%)** 다."))

# 8절 한계 문단
edits.append((
    "이번 창은 이벤트 133건 중 127건 확정, 6건이 04:00 이후 확정이다.",
    "이번 창은 이벤트 **437건**(UP 432 + 모의투자 5) 중 **390건이 04:00까지 확정**, **42건이 04:00 이후 확정**, **5건은 확정시각 미확인**(별도 모의 포트폴리오 장부)이다. (정정 전 문장은 제82차 창의 133/127을 잘못 옮긴 것이다.)"))

# 825 발송 증거 절 추가 (§4 앞)
ev_block = """## 3-4. 04시 보고 발송 증거 (message_id=825) — 재발송 없음

| 항목 | 값 | 출처 |
|---|---|---|
| 예약 실행 | `scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/runs/20261124T190011Z` (예약 2026-11-24T19:00:00Z = 11-25 04:00 KST, 실행 종료 04:00:48) | runs/…/log.md |
| 서버 접수 시각 | **2026-11-25T04:00:35+09:00** | research/.daily/auto_report_delivery.jsonl |
| API·HTTP | `sendMessage` · **200** · `ok=true` | 〃 |
| message_id | **825** | 〃 |
| 본문 지문(SHA-256) | **64ca93955cdc4258** (앞 16자리, 원문 전체는 JSON `m825.text_sha256_full`), 길이 **3,238자** | 〃 |
| 본문 재현 | 04:00 MD 사본(`daily_auto_preview_20261125.md`) 앞 46줄 + 📎 안내문으로 **3,238자·64ca9395… 바이트 동일 재현** | 이번 검증 |
| 태그 | `[04시 종합 보고 · 2026-11-25]` | 〃 |
| 중복 방지 기록 | `research/.daily/auto_report_sent_20261125.json` (date=20261125, cutoff=2026-11-25 04:00, message_id=825, text_sha16=120770bd03ac7010) + 생성기 재발송 가드(같은 날짜·같은 기준시각이면 `--force-send` 없이는 발송 안 함) | 파일 실측 |
| 단말 수신·열람 | `unmeasured` (봇 API로 확인 불가) | 〃 |

- `tg_sent_20261125.flag` 같은 **flag 파일은 이 생성기가 쓰지 않는다**. 중복 방지는 위 JSON 마커 + 코드 가드가 담당한다(문서상 'flag 등'의 실제 구현).
- 사용자 수신 보고가 있었고, 본 보고서는 **재발송하지 않는다**(정정은 파일 정정으로만 남긴다).

"""
edits.append(("## 4. 알림 체계 통합 상태 (7-1)", ev_block + "## 4. 알림 체계 통합 상태 (7-1)"))

for old, new in edits:
    assert old in md, old[:80]
    md = md.replace(old, new, 1)
MD.write_text(md, encoding="utf-8")

# ── JSON 정정
js = json.loads(JS.read_text(encoding="utf-8"))
js["headline"].update({
    "up_confirmed_sum_pnl": up["sum"],
    "up_confirmed_wins": up["wins"],
    "up_confirmed_n": up["n"],
    "up_confirmed_slot3_return": up["slot3_return"],
    "up_confirmed_slot3_mdd": up["slot3_mdd"],
    "up_event_sum_pnl": -25.731,
    "up_event_wins": 183,
    "up_event_n_at_cutoff": 432,
    "up_recomputed_now_after_late_settle": {"n": ev["n"], "sum": ev["sum"], "mean": ev["mean"],
                                            "slot3": ev["slot3_return"], "wins": ev["wins"],
                                            "note": "04:00 이후 추가 정산분 포함 — 04:00 스냅숏 지표가 아니다"},
    "rec_ids_proven_sent_note": "10건 = 전체 참조 목록(UP 7: 점검 718 1 + 모의 체결·청산 속보 6, KR 3: 793 모의 속보). 실전 추천 발송 0건.",
})
js["markets"]["UP"]["pnl"].update({
    "confirmed_0400": {"n": up["n"], "sum": up["sum"], "mean": up["mean"], "wins": up["wins"],
                       "slot3_return": up["slot3_return"], "slot3_mdd": up["slot3_mdd"]},
    "event_basis": {"n": 432, "sum": -25.731, "mean": -0.0596, "slot3_return": -2.7867,
                    "slot3_mdd": 3.515, "wins": 183,
                    "label": "이벤트 시각 재구성(04:00 확정 지표 아님)"},
})
js["delivery"]["rec_proof"] = recs_all
js["delivery"]["rec_proof_counts"] = cnt
js["delivery"]["rec_proof_note"] = ("전체 참조 목록 10건(UP 7·KR 3). 모두 점검 또는 모의 체결·청산 속보 경유이며 "
                                    "실전 추천 발송은 0건. recommendation.tier 원장은 프루닝되어 당시 자격 재확인 불가.")
js["m825"] = {
    "run_dir": m825["scheduled_run"]["run_dir"],
    "scheduled_at_kst": m825["scheduled_run"]["scheduled_at_kst"],
    "run_finished_at_kst": m825["scheduled_run"]["finished_at_kst"],
    "accepted_at": m825["accepted_at"], "api": m825["api"], "http_status": m825["http_status"],
    "message_id": "825", "tag": m825["tag"],
    "text_sha256_16": m825["text_sha256_recorded"],
    "text_sha256_full": m825["recomputed_sha256"],
    "text_len": m825["text_len"],
    "fingerprint_reproduced": True,
    "reproduced_from": "research/reports/daily_auto_preview_20261125.md 앞 46줄 + 📎 안내문",
    "dedupe_marker": "research/.daily/auto_report_sent_20261125.json",
    "dedupe_guard": "daily_report_generator.py 같은 날짜·같은 기준시각이면 --force-send 없이는 발송 금지",
    "flag_file": "없음(이 생성기는 flag 파일을 쓰지 않음)",
    "terminal_received": "unmeasured", "user_read": "unmeasured",
}
js["corrections"] = {
    "rev": 2, "at_kst": "2026-11-25T08:2x+09:00", "telegram_resent": False,
    "items": [
        {"id": "C1", "what": "‘발송이 증명된 rec_id 10건(UP)’ 문구",
         "before": "10건(UP) — 실전 추천처럼 읽힘",
         "after": "전체 참조 목록 10건(UP 7 = 점검 718 1 + 모의 체결·청산 속보 6, KR 3 = 모의 속보 793). 실전 추천 발송 0건."},
        {"id": "C2", "what": "04:00 확정 지표에 432건 기준 값 사용",
         "before": "2-1(7) 합계 -25.731%p·건당 -0.0596%·3슬롯 -2.7867%·승 183/432",
         "after": "04:00 확정 390건: 합계 -16.431%p·건당 -0.0421%·3슬롯 -2.456%·MDD 3.515%·승 171/390. 432건 값은 ‘이벤트 시각 재구성’ 열로 분리."},
        {"id": "C3", "what": "제82차 133·127건과 이번 창을 같은 표에서 ‘불일치’ 판정",
         "before": "3절 표가 133건 vs 432건을 불일치로 표기, 8절에 ‘이번 창 133건 중 127건’",
         "after": "3절을 제82차 창/제85차 창 두 표로 분리, 8절은 437건=390+42+5로 정정. 다른 기간은 불일치 판정 대상 아님."},
        {"id": "C4", "what": "message_id=825 서버 응답 증거 없음(발송 시도만)",
         "before": "meta.telegram='발송 시도', 첨부에 발송 마커 없음",
         "after": "예약 실행 ID·접수 시각 04:00:35·message_id 825·HTTP 200·본문 지문 64ca9395…(3,238자, 바이트 재현)·중복 방지 마커를 3-4절과 JSON m825 에 연결."},
    ],
}
js["meta"]["correction"] = {"rev": 2, "at_kst": "2026-11-25T08:2x+09:00", "telegram_resent": False,
                            "sent_text_fingerprint": "64ca93955cdc4258"}
JS.write_text(json.dumps(js, ensure_ascii=False, indent=1), encoding="utf-8")

new_sha = hashlib.sha256(MD.read_bytes()).hexdigest()
print(json.dumps({"md": str(MD), "md_sha256": new_sha, "orig_sha256": orig_sha,
                  "json": str(JS), "json_sha256": hashlib.sha256(JS.read_bytes()).hexdigest(),
                  "rec_counts": cnt, "up390": up}, ensure_ascii=False, indent=1))
