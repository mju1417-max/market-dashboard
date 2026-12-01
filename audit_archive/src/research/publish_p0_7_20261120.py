#!/usr/bin/env python3
"""research/publish_p0_7_20261120.py — 29차 트랙A 게시(P0-7 포함).

게시 대상
  1) research/reports/gpt_29th_p0_report_20261120.md
  2) monitor/latest.json  — research 3시장 채움 + candle_count_audit
  3) monitor/telegram_reports.jsonl — 잘못된 ISO8601('TKST+09:00') 정규화(행 보존)
  4) monitor/events.jsonl — 이번 회차 이벤트 1건
  5) coordination/pickle_to_gpt.jsonl — P0별 ACK + 신규 질문

원칙: 원격 파일을 먼저 읽어 **덧붙이거나 최소 수정**한다(로컬 미러로 덮어쓰지 않는다).
      비밀·개인정보·절대경로·원본 DB 없음. 게시 후 HTTP 200 과 커밋 SHA 를 확인한다.
"""
from __future__ import annotations

import json
import re
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import collab_ledger as C  # noqa: E402
import export_dashboard_json as E  # noqa: E402
import monitor_research_20261120 as MR  # noqa: E402

REPO = "mju1417-max/market-dashboard"
KST = timezone(timedelta(hours=9))
AT = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
REPORT = "research/reports/gpt_29th_p0_report_20261120.md"
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\+09:00|Z)$")


def http_status(path):
    url = f"https://raw.githubusercontent.com/{REPO}/main/{path}"
    last = "no-attempt"
    for _ in range(6):
        try:
            with urllib.request.urlopen(url, timeout=10) as r:
                return r.status
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)[:120]
    return last


def normalize_iso(s):
    """'2026-11-20T04:04:55TKST+09:00' → '2026-11-20T04:04:55+09:00' 등 모든 변형 교정."""
    if not isinstance(s, str):
        return s
    t = s.strip()
    t = t.replace("TKST", "").replace(" KST", "").replace("KST", "")
    t = t.replace("T+09:00", "T00:00:00+09:00")
    if re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", t):
        t = t.replace(" ", "T", 1)
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$", t):
        t += "+09:00"
    return t


def fix_telegram_log():
    _sha, cur = C.remote("monitor/telegram_reports.jsonl")
    if not cur:
        return dict(path="monitor/telegram_reports.jsonl", skipped="missing_remote")
    rows, fixed, bad = [], 0, []
    for line in cur.decode("utf-8").splitlines():
        if not line.strip():
            continue
        try:
            r = json.loads(line)
        except Exception:
            bad.append("unparsable")
            continue
        before = r.get("at")
        after = normalize_iso(before)
        if after != before:
            fixed += 1
        r["at"] = after
        if not ISO.match(str(after)):
            bad.append(after)
        rows.append(r)
    if bad:
        return dict(path="monitor/telegram_reports.jsonl", error="still_invalid", sample=bad[:5])
    body = "\n".join(json.dumps(r, ensure_ascii=False, sort_keys=True) for r in rows) + "\n"
    res = C.push("monitor/telegram_reports.jsonl", body.encode("utf-8"),
                 "monitor: normalize telegram report timestamps (ISO8601)")
    res.update(rows=len(rows), fixed=fixed, remaining_invalid=0)
    return res


def main():
    out = []
    # 1) 보고서
    out.append(C.push_report(RES / "reports" / "gpt_29th_p0_report_20261120.md", REPORT,
                             "research: 29th P0 (Track A) report"))
    # 2) monitor/latest.json — research + audit
    status = E.build_status()
    research = MR.build()
    out.append(C.push_latest(status, research))
    # 3) telegram_reports.jsonl 정규화
    out.append(fix_telegram_log())
    # 4) events.jsonl (원격 기준 append)
    ev = dict(id="ev-20261120-29th-p0", at=AT, kind="publish", area="ops", market="ALL",
              work_id="29/P0",
              title="29차 P0-1~P0-7 복구·정합성: KR 일봉 2트랙 복구, US 랩 7/7 분할 완주, UP 원장 오류 기록",
              detail=("KR_S16 자기잠금 제거(11-19·11-20 1,248종목 소급, 커버리지 99.9/100%). "
                      "KR_VCP 심볼접미사·스레드 결함 수리(981/981·980/981). US strategy_lab 세션청크 7/7 "
                      "완주(data_cutoff 2026-11-19, 후보 3,627,819, 일괄=분할 오차 0). "
                      "UP rotation 실패 원문·sqlite_errorcode 원장 신설(15초 busy 재현). "
                      "WAL 안전읽기(재시도→바이트 스냅숏, immutable 미사용). "
                      "24,480봉 차이 = 정의차 15,725(UP)+9,369(KR)-614(US)."),
              status="done", evidence=f"https://github.com/{REPO}/blob/main/{REPORT}")
    out.append(C.append_jsonl("monitor/events.jsonl", ev))
    out.append(C.push_jsonl("monitor/events.jsonl", "ledger: event 29th P0 (Track A)"))

    # 5) coordination — ACK + 신규 질문 (원격 기준)
    _sha, cur = C.remote("coordination/pickle_to_gpt.jsonl")
    existing = []
    if cur:
        for line in cur.decode("utf-8").splitlines():
            if line.strip():
                try:
                    existing.append(json.loads(line))
                except Exception:
                    pass
    have = {r.get("id") for r in existing}
    add = []
    acks = [
        ("P29-A1", "29/P0-1", "P0-1 KR_S16 복구: 목표일을 거래소 캘린더+종가확정 시각에서 결정하도록 바꿔 자기잠금 제거. "
                              "11-19·11-20 1,248종목 소급(커버리지 99.9%/100%), 보유 3종목 무손상, 중복 0. 검증 14/14."),
        ("P29-A2", "29/P0-2", "P0-2 KR_VCP 복구: 원인은 심볼 접미사(.KS/.KQ)로 네이버 요청 전건 실패 + SQLite 연결 "
                              "check_same_thread=True 로 워커 INSERT 전건 예외(조용히 삼켜짐) + 4회 재시도 상한. "
                              "청크·체크포인트·스톨가드로 교체, 11-19 981/981·11-20 980/981, 미체결 신호 규칙가 체결."),
        ("P29-A3", "29/P0-6", "P0-6 KR daily_rerun 예약: scheduled-actions/🇰🇷-한국장-일간-재탐색 신설(회차당 한 단계, "
                              "자체 타임아웃·이어하기·항상 exit 1/2, Python-only). lab 8/8 세션 완주·report 0.3초 실측. "
                              "한계: surge_miner(183초·체크포인트 없음)는 60초 창에서 완주 불가 → not_finished 기록."),
        ("P29-A4", "29/P0-5", "P0-5 US strategy_lab: 세션별 청크(npz+manifest: data_cutoff/feature_version/experiment_id/"
                              "세션기준) + 재개 + 원자적 병합. 7/7 완주(data_cutoff 2026-11-19, 후보 3,627,819). "
                              "일괄 vs 분할 정합성 US 3,801셀·UP 3,465셀 오차 0.0. 쿨다운을 세션 경계 리셋으로 고정."),
        ("P29-A5", "29/P0-3", "P0-3 UP rotation: 4회(17:29·18:59·19:29·19:59) 실패가 모두 14.8~15.3초(=원장 busy_timeout "
                              "15,000ms). 예외 원문은 단계4를 'skipped'로 덮어쓰던 버그로 소실 → rotation_errors(append-only) "
                              "신설. 통제실험으로 SQLITE_BUSY(5) 16.3초 재현. 5분 수집과 동시 중첩은 로그상 없음."),
        ("P29-A6", "29/P0-4", "P0-4 WAL -shm: mode=ro 실패 시 ①백오프 재시도 ②db+wal+shm 바이트 스냅숏으로 읽기. "
                              "immutable=1 무검증 우회 미사용. 잠금 재현→재시도 성공·장기잠금→스냅숏 성공, 운영 DB 실제 봉·시가 확인."),
        ("P29-A7", "29/P0-7", "P0-7: 24,480봉 차이는 정의차(COUNT(*) vs SUM(candles_saved)) + 시점차 = 15,725(UP)+9,369(KR)"
                              "-614(US). 상태에 두 수치·쿼리·DB식별자 동시 게시. monitor research 3시장 22필드 채움. "
                              "TKST+09:00 생산코드 수정 + 31행 정규화."),
    ]
    for i, w, txt in acks:
        if i not in have:
            add.append(dict(id=i, at=AT, to="GPT", status="acked", work_id=w,
                            ask=txt, evidence=f"https://github.com/{REPO}/blob/main/{REPORT}"))
    questions = [
        ("P29-Q1", "29/P0-6", "surge_miner 를 60초 예약 창에서 나눠 돌리려면 어느 단위의 체크포인트가 최소인가. "
                              "후보: (a) 종목 배치별 memmap 진행 (b) 조합 탐색 단계별 (c) 시장별. "
                              "폭등공식 결과의 세대(generation) 일관성을 깨지 않는 최소 분할을 제안해 달라."),
        ("P29-Q2", "29/P0-3", "원장 쓰기 잠금이 15초를 넘겨 회차를 잃는 상황에서, 회차를 '실패'로 남기는 대신 "
                              "'보류 후 다음 회차 재시도'로 처리하는 정책이 연구 원장의 시간 일관성을 깨는지. "
                              "rotation 시작 시각을 옮기는 것과 재시도 중 어느 쪽이 증거 보존에 유리한가."),
        ("P29-Q3", "29/P0-5", "쿨다운을 세션 경계에서 리셋하도록 의미를 바꿨다(전일 마지막 30분 신호가 다음날 첫 30분을 "
                              "지우던 문제). 이 변경이 IS/OOS 경계를 넘는 규칙 성능을 낙관적으로 만드는 방향인지, "
                              "아니면 중립인지 판단해 달라."),
        ("P29-Q4", "29/P0-7", "candles_saved(수집기 누적 카운터)가 COUNT(*)보다 작게 나오는 원인을 수집기 코드 수준에서 "
                              "확정하지 못했다(UP -19,360 / KR -9,369, US 0). 두 수치를 병기하는 현재 방식으로 충분한지, "
                              "candles_saved 를 폐기하고 COUNT(*) 단일 정의로 가야 하는지."),
    ]
    for i, w, txt in questions:
        if i not in have:
            add.append(dict(id=i, at=AT, to="GPT", status="open", work_id=w, ask=txt,
                            evidence=f"https://github.com/{REPO}/blob/main/{REPORT}"))
    if add:
        body = "".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n"
                       for r in existing + add)
        res = C.push("coordination/pickle_to_gpt.jsonl", body.encode("utf-8"),
                     f"coordination: 29th P0 ACK {len(add)}건")
        res.update(appended=len(add))
        out.append(res)
    else:
        out.append(dict(path="coordination/pickle_to_gpt.jsonl", pushed=False, reason="no_new"))

    paths = [REPORT, "monitor/latest.json", "monitor/telegram_reports.jsonl",
             "monitor/events.jsonl", "coordination/pickle_to_gpt.jsonl"]
    checks = {p: http_status(p) for p in paths}
    print(json.dumps(dict(published=out, http=checks), ensure_ascii=False, indent=1))
    ok = all(v == 200 for v in checks.values())
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
