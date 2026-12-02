#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 공개 상태(`research/evaluation_summaries/p108_public_status_20261202.json`) 복구 반영.

2026-12-02 17:35 감사(#28377 P2)가 적발한 **신규 표본 적재 정지**(12-01 23:32 ~ 12-02 17:26, 0행)를
수리한 뒤, 공개 요약을 실측으로 갱신한다. 스키마(`p108_public_status/1.0.0`)는 유지하고
`recovery_2026_12_02` 블록에 원인·수정·실측 증거·남은 한계를 남긴다.

읽기 전용: 엔진 원장은 mode=ro. 쓰기는 이 JSON 한 파일뿐.
실행: python3 research/p108_public_status_20261202_refresh.py
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("/workspace")
DB = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "p108_engine.db"
STATUS = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "p108_status.json"
OUT = WS / "research" / "evaluation_summaries" / "p108_public_status_20261202.json"
KST = timezone(timedelta(hours=9))


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST).isoformat(timespec="seconds")


def main():
    old = json.loads(OUT.read_text(encoding="utf-8")) if OUT.exists() else {}
    c = sqlite3.connect("file:%s?mode=ro&immutable=1" % DB, uri=True)
    q = lambda s, p=(): c.execute(s, p).fetchall()  # noqa: E731
    now = datetime.now(KST)

    rounds = dict(
        total=q("select count(*) from p108_rounds")[0][0],
        last=dict(zip(("round_id", "at", "window_id", "tested", "promoted", "watch", "rejected"),
                      q("select round_id,at,window_id,tested,promoted,watch,rej from p108_rounds"
                        " order by at desc limit 1")[0])),
        last_24h=dict(zip(("rounds", "tested", "promoted", "watch", "rejected"),
                          q("select count(*), sum(tested), sum(promoted), sum(watch), sum(rej)"
                            " from p108_rounds where at >= datetime('now','-1 day')")[0])))
    r7 = q("select count(*), sum(tested), sum(promoted) from p108_rounds where at >= datetime('now','-7 day')")[0]
    rounds["last_7d"] = dict(rounds=r7[0], tested=r7[1], promoted=r7[2])
    rounds["note"] = ("2026-12-01 23:32 ~ 12-02 17:26 사이 회차는 계속 돌았지만 신규 표본 적재가 0행이라 "
                      "같은 10일 창을 재평가했다(회차 수·시험 수가 부풀려진 구간이다).")

    by_day = {d: n for d, n in q("select day, count(*) from p108_samples group by day"
                                 " order by day desc limit 6")}
    max_bar = q("select max(bar_ts) from p108_samples")[0][0]
    last_round = json.loads(q("select json from p108_rounds order by at desc limit 1")[0][0] or "{}")
    samples = dict(
        total=q("select count(*) from p108_samples")[0][0],
        by_day=by_day,
        max_bar_ts=int(max_bar), max_bar_kst=kst(max_bar),
        new_2026_12_02=q("select count(*) from p108_samples where day='2026-12-02'")[0][0],
        markets_2026_12_02=q("select count(distinct symbol) from p108_samples where day='2026-12-02'")[0][0],
        ingest_state=dict(last_round.get("ingest") or {},
                          phases=last_round.get("phases"),
                          hf_attach=last_round.get("hf_attach")),
        window=(dict((k, (last_round.get("window") or {}).get(k))
                     for k in ("id", "days", "rows", "day_lo", "day_hi")) or old.get("samples", {}).get("window")))
    samples["ingest_state"].pop("error", None)

    hf = q("select day, count(*), sum(case when hf_ts is not null and hf_ts>0 then 1 else 0 end)"
           " from p108_samples group by day order by day desc limit 6")
    hf_join = {d: dict(n=n, joined=h or 0, rate=round((h or 0) / n, 4)) for d, n, h in hf}

    trials = dict(
        trials=q("select count(*) from p108_trials")[0][0],
        distinct_candidates_in_trials=q("select count(distinct cand_id) from p108_trials")[0][0],
        candidate_table=q("select count(*) from p108_candidates")[0][0],
        verdicts={v: n for v, n in q("select verdict, count(*) from p108_trials group by 1")},
        reject_reasons={r: n for r, n in q("select reason, count(*) from p108_trials"
                                          " where verdict='rejected' group by 1 order by 2 desc")},
        oos_days_distribution={str(k): v for k, v in
                               q("select n_oos_days, count(*) from p108_trials group by 1 order by 1")},
        note="모든 시험의 OOS 가 1~3일이다 — 승격·기각 판정의 표본 폭이 3일을 넘지 않는다.")

    doc = dict(old)
    # 2026-12-02 P108 1.3.0 — 매 회차 지표(적재량·HF 결합률·실측 비용 적용률)와 정체 감지를 공개 상태에 싣는다.
    #   엔진이 회차마다 state/p108_round_metrics.json 을 쓰고, 감사 아카이브가 state/*.json 을 게시한다.
    try:
        rm = json.loads((STATUS.parent / "p108_round_metrics.json").read_text(encoding="utf-8"))
    except Exception:
        rm = None
    doc.update(
        schema="p108_public_status/1.0.0",
        generated_at=now.isoformat(timespec="seconds"),
        generated_by="research/p108_public_status_20261202_refresh.py (P108 적재 정지 수리 후 실측 갱신)",
        engine=last_round.get("engine", old.get("engine")),
        source="scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db (mode=ro)",
        rounds=rounds, samples=samples, hf_orderbook_join=dict(
            basis="p108_samples.hf_ts > 0 비율 (15초 호가 → 표본 결합)",
            by_day=hf_join,
            resolution="2026-12-02 부터는 적재 뒤 **필요한 종목·구간만** 읽어 붙인다(전 테이블 스캔 제거).",
        ),
        candidates_trials=trials,
        per_round_metrics=rm,
        stagnation=dict(
            alert_file="scheduled-actions/🔬-자가발전-패턴-연구/state/p108_alerts.jsonl",
            rule="적재 0행/시험 0건 3회 연속 → 자동 복구(전 구간 훑기 재무장·센서스 서명 초기화), 6회 → 경보. 새 예약 슬롯 없음.",
            engine="p108/1.3.0"),
        recovery_2026_12_02=dict(
            found_by="GPT 독립 감사 #28377 (P2) 2026-12-02 17:35 / research/reports/audit_p2_p3_research_20261202.md",
            symptom="12-01 23:32 이후 신규 표본 적재 0행(12-02 0건). 회차는 계속 돌며 같은 10일 창만 재평가.",
            cause=[
                "회차 예산 14초 중 적재 몫이 `t_start + budget*0.5 = 7초`로 **회차 시작 기준**이었다.",
                "그보다 먼저 15초 호가 색인을 `where ts >= ?` 로 읽었는데, `ob_hf` 는 WITHOUT ROWID "
                "PK(market,ts) 라 **전 테이블 스캔**이다(928,382행·68MB). 캐시가 식으면 9.7~16.2초.",
                "적재는 진입 즉시 예산 초과(budget_hit) → `bars.empty` → new=0.",
                "종전의 소급 경로(⑥)도 같은 전 테이블 스캔이라 늘 기한에 끊겼다(12-01 HF 결합률 87.7%).",
            ],
            change=[
                "적재를 회차 첫 본작업으로 올리고, 적재 예산을 **적재 시작 시점부터** 상대 산정"
                "(min(hard_end-EVAL_RESERVE, 시작+max(2.5, budget*0.45))).",
                "15초 호가를 적재 **뒤에**, 표본이 실제로 필요로 하는 **종목·시각만** PK 구간으로 읽어 붙인다"
                "(`attach_hf`, `load_hf_frame(markets=, ts_from=, ts_to=, diag=False)`). 0.02~1.0초.",
                "전 테이블 스캔 진단질의(min/max) 제거, 기한 초과 시 무기한 재시도 금지(회차 예산 보호).",
                "같은 병의 **마이크로 적재**도 고쳤다: 28MB(34만행) 전체 읽기가 1.8초 기한을 넘겨"
                "`None` 이 되면서 12-01 저녁부터 새 표본이 전부 `cost_src=fallback`(0.50% 보수비용)이었다."
                " 이제 적재가 보는 구간(보통 7시간)만 읽는다(0.13초).",
                "값은 채우지 않는다 — HF 미확인 표본은 NULL 로 남기고 다음 회차가 잇는다(마이크로·바이낸스와 같은 규율).",
            ],
            evidence=[
                "수리 후 실회차(18:11:12 KST): new=475행 · markets=16 · 적재 3.46초 · hf_index 0.00초 "
                "· hf_attach 695 NULL → 475 부착(27종목, 15,471행 읽기 0.99초) · tested 48 · 회차 14.49초.",
                "18:35:33 회차(마이크로 수리 후): micro 13,496행 0.15초 · new=388행(전부 cost_src=measured,"
                "실측 스프레드 1.9~91.3bp) · hf_attach 608→388 부착 1.08초 · tested 62 · 12.72초.",
                "17:41:22 회차(수리 중간 상태): new=791행 · tested 46.",
                "12-02 표본 0 → 1,654행(16종목), HF 결합 96%대.",
                "표본 총계 160,505 → 162,159(18:35 기준).",
            ],
            tests=[
                "research/tests/test_p108_ingest_priority_20261202.py (신규 4검사 PASS): "
                "좁힌 HF 읽기 == 전 구간 읽기(비트 동일), attach_hf == 인라인 부착, "
                "느린 HF 에서도 적재 우선·평가 도달, 적재 예산의 상대 산정.",
                "research/tests/test_p108_data_normalization.py 5/5, test_p111_hf_orderbook.py 5/5, "
                "test_p113_exit_upgrade.py 6/6, test_p122_fixes.py 9/9 PASS.",
                "test_p113_exit_upgrade.py T5 는 t0 가 11-20 고정이어서 10일 창을 벗어나 0건이 되던 "
                "**날짜 의존 실패**를 함께 고쳤다(봉 구간을 지금 기준 상대값으로).",
            ],
            residual=[
                "12-02 표본이 16종목·14:48 이후로만 채워진 것은 **1분봉 수집기 지연** 때문이다. "
                "KRW-BTC 실측: 11:30~14:45 KST 봉의 수신 지연이 1~3시간(최대 10,827초)으로, "
                "P108 의 stale 규칙(수신 600초 초과)이 **정직하게** 제외했다. 그 구간은 거래 가능한 신호가 아니다.",
                "같은 이유로 12-02 10:00~11:00 KST 이전 구간도 표본이 비어 있다(수집기 정지·백필).",
                "1분봉 6시간 창에서 121봉 연속(3분 이하 결번)을 만족하는 종목은 159개 중 32개뿐이다(중앙 최장 연속 26봉).",
                "12-01 19:58 KST 표본 220행은 그 시각 HF 스냅숏이 없어 NULL 로 남아 있다(값을 0으로 메우지 않는다).",
            ],
        ),
        live_lock="실거래 연결 없음(live_enabled: false 유지). 이 수리는 연구 엔진 내부 경로만 바꾼다.",
    )
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    c.close()
    print(json.dumps(dict(out=str(OUT), samples=doc["samples"]["total"],
                          new_2026_12_02=doc["samples"]["new_2026_12_02"],
                          rounds=doc["rounds"]["total"], trials=doc["candidates_trials"]["trials"]),
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
