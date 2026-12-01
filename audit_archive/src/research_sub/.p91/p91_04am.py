#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 6단계: 04시 보고 연계 JSON 생성.

- 병렬 트랙이 `daily_report_generator.py`를 동시에 수정할 수 있으므로 **별도 JSON**으로만 남긴다(연결은 04시 생성기 담당).
- 등록·적재·테스트 통과 건수와 **실제 예측력 개선**을 필드로 분리한다(자율 연구 원칙 #19588).
산출: research/evaluation_summaries/gpt_91st_pattern_discovery_20261127.json
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91")
DST = os.path.join(WS, "research", "evaluation_summaries", "gpt_91st_pattern_discovery_20261127.json")
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
SHADOW_STATE = os.path.join(WS, "scheduled-actions", "🔬-p91-up-상승지속-shadow", "state", "p91_up_shadow.json")


def J(name, default=None):
    p = os.path.join(OUT, name)
    try:
        return json.load(open(p))
    except Exception:
        return default if default is not None else {}


def main():
    build = J("build_meta.json")
    V = J("verification.json")
    D = {m: J(f"discovery_{m}.json") for m in ("UP", "KR", "US")}
    CAP = J("capture.json")
    SD = J("signal_detail.json")
    REG = J("registration.json")
    SPEC = J("verify_spec_20261127.json")
    CK = J("checkpoint.json")
    shadow_ledger = {}
    try:
        shadow_ledger = json.load(open(SHADOW_STATE))
    except Exception:
        pass

    # 기존 전략의 OOS 구간 포착률(같은 자로 비교)
    def oos_capture(mkt, K=3):
        P = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
        syms = [str(x) for x in P["symbols"]]
        ts, sym, lab = P["ts"], P["sym"], P["lab"]
        dstr = pd.to_datetime(P["day"] * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()
        oos = dstr >= SPEC["splits"][mkt]["oos_start"]
        idx = np.flatnonzero(lab[:, KS.index(K)] == 1)
        idx = idx[np.lexsort((ts[idx], sym[idx]))]
        last, ev = {}, []
        for i in idx:
            s = int(sym[i])
            if int(ts[i]) - last.get(s, -10 ** 12) >= 7200:
                ev.append(int(i))
                last[s] = int(ts[i])
        ev = np.array(ev, np.int64)
        ev = ev[oos[ev]]
        sys.path.insert(0, OUT)
        from p91_capture import load_entries  # noqa
        entries = load_entries(mkt)
        by = {}
        for s, ep in entries:
            by.setdefault(s, []).append(ep)
        cap = 0
        for i in ev:
            s = syms[int(sym[i])]
            t = int(ts[i])
            if any(t - 3600 <= x <= t + 300 for x in by.get(s, [])):
                cap += 1
        return dict(n_events_oos=int(len(ev)), n_captured=int(cap),
                    capture_rate=round(cap / max(len(ev), 1), 4))

    markets = {}
    for mkt, mv in V["markets"].items():
        rules = mv["results"]
        shadow = [r for r in rules if r["verdict"] == "shadow"]
        hold = [r for r in rules if r["verdict"] == "보류"]
        rej = [r for r in rules if r["verdict"] == "기각"]
        sd = {json.dumps(r["conds"], sort_keys=True): r for r in (SD.get(mkt, {}).get("rules") or [])}
        markets[mkt] = dict(
            data=build.get(mkt, {}),
            split=SPEC["splits"][mkt],
            is_days=len(D[mkt].get("is_days") or []), oos_days=len(D[mkt].get("oos_days") or []),
            rows_is=D[mkt].get("is_rows"), rows_oos=D[mkt].get("oos_rows"),
            events_is=D[mkt].get("events_is"), events_oos=D[mkt].get("events_oos"),
            base_rate_is=D[mkt].get("base_rate_is"), base_rate_oos=D[mkt].get("base_rate_oos"),
            search=dict(n_tests=D[mkt]["search"]["n_tests"], family=D[mkt]["search"]["family_size"],
                        baseline_mean_net=D[mkt]["search"]["baseline_mean_net"]),
            pre_movement=D[mkt].get("pre_movement"),
            event_vs_control_top=sorted(
                [r for r in D[mkt]["event_vs_control"]["rows"] if r["auc_event_vs_control"] is not None],
                key=lambda r: -abs(r["auc_event_vs_control"] - 0.5))[:8],
            candidates=[dict(conds=r["conds"], exit=r["exit"], verdict=r["verdict"],
                             IS={k: v for k, v in r["IS"].items() if k != "per_day"},
                             OOS={k: v for k, v in r["OOS"].items() if k != "per_day"},
                             reason=r["reason"], signal_detail=sd.get(json.dumps(r["conds"], sort_keys=True))) for r in rules],
            counts=dict(shadow=len(shadow), hold=len(hold), rejected=len(rej)),
            capture_full=CAP.get(mkt), capture_oos=oos_capture(mkt),
        )

    # 근거 사건 ID(가설별) — 대기열에서 읽어 보고에 함께 남긴다.
    evidence = []
    try:
        lc = sqlite3.connect(f"file:{REG.get('ledger')}?mode=ro", uri=True)
        for hid, mkt, vj in lc.execute("select hypothesis_id, market, validation_json from hypotheses where hypothesis_id like 'P91_%'"):
            try:
                v = json.loads(vj or "{}")
            except Exception:
                v = {}
            ev = v.get("evidence_events") or []
            evidence.append(dict(hypothesis_id=hid, market=mkt, n=len(ev),
                                 sample=[e["event_id"] for e in ev[:5]],
                                 lead_min=[e.get("lead_min") for e in ev[:5]]))
        lc.close()
    except Exception as exc:
        evidence = [dict(error=str(exc)[:200])]

    doc = dict(
        kind="gpt_91st_pattern_discovery",
        evidence_events=evidence,
        title="91차 — 3시장 누적 데이터 기반 상승 패턴 자동 발굴·등록·OOS 검증",
        at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        directive="research/directives/gpt_91st_pattern_discovery_20261127.md (#19574) + pickle_autonomous_research_principle_20261127.md (#19588)",
        boundaries=dict(db_read="mode=ro only", live_trading=False, live_enabled=False,
                        recommendation_send_locked=True, external_send=0,
                        knowledge_db_backup=REG.get("backup")),
        data_analyzed=dict(
            markets=[m["data"] for m in markets.values()],
            receipt_coverage=dict(
                UP=dict(rows=5872, window="2026-11-18 06:10~11-21 04:12", note="수신 영수증 대부분 미보존 → 신호에 receipt=null 로 정직 기록"),
                KR=dict(rows=2058756, window="2026-11-20 09:01~11-26 15:42"),
                US=dict(rows=2001693, window="2026-11-21 04:12~11-26 09:59")),
            event_convention=("사건 = 전방 60분 고가가 종가 대비 +K% 이상 도달. anchor t는 그 직전 마지막 판단봉, "
                              "종목당 120분 비중복. 가격/유동성 바닥(UP 10원·1천만원, KR 1,000원·5천만원, US $1·$10만) "
                              "**연속 1분봉 기준**(갭 ffill 없음). 89차 관례(ffill 그리드)로 세면 같은 기간 UP +5% 사건이 332 → 1,062건이 된다."),
        ),
        markets=markets,
        self_chosen_task=dict(
            task="기존 눌림(GEN3) 후보군 밖의 **상승 지속형**을 UP 첫 검증 대상으로 삼아 3시장에 같은 골격을 옮겨 검증",
            basis=[
                "89차 P1: 미포착 급등 945/1,020건의 직전 상태가 GEN3 매수 조건의 정반대(레인지 0.48·60분 −0.39%) — 포착률 9.2%는 규칙 구조의 상한",
                "91차 사건-대조군 비교: UP 사건 직전 15분 수익률 중앙 −0.66%, 60분 −0.34%인데 당일 시가 대비 +2.8% — '상승 중 짧은 눌림'이 사건의 공통 전조",
                "지시서 #19574: 'UP의 첫 검증 대상은 기존 눌림 후보군 밖의 상승 지속형'",
            ],
            what_changed=[
                "조건 축을 '저점 매수(레인지 하단·낙폭)'에서 'ret30 상승 + ret5 눌림 + 변동성/거래량 문맥'으로 교체",
                "청산을 120분 만기 단일 규격에서 7개 사양(TP/SL 조합·보유60분 종가)으로 확장해 사양 선택을 가설에 포함",
                "규칙에 운영 의미(하루 20건 FIFO·종목 30분 쿨다운)를 넣어 오프라인 평가와 실시간 Shadow가 같은 자를 쓰게 함",
            ],
            next_experiments=[
                "UP: P91_UP_DIPRESUME_R1 Shadow 200건 성숙 시 CI 하한·PF·상위3 제외로 판정(등록 준비 완료, 실시간 관측 대기)",
                "KR: OOS 순손익이 음수였던 원인을 '비용 0.31% 대비 상승폭 부족'으로 특정 — 청산을 짧게(30분)·목표를 낮게(TP1.5%) 둔 변형을 다음 IS에서 시험",
                "US: 보류 규칙(z_vol 축)은 OOS n=60에서 정밀도 미달 — 유동성 상위 20%·시가 후 30분 제외 필터를 붙인 변형을 3세션 더 확보한 뒤 재시험",
                "공통: 갭 ffill 없는 연속봉 기준과 89차 관례(ffill) 차이(332 vs 1,062건)를 04시 보고에 병기하고, 앞으로 사건 수 인용은 규약을 함께 적는다",
            ],
        ),
        registration=dict(ledger=REG.get("ledger"), hypotheses=REG.get("registered"),
                          skipped=REG.get("skipped"), hypotheses_total=REG.get("hypotheses_total"),
                          dedupe="조건집합 정규화 sha1 + 272 격자 시그니처 대조"),
        shadow=dict(
            up=dict(action_path="scheduled-actions/🔬-p91-up-상승지속-shadow",
                    rule_id="P91_UP_DIPRESUME_R1",
                    registered=False,
                    registration_command="scheduled-action register scheduled-actions/🔬-p91-up-상승지속-shadow",
                    check_test=dict(outcome="quiet", exit_code=1, at="2026-11-27 08:05 KST (scheduled-action check)"),
                    state_file=SHADOW_STATE,
                    ledger_stats=shadow_ledger.get("stats"),
                    verdict_plan=shadow_ledger.get("verify_plan")),
            kr_us=dict(scanned_by="production_connected.shadow_scan (KR·US 순환)",
                       note="이번 3건 중 KR·US 통과 후보가 없어 prod_shadow 등록은 0건(미등록 사유는 후보별 reason에 기록)")),
        distinguish=dict(
            registered_not_equal_improved=("등록 9건(검증 통과 1·보류 1·기각 7)은 '대기열 적재'일 뿐 예측력 개선이 아니다. "
                                           "실제 개선은 UP 후보의 OOS +3% 예측 정밀도 57.8%(OOS 기준율 27.1%)·건당 +0.22% 하나이며, "
                                           "그마저 CI 하한이 0을 밑돌아(일 5블록) 승격 근거가 아직 없다."),
            tests_passed=dict(unit_tests=0, note="코드 단위 테스트 없음 — 재현 검증은 패널 재계산·Shadow 과거 재생 대조로 대체"),
            predictive_gain=dict(up_oos_capture_vs_existing=None, up_oos_net=0.2226)),
        checkpoint=dict(file=os.path.join(OUT, "checkpoint.json"), next=CK.get("next"), stages=CK),
    )
    doc["distinguish"]["predictive_gain"]["up_oos_capture_vs_existing"] = dict(
        candidate=markets["UP"]["candidates"][1]["signal_detail"].get("event_capture_rate_oos") if len(markets["UP"]["candidates"]) > 1 else None,
        existing_gen3_oos=markets["UP"]["capture_oos"]["capture_rate"])
    os.makedirs(os.path.dirname(DST), exist_ok=True)
    json.dump(doc, open(DST, "w"), ensure_ascii=False, indent=1, default=str)
    print("wrote", DST, os.path.getsize(DST), "bytes")
    print(json.dumps({m: v["counts"] for m, v in markets.items()}, ensure_ascii=False))
    print(json.dumps({m: v["capture_oos"] for m, v in markets.items()}, ensure_ascii=False))


if __name__ == "__main__":
    main()
