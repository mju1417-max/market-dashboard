#!/usr/bin/env python3
"""7차 KR 독립연구 — research/v7_kr.json 조립 및 검증."""
import json
from datetime import datetime, timezone, timedelta

OUT = "<WORKSPACE>/research/.v7_kr"
DEST = "<WORKSPACE>/research/v7_kr.json"
KST = timezone(timedelta(hours=9))


def J(name):
    with open(OUT + "/" + name, encoding="utf-8") as f:
        return json.load(f)


def main():
    st = J("stat.json"); en = J("entry.json"); dq = J("dq.json")
    al = J("alpha.json"); dl = J("delay.json"); at = J("atmos.json"); rc = J("records.json")

    acc = st["performance"]["ACCEL"]; s3 = st["performance"]["S3"]; v3 = st["performance"]["VOL3X"]
    eacc = en["entry_metrics"]["ACCEL"]; es3 = en["entry_metrics"]["S3"]; ev3 = en["entry_metrics"]["VOL3X"]

    audit = {
        "source": "research/.bench6_20261118/eval6.py",
        "code_findings": [
            {"line": 29, "finding": "PERMS = 30 → p 해상도 1/30, 5,000회 미달"},
            {"line": 302, "finding": "이동량 = rng.integers(900, 86400*3) 초(15분~3일)로 종목마다 독립 추출. '세션 내' 이동이 아님"},
            {"line": 305, "finding": "spans(수집 구간) 필터를 OR로 넣지만"},
            {"line": 308, "finding": "곧바로 in_days와 다시 AND → spans OR은 완전 무효(no-op). 주석 '세션 조건과 날짜 조건 동시 만족'과 실제 코드 불일치(세션 조건 없음)"},
            {"line": 316, "finding": "초기 p_emp = (null >= 0).mean() → 항상 1.0 (버그, 이후 n_sig>0이면 덮어씀)"},
            {"line": 330, "finding": "p_emp = (null >= tp).mean() → +1 보정 없음((k+1)/(N+1) 아님), p=0 허용, 관측값이 귀무분포에 포함되지 않음"},
        ],
        "preservation_check": {
            "symbol": "보존(같은 종목 내 이동)",
            "session": "미보존(시각 필터 없음 → 03:00 같은 장외 시각으로 이동 가능)",
            "market_common_shock": "미보존(종목별 독립 이동 → 같은 분 다종목 동시 급등 상관 붕괴)",
            "time_clustering": "부분 보존(1회 이동이라 종목 내 간격 유지, 그러나 창 밖 신호 제거로 평균 44.3%만 잔존)",
            "signal_count": "미보존(6차 null은 신호의 55.7%를 버림 → null TP 하향 편향)",
        },
        "quantified_bias": at["eval6_null_count_bias"],
        "corrected_design": "창 내부 거래일 회전(3일 창에서 1~2칸): 종목·세션(시각)·신호수·종목내 군집을 모두 보존, 5,000회, p=(k+1)/(N+1). 시장 공통충격은 전종목 동일 회전으로 별도 검정(대안 2개 → 최소 p=1/3).",
        "sixth_numbers_reproduced": {
            "ACCEL_signals_H1": 381, "ACCEL_signals_H2": 259,
            "S3_signals_H1": 23, "S3_signals_H2": 15,
            "d60_events_H1": 32, "d60_events_H2": 30,
            "check": "7차 재구현이 6차 수치를 그대로 재현(규칙 동일). 차이는 사건 정의·검정 설계에서만 발생",
        },
    }

    conclusions = [
        "6차의 'ACCEL 정밀도 3.5%'는 성능이 아니라 분모 선택의 산물이다. 6차는 60분 연속봉이 정확히 존재하는 사건(d60)만 분모로 썼고, 그 사건은 전체 +5% 사건의 3.3%(62/1,863)뿐이다. 전체 사건 기준 ACCEL 적중률은 21.6%, 진입가 대비 +5% 도달률은 11.3%(66/586), 3분 수신지연 반영 시 10.0%다.",
        "사건 완성 기준 21.6%도 부풀 수 있다. 60분 측정창이 신호 시각을 걸치므로, TP 쌍 148개의 신호 전 상승분 중앙값이 3.07%(신호 후 2.82%)이고 16.2%는 신호 시점에 이미 +5%가 완성돼 있었다. 신호 전 <3%·신호 후 >=2%인 clean lead는 68쌍·신호 65건=11.1%로, 진입기준 11.3%(3분 지연 10.0%, 종가기준 9.7%)와 수렴한다.",
        "그래도 ACCEL은 통계적으로 진짜 신호다. 창 내부 거래일 회전 5,000회 순열검정에서 적중 66 vs 귀무 30.9(평균), p=1/5001(최소 해상도), BH-FDR 0.00024·Bonferroni 0.0012. 진입기준 +5% 도달도 p=0.0002(lift 2.13). 전종목 동일 회전(시장 공통충격 보존)에서도 관측 66이 대안(H1 25·37, H2 9·20)을 모두 초과.",
        "낮은 정밀도(진입기준 하루 86.7건, 사건기준 78.7건 오경보)의 원인은 '개장 갭'이 아니다. ACCEL은 60분 연속봉을 요구해 09:00~10:00에 신호를 낼 수 없고, 개장 갭 사건 487건(전체 +5% 사건의 20.7%, 하루 81건·485건은 09:00~09:05 첫봉)은 구조적으로 사정권 밖이다. 오경보는 장중 반등/고점 대비 눌림 60.2%, 상승 추세 가속 30.4%, 횡보 9.4%로 갈린다(3.5%·83건이 나온 H2만 보면 반등 71.2%, 가속 20.0%). 다만 구간별 적중률은 전체 11.8/10.2/10.9%, H2 15.0/8.5/13.6%로 일관된 우열이 없다. 즉 문맥이 아니라 '5분 +2% 추진력이 1시간 안에 +5%로 연장될 확률' 자체가 11%다.",
        "유일하게 유효한 개선 축은 추진력 크기다. 5분 급등 +2~3%는 9.2%, +3~5%는 15.1%, +5% 이상은 34.6%(26건, CI 17~56%, LODO 27~47%)로 단조 증가하고 BH-FDR 0.012로 살아남은 유일한 변수다. 반면 외국인·기관 수급, 공시, 시장 상태, 장중 시장폭은 어떤 조합도 적중률을 올리지 못했다(15개 특성 전부 BH-FDR 후 유의하지 않음, 로지스틱 LODO AUC 0.57).",
        "KR_S3의 실패는 데이터 결측이 지배적이다. 가격조건 성립 지점 7,202개 중 60분 연속·거래량 조건을 통과한 것은 44개(99.4% 손실)다. 즉 규칙이 나쁘기 전에 1분봉이 끊겨 있어 패턴을 관측할 수 없다. 전진 3건은 모두 같은 종목(900100.KQ)에서 났고, 신호봉 확정→수신 132~371초 지연, 진입까지 180~420초 지연으로 신호가 대부분 소진됐다(1건은 신호가 대비 +5.17%까지 갔지만 진입이 +1.47% 늦어 손절).",
        "데이터 품질: 종목·일 표본의 16.8%만 분봉 350개 이상, 중앙값 175/390분. 60분 연속봉이 있는 종목은 하루 726~941개(23~30%)뿐이다. 87.6%의 종목·일이 15:00 이전에 봉이 끊기고 98.5%가 15:30 전에 끝나 종가 동시호가 구간은 전부 미관측. 11-10은 356종목만 수집된 부분일이라 6차 H1(4일)의 일평균 수치를 왜곡했다.",
        "오경보 예산 비교(하루 5/10/20건, 미적합 점수·라벨 기준 컷): 5건에서 ACCEL 2.5적중/일, ACCEL+수급5일 2.0, ACCEL+추세 1.33, KR_S3 0.33, VOL3X 0.17. 20건에서 ACCEL 4.33, ACCEL+추세+수급 2.67, S3 0.5. 필터를 붙여도 같은 예산에서 ACCEL 원형을 넘지 못한다.",
        "분할: H1·H2 모두 6차에서 이미 사용됐고 7차의 사건정의·필터도 같은 6일에 맞춰 골랐다. 미사용 홀드아웃은 0이며, 모든 수치는 replay/in-sample이다. 깨끗한 검증은 2026-11-19 이후 전진기록뿐이다.",
    ]

    schema = {
        "proposal": "research/kr_knowledge.db (SQLite, append-only + PIT 컬럼). 기존 kr_1m.db/kr_alpha.db/history_data.db는 복제하지 않고 (symbol, ts|date)로 참조.",
        "ddl": [
            "CREATE TABLE sym_master(symbol TEXT PRIMARY KEY, name TEXT, market TEXT, listed_at TEXT, delisted_at TEXT, is_preferred INTEGER, is_managed INTEGER, price_tick REAL, updated_at TEXT);",
            "CREATE TABLE day_px(symbol TEXT, date TEXT, open REAL, high REAL, low REAL, close REAL, volume REAL, trade_value REAL, adj_factor REAL DEFAULT 1.0, src TEXT, asof TEXT, PRIMARY KEY(symbol,date)) WITHOUT ROWID;",
            "CREATE TABLE day_flow(symbol TEXT, date TEXT, foreign_net REAL, organ_net REAL, indiv_net REAL, foreign_hold_ratio REAL, prog_net REAL, published_at TEXT, PRIMARY KEY(symbol,date)) WITHOUT ROWID;",
            "CREATE TABLE disc(symbol TEXT, published_at TEXT, title TEXT, kind TEXT, url TEXT, raw_hash TEXT, PRIMARY KEY(symbol,published_at,title)) WITHOUT ROWID;",
            "CREATE TABLE minute_bar(symbol TEXT, ts INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL, trade_value REAL, recv_ts INTEGER, is_final INTEGER DEFAULT 1, PRIMARY KEY(symbol,ts)) WITHOUT ROWID;",
            "CREATE TABLE minute_quality(symbol TEXT, date TEXT, bars_present INTEGER, bars_expected INTEGER, first_ts INTEGER, last_ts INTEGER, gap_minutes INTEGER, recv_lag_p50 INTEGER, recv_lag_p95 INTEGER, PRIMARY KEY(symbol,date)) WITHOUT ROWID;",
            "CREATE TABLE surge_event(event_id INTEGER PRIMARY KEY, symbol TEXT, ts INTEGER, kind TEXT, ref_ts INTEGER, move_pct REAL, dense60 INTEGER, cluster_id TEXT, UNIQUE(symbol,ts));",
            "CREATE TABLE signal(signal_id INTEGER PRIMARY KEY, strategy TEXT, version TEXT, symbol TEXT, bar_ts INTEGER, recv_ts INTEGER, entry_ref_px REAL, features TEXT, asof TEXT, UNIQUE(strategy,version,symbol,bar_ts));",
            "CREATE TABLE outcome(signal_id INTEGER, horizon TEXT, max_high_pct REAL, max_close_pct REAL, max_dd_pct REAL, t_to_5 REAL, hit5 INTEGER, evaluated_at TEXT, PRIMARY KEY(signal_id,horizon));",
            "CREATE TABLE knowledge(symbol TEXT, asof TEXT, topic TEXT, note TEXT, evidence TEXT, confidence REAL, updated_at TEXT, PRIMARY KEY(symbol,asof,topic));",
            "CREATE TABLE strategy_registry(strategy TEXT, version TEXT, rule_json TEXT, created_at TEXT, frozen_at TEXT, sample_n INTEGER, notes TEXT, PRIMARY KEY(strategy,version));",
        ],
        "pit_rules": [
            "모든 행은 available_at/asof를 갖는다. 수급은 published_at(장 마감 후 공표) 이후에만, 공시는 접수시각(장후 18:30 다수) 이후에만 특징으로 사용.",
            "signal.recv_ts를 반드시 저장(현 kr_1m.db는 봉 시각만 있어 'first_received_at' 검증 불가 → unverified).",
            "surge_event는 (symbol,ts) UNIQUE + 30분 쿨다운으로 멱등 적재, cluster_id로 시장 공통 충격 묶음.",
            "signal은 (strategy,version,symbol,bar_ts) UNIQUE. 같은 봉에 중복 신호 금지.",
            "outcome은 신호 이후 데이터만 사용해 채점하고 evaluated_at을 남긴다(사후 갱신 금지).",
            "knowledge는 append-only(asof). 최신 뷰 = 종목·topic별 max(asof). 정정은 새 행으로.",
            "minute_bar 24개월·day_* 영구·raw 원본 7일 보관. 연구는 mode=ro 복제본에서.",
            "strategy_registry에 규칙 JSON을 동결 저장 → 사후 임계값 변경을 드러낸다(7차의 낙관편향 방지).",
        ],
        "example_record": {
            "symbol": "900100.KQ", "date": "2026-11-18",
            "day_px": {"close": 1335, "volume": 87432, "trade_value": 116397820},
            "minute_quality": {"bars_present": 187, "bars_expected": 390, "last_ts": "2026-11-18T14:59:00", "recv_lag_p95": 371},
            "surge_event": {"ts": "2026-11-18T11:18:00", "kind": "intraday", "ref_ts": "2026-11-18T10:18:00", "move_pct": 7.45, "dense60": 1},
            "signal": {"strategy": "S3", "version": "v1", "bar_ts": "2026-11-18T11:18:00", "recv_ts": "2026-11-18T11:24:11", "entry_ref_px": 1226},
            "outcome": {"horizon": "15-60m", "max_high_pct": 5.17, "hit5": 1},
            "knowledge": {"asof": "2026-11-18", "topic": "behavior", "note": "동일 종목 3회 연속 S3 신호, 수신지연 132~371초, 1,300원대 저유동성 — 중복 신호 억제 대상"},
        },
    }

    doc = {
        "headline": {
            "accel_precision_entry_6d_pct": 11.26, "accel_precision_entry_3m_delay_pct": 10.0,
            "accel_precision_clean_lead_pct": 11.1, "accel_precision_event_completion_pct": 21.59,
            "sixth_round_precision_pct": 3.47, "accel_signals_per_day": 100.3, "accel_fp_per_day_entry": 86.7,
            "accel_permutation_p": 0.0002, "accel_bh_fdr": 0.00024, "accel_permutation_lift_H2": 3.24, "accel_permutation_lift_ALL": 2.13,
            "s3_signals_per_day": 6.0, "s3_data_loss_pct": 99.39, "s3_entry_precision_pct": 8.57,
            "events_per_day": 310.5, "open_gap_events_per_day": 81.2, "dense60_symbols_share": "23~30% (일별 726~941종목)",
        },
        "meta": {
            "title": "7차 통합 교차검증 — 한국 주식 독립 연구",
            "generated_at": datetime.now(KST).isoformat(),
            "scope": "KR(KOSPI+KOSDAQ) 1분봉 3,599,090개 / 3,150종목 / 2026-11-10~11-18 (완전일 패널 11-11~11-18, 6거래일)",
            "read_only": True,
            "sources": {
                "kr_1m": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db (candles_1m 3,599,090 · fetch_log 3,200)",
                "kr_alpha": "research/kr_alpha.db (daily 1,317,635 · supply 420,275 · disc 98,433 · universe 2,590)",
                "forward": "state/forward_trades.json (KR_S3 전진 3건, api_recv_ts 실측)",
                "reference_code": "research/.bench6_20261118/eval6.py",
            },
            "labels": {"verified_live": "전진 트랙 실측 기록·DB 커버리지 직접 집계",
                        "replay": "과거 1분봉 재생 결과",
                        "estimate": "표본 6일·적중 66건 기반 추정(CI 넓음)",
                        "unverified": "수신 시각 등 DB에 없는 값"},
            "panel": {"DAYS": ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"],
                      "excluded": "2026-11-10 (356종목만 수집된 부분일 → 6차 H1 일평균 왜곡 원인)",
                      "split": "H1 = 11-11~13, H2 = 11-16~18 (각 3일)"},
        },
        "definitions": {
            "events_primary": "장중 종가가 60~65분 전 마지막 봉 종가 대비 +5% 이상(가격 1,000원 이상), 종목당 30분 쿨다운, 장중 데이터 공백 재개봉 제외",
            "events_open_gap": "당일 첫 봉이 전일 종가 대비 +5% 이상(선행 신호 불가능한 사건으로 별도 집계)",
            "events_eval6": "6차 정의: -240/-300/-360분 봉이 정확히 존재해야 사건 인정(데이터 밀집 종목만 남음), 갭 사건 제외",
            "signal": "규칙 성립 봉 종가. 30분 쿨다운(종목별), 09:00~15:30, 60분 거래대금 5,000만원 이상",
            "tp_event_based": "신호봉 이후 15~60분 사이에 위 사건이 완성되면 적중(신호가 급등을 앞섰는가)",
            "tp_entry_based": "신호봉 종가 대비 이후 15~60분 내 고가가 +5% 이상(진입 후 실제 +5% 도달 가능성)",
            "fp": "신호 중 위 조건을 만족하지 못한 것. fp_per_day = fp / 거래일수",
        },
        "data_quality": dq["data_quality"],
        "event_universe": at["event_universe"],
        "clustering": at["clustering"],
        "capture": {
            "signal_count_note": "event_based의 602는 6일 전체 신호. 그중 16건은 15:15 이후 발생해 15~60분 전방창이 없어 entry_based(586)에서 제외됐다.",
            "event_based": {"ACCEL": acc, "KR_S3": s3, "VOL3X": v3},
            "entry_based": {"ACCEL": eacc, "KR_S3": es3, "VOL3X": ev3},
            "execution_delay": {"note": "전진 KR_S3 실측 수신지연 132~371초를 반영한 진입가 기준", "results": dl},
            "reconciliation": dl["reconciliation"],
            "tp_quality": {k: rc["summary"][k] for k in ("pre_signal_gain_pct_median", "post_signal_gain_pct_median", "share_pre_gain_ge5_pct", "share_post_gain_lt1_pct", "clean_lead_pairs", "clean_lead_signals", "clean_lead_note")},
            "strict_estimates_converge": "진입 +5% 도달 11.3%(3분 지연 10.0%, 종가기준 9.7%) · clean lead 11.1% — 독립적인 업격 정의가 모두 10~11%로 수렴",
            "structural_ceiling": at["recall_vs_attainable"],
        },
        "tp_records": {"summary": rc["summary"], "records": rc["records"]},
        "statistical_tests": {
            "method": "창 내부 거래일 회전 순열검정 5,000회, p=(k+1)/(N+1); 시장 공통충격 보존은 전종목 동일 회전 별도",
            "event_based": st["permutation"],
            "entry_based": al["permutation_entry"],
            "multiple_testing": st["multiple_testing"],
            "sixth_round_audit": audit,
        },
        "precision_decomposition": {
            "accel_by_context": en["decomposition"]["accel_by_context"],
            "accel_by_context_H2": J("dec_h2.json"),
            "accel_fp_types": en["decomposition"]["accel_fp_types"],
            "facets": en["facets"],
            "filters": en["filters"],
            "key_point": "개장 30분 신호 0건(구조상 60분 연속봉 필요). 개장 갭 사건 487건은 별도 모집단이며 ACCEL이 앞설 수 없음. 장중 반등/추세가속/횡보의 적중률 차이 없음(11~12%).",
        },
        "alpha_features": {
            "availability": al["alpha_features"],
            "univariate": al["univariate"],
            "logit": al["logit"],
            "verdict": "수급·공시·시장상태·장중 시장폭은 ACCEL 정밀도에 유의한 추가 설명력을 주지 못했다(15개 특성 BH-FDR 후 전부 비유의). 유일한 유효 변수는 5분 급등폭(ret5).",
            "caveat": "사건 66건·6일 표본. '효과 없음'이 아니라 '이 표본으로는 검출 불가'가 정확한 표현(검정력 부족).",
        },
        "kr_s3_diagnosis": {
            **dq["kr_s3"],
            "stage_decomposition": dq["signal_stages"],
            "verdict": "신호 희소성의 99.4%는 데이터 연속성 결여(분봉 결측)에서 발생. 전진 손실 3건은 수신·진입 지연과 동일 종목 반복이 직접 원인이며, 규칙 자체(가격 패턴)는 43.6%의 사건에 형태가 존재하나 관측 불가.",
            "rule_side": "관측된 36신호로 보면 S3의 적중률은 사건기준 19.4%(7/36)·진입기준 8.6%(3/35)로 ACCEL(21.6%/11.3%)과 크게 다르지 않다. S3의 문제는 정밀도가 아니라 생산량이다: 신호 6.0건/일 vs ACCEL 100.3건/일. 즉 '데이터 때문에 구조적 기회의 99.4%를 놓치고, 관측되는 6건마저 2~6분 지연으로 진입가가 신호가를 추월한다'가 진단.",
        },
        "budget_comparison": {
            "method": al["budget_note"],
            "results": al["budget"],
        },
        "split_and_optimism": {**al["split"], "boundary": "6차 분할(11-10~13 / 16~18)은 날짜 겹침 0건이나 11-10(356종목 부분일)을 H1에 넣어 일평균을 왜곡. 7차는 11-10을 제외한 3/3 분할. 신호·사건·성과 모두 당일 15:30 안에서 끝나 H1/H2 경계 누출 없음. 다만 분할 자체를 두 번 골랐다는 연구자 자유도가 남는다."},
        "knowledge_schema": schema,
        "conclusions": conclusions,
        "limits_and_next": [
            "미사용 홀드아웃 없음 → 2026-11-19부터 ACCEL 신호를 (recv_ts 포함) 전진 기록해 3~4주 뒤 재평가해야 한다. 필요한 최소 표본: 적중 30건(신호 약 300건, 하루 98건이면 3거래일).",
            "kr_1m.db는 봉 수신시각(recv_ts)을 저장하지 않는다 → first_received_at은 unverified. 수집기 수정은 운영 영역이므로 이 연구에서는 제안만 남긴다(운영 코드·DB 미수정 원칙).",
            "15:00~15:30 구간이 전 종목 미수집 → 종가 동시호가 사건·신호가 통째로 빠져 있다. 포착률은 '14:59까지' 기준이다.",
            "1분봉 커버리지가 23~30%에 그쳐 ACCEL의 모집단은 전체 사건의 63.2%다. 나머지 36.8%는 규칙 개선이 아니라 수집 개선 없이는 잡을 수 없다.",
            "ret5≥5% 필터(적중률 34.6%)는 표본 26건의 사후 발견 → 전진검증 전에는 estimate로만 취급.",
        ],
    }
    s = json.dumps(doc, ensure_ascii=False, indent=1)
    open(DEST, "w", encoding="utf-8").write(s)
    json.loads(s)  # 유효성
    print("OK", DEST, len(s.encode("utf-8")), "bytes", "records", len(rc["records"]))


if __name__ == "__main__":
    main()
