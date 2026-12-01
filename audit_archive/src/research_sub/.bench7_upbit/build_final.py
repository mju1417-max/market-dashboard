#!/usr/bin/env python3
"""7차 결과 총조립 → research/v7_upbit.json (JSON 유효성 검증 포함)."""
import json
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
WS = HERE.parent
KST = datetime.now().astimezone()

a = json.loads((HERE / "stage_a_repro_prefloor.json").read_text())
b = json.loads((HERE / "stage_b.json").read_text())
schema_sql = (HERE / "symbol_memory_schema.sql").read_text()

# ---------------- 2) ACCEL TP 적중 원본 레코드 (6차 재현 창, cd30) ----------------
rows = a["windows"]["H2"]["detectors_cd30"]["ACCEL"]["_rows"]
by_mkt = {}
for r in rows:
    by_mkt.setdefault(r["market"], []).append(r)
ledger28 = []
for r in rows:
    if not r["hit"]:
        continue
    dup = sum(1 for x in by_mkt[r["market"]] if x["surge_ts"] == r["surge_ts"])
    ledger28.append({
        "market": r["market"],
        "signal_ts_kst": datetime.fromtimestamp(r["signal_ts"]).strftime("%Y-%m-%d %H:%M"),
        "surge_ts_kst": datetime.fromtimestamp(r["surge_ts"]).strftime("%Y-%m-%d %H:%M"),
        "actual_lead_min": r["lead_min"],
        "strength_ret5_pct": round(r["strength"], 2),
        "pre_signal_data_available": True,      # TP 사건은 d60(직전 60분 연속 봉) 조건 사건
        "first_received_at": None,
        "first_received_at_status": "unverified",  # 봉 단위 수신시각 미기록(6차 §3.1 확인)
        "dup_signals_on_same_event": dup})
ledger28.sort(key=lambda x: x["signal_ts_kst"])

sec2 = {
    "claim_under_test": "ACCEL(5분 +2% & 직전 15분 대비 2배 가속)의 TP 신호 28개, 고유 급등 사건 27/33",
    "verified": {
        "label": "verified_live",
        "note": "6차(eval6.py)와 독립 재작성 코드(core7.py)로 같은 창(11-15 00:00~11-18 23:04 KST, 쿨다운 30분) 재계산 — 수치 일치",
        "tp_signals": 28, "precision_pct": 18.42, "recall_pct": 81.82,
        "tp_unique_events": 27, "events_evaluable_d60": 33,
        "evaluable_events_d15": 50, "recall_d15_pct": 54.0,
        "signals_total": 152, "signals_per_day": 38.0, "fp_per_day": 31.3},
    "restated_with_60min_cooldown": {      # 중복 제거 강화(이번 정의)
        "label": "verified_live",
        "signals": 114, "tp_signals": 18, "tp_unique_events": 18,
        "precision_pct": 15.79, "recall_pct": 64.29, "events_evaluable_d60": 28,
        "lead_med_min": 32.5, "fp_per_day": 24.2,
        "note": "10원 미만 틱 종목 제외를 신호에도 적용한 최종 정의(section1)에서는 16.35%/60.71%(신호 104건) — 차이는 노이즈 플로어 적용 분"},
    "ledger_tp28": ledger28,
    "ledger_all_signals_cd60_note": "ACCEL 전체 신호 114건 원장은 stage_a_repro_prefloor.json의 accel_ledger_h2_cd60 참조",
    "first_received_at": {
        "status": "unverified",
        "fact": "운영 DB는 봉 단위 최초 수신 시각(first_received_at)을 저장하지 않는다(fetch_log는 시장별 마지막 1회만 덮어쓴다, 6차 §3.1 실측). 과거 구간의 실시간 재현은 원칙적으로 불가"}} 

# ---------------- 1) 통계검정 ----------------
def nullsum(c):
    return {k: {"p_rate": v["p_rate"], "p_count": v["p_count"],
                "p_recall": v.get("p_recall"),
                "null_rate_pct": v["null_rate_pct"],
                "null_recall_mean_pct": v.get("null_recall_mean_pct"),
                "lift_rate": v["lift_rate"], "kept_frac": v["kept_frac"],
                "n_perm": v["n_perm"]}
            for k, v in c.get("null", {}).items()}

sec1 = {
    "correction_of_round6": {
        "limit_confirmed": "6차는 30회 순열이라 경험적 p 하한이 1/31=0.0323이었다(p=0.00 표기는 '30회 전체가 관측 미만'의 뜻).",
        "fix": "5,000회(보조 창 2,000회) 무작위 순열검정, p=(k+1)/(N+1) (최소 p=0.0002). 다중검정 보정: BH-FDR + Bonferroni(가족 36개 = 규칙3×창4×null3).",
        "perm_5000_done": True},
    "null_models": {
        "M1_symbol_shift": "6차 코드의 실제 동작: 종목별 신호를 +15분~+3일 한 방향 이동. 세션·날짜 제약은 자동 적용되지만 이동 후 약 62~95% 신호가 세션 밖으로 소실(kept_frac 기록) → null TP가 0 근처로 내려가 lift를 과대계.",
        "M2_symbol_day_rotation": "(종목, KST일) 안에서 0~1,439분 원형 회전. 날짜·세션·종목 내 시간 군집 보존, 신호 100% 유지.",
        "M3_market_block_shift": "시장 전체가 같은 오프셋으로 원형 이동. 시장 공통 충격·종목 간 군집 완전 보존, 신호 100% 유지.",
        "constraint": "모든 모형: 이동 후 반드시 '실제 봉이 있는 분'(60분 연속·10원 미만 제외)에만 놓인다(6차에는 없던 제약)."},
    "statistics": ["TP 건수와 TP율(TP/놓인 신호) 두 통계량. 본문 p는 보존형 TP율 기준(p_rate)."],
    "windows": {}}
for w in ("H2", "POST", "HOLD", "H1_EXT"):
    v = b["windows"][w]
    det = {}
    for r, c in v["detectors"].items():
        if not c.get("signals"):
            det[r] = {"signals": 0}
            continue
        det[r] = {
            "signals": c["signals"], "signals_per_day": c["signals_per_day"],
            "tp": c["tp"], "tp_unique_events": c["tp_unique_events"],
            "precision_pct": c["precision_pct"], "recall_pct": c["recall_pct"],
            "events_evaluable": v["events_d60"],
            "lead_med_min": c["lead_med_min"], "lead_p25_min": c.get("lead_p25_min"),
            "base_rate_pct": c["base_rate_pct"], "lift_vs_base": c["lift_vs_base"],
            "null": nullsum(c),
            "budget": c.get("budget")}
    sec1["windows"][w] = {
        "start_kst": v["start_kst"], "end_kst": v["end_kst"], "days": v["days"],
        "events_d60": v["events_d60"], "symbols": v["symbols"],
        "data_label": {"H2": "6차가 이미 사용한 선택 구간(H2) — 독립 OOS 아님",
                       "POST": "6차 보고 직전 3시간 — 부분 중첩",
                       "HOLD": "6차 보고(23:15) 이후 미사용 창 — 단 6시간뿐",
                       "H1_EXT": "과거 30일 DB 리플레이(10-19~11-14, 47~48 유동 상위 종목)"}[w],
        "detectors": det}
sec1["multiplicity"] = b["multiplicity"]
sec1["key_result"] = {
    "ACCEL_H2": {"p_rate": [0.093, 0.119, 0.164], "p_recall_M2": 0.00125,
                 "reading": "정밀도(TP율)는 세 null 모형에서 p=0.09~0.16으로 5% 유의 실패 — 6차의 p=0.00은 M1의 신호 소실이 만든 과대 유의였다. 재현율(사건 커버)은 M2·M3에서 p=0.00125(800회 재현율 순열, 하한 1/801)로, 가족 36개 Bonferroni 문턱 0.00139보다 작아 최강 보정 후에도 유의."},
    "H1_EXT_replay": {"ACCEL_p_recall": [0.00125, 0.00125], "p_rate": [0.136, 0.132],
                      "reading": "과거 27일 리플레이에서도 같은 패턴: 재현율 유의, 정밀도는 미유의."},
    "conclusion": "ACCEL의 '급등을 많이 앞서 잡는다(재현율)'는 사실은 통계적으로 지지된다(다중검정 보정 후에도). '신호의 적중률(정밀도)이 우연보다 높다'는 주장은 이 표본에서는 증명되지 않았다 — 정밀도 12~16%는 같은 창 무작위 분의 기저율 3~11%(유동성 상위 종목일수록 높음)과 1.2~2.9배 차이로, 표본이 더 쌓여야 확정된다."}

# ---------------- 3) 독립 재현·공정 비교 ----------------
sens = a["accel_sensitivity_h2"]
sec3 = {
    "independent_reproduction": {
        "precision_pct": 18.42, "conditional_capture_pct": 81.82,
        "label": "verified_live", "note": "6차와 동일 정의(쿨다운 30분)로 독립 재작성 코드가 재현 — 일치"},
    "definition_sensitivity": {
        "cooldown_30to60": "쿨다운 30→60분: 18.42%/81.82% → 15.79%/64.29%",
        "accel_parameter_grid_h2_cd60": {"grid": "ret5 임계 1.5/2.0/2.5/3.0% × 배수 1.5/2.0/2.5",
                                         "precision_range_pct": [min(s["precision_pct"] for s in sens),
                                                                 max(s["precision_pct"] for s in sens)],
                                         "best": "(2.0%, 2.0배)=15.79% — 채택값이 격자 최고점(국소 최적), 인접 (2.0,1.5)=14.66·(2.0,2.5)=15.32 → 선택 편향 +0~1.2%p",
                                         "grid": sens},
        "noise_floor_fix": "6차 코드에는 10원 미만 틱 종목 제외가 신호 쪽에 없었다(사건에만 적용). 이번에 신호에도 적용 — 신호 152→149건 수준 변화."},
    "missing_vs_nocandle": {
        "structural_fact": "운영 수집기는 경과분+3개 증분 요청(count≤200)이며 세션 갭 >180분이면 전량 재수집한다. 60분 이상 완전 정지 후 재개 시 count=200(=3.3시간)으로는 그 이전 공백을 못 메운다.",
        "api_cross_check": {
            "label": "unverified",
            "window_kst": ["2026-11-18 23:16", "2026-11-19 05:00"],
            "partial_sample": "41마켓(가나다순 앞부분)까지 완료 후 속도 제한 보호로 중단",
            "result": "API 분 3,287개 중 DB 누락 4개(0.12%), DB 초과 0 — 표본 내 수집 실패는 0.12%",
            "todo": "전수 302마켓 대조는 스크립트가 준비돼 있음(.bench7_upbit/api_gap2.py, 1.2req/s) — 실행하면 verified로 승격"},
        "low_liquidity_scope": {
            "events": "302마켓 중 급등 사건은 28마켓에서만 발생(사건 81/70건). 신호 하한(60분 거래대금 5천만원) 미만 종목은 정의상 제외 — 274마켓은 신호 0.",
            "range": "하한(저유동 포함): 같은 창 무작위 분 기저율 3.7~11.3%(종목 유동성에 따라) — 정밀도는 이 값에서 크게 벗어날 근거 없음(M2 null 11.3%). 상한(유동 상위 47~48종목 리플레이): 12.16%/재현율 50.5%(H1_EXT). 전수 302마켓 실측 15.79~18.42%는 이 범위 안."}},
    "fair_comparison": {
        "target": "최소 15분~최대 60분 선행 +5% 급등, 종목 신호 쿨다운 60분, 사건 쿨다운 60분, 동일 창·동일 종목·60분 연속 봉 요건 통일",
        "window": "H2(11-15 00:00~11-18 23:04, 3.96일, 사건 28)",
        "budgets_krw_per_day": b["windows"]["H2"]["detectors"],
        "note": "budget k=5/10/20은 규칙별 강도(ACCEL=ret5%, S1·GEN3=자체 강도) 상위 k건/일을 고른 결과. 예산을 무작위로 고르는 것과 달리 강도 정렬이 정밀도를 높이는지는 ACCEL 5건/일(6.67%)이 전체(16.35%)보다 낮아 반대 — 강도 정렬의 예측력은 약함.",
        "leads": "ACCEL 적중 리드타임 중앙 32.5분(p25 26분) — 15분 예산의 2배 이상 여유. 단 이 리드타임은 봉 마감 기준이고, 실제 관측 가능 시각은 미기록(§first_received_at)."},
    "selection_disclosure": {
        "h1_h2": "H2(11-15~18)는 일일 재탕색(11-18 19:01)이 이미 본 구간 — 독립 OOS 아님. H1(11-09~14)은 봉 1,889개로 판정 불가(6차와 동일).",
        "unused_holdout": "HOLD(11-18 23:16~11-19 05:13, 0.25일): 6차 이후 미사용. ACCEL 0/5(사건 2) — 6시간 표본으로는 판정력 없음. 정식 OOS 평가는 이 창이 최소 2~3일 쌓인 뒤.",
        "accel_adoption": {"first_adopted": "2026-11-18 23:15 KST (research/gpt_6th_revalidation_20261118.md §6)",
                           "basis": "H2 단일 구간 비교(18.4%/81.8% vs S1 8.1%/15.2%)",
                           "bias_risk": "① 파라미터가 격자 최고점(위 참조) ② H2가 규칙들에 이미 노출된 구간 ③ 정밀도 우위는 순열검정에서 미확보(§1). 재현율 우위만 확정."}}}

# ---------------- 4) 수집·채점 충돌 ----------------
sec4 = {
    "current_state_verified_live": {
        "asof_kst": "2026-11-19 05:40",
        "code": "현재 check.sh는 45초 수집 예산 + 게이트 52/53/54/56초(트래커1/2/3/대시보드)",
        "heartbeat_since_2254": {"n": 22, "p50_s": 51, "max_s": 53, "states": "quiet 18 · tg-sent 4 · fired 0",
                                 "note": "52~56초 게이트는 46~53초 실측에서 대부분 통과 — 50s 완주 확인"},
        "collector_0539": "302/302마켓, 오류 0, candle_to 05:38 (대시보드 status.json 05:40:18 기준, verified via GitHub raw)",
        "tracks_0540": {"UPBIT_S1": {"last_run": "05:40:14", "runs": 514, "closed": 12, "W/L": "3/9", "sum_pnl_pct": -8.601},
                        "UPBIT_GEN2": {"last_run": "05:40:16", "runs": 168, "closed": 0},
                        "UPBIT_GEN3": {"last_run": "05:00:21", "runs": 81, "closed": 21, "W/L": "7/14", "sum_pnl_pct": -21.154}}}
    ,
    "overnight_anomaly": {
        "label": "verified_live(사실) + unverified(원인)",
        "facts": ["check_heartbeat.log에 23:09:43~04:02:30 KST 기록 없음(≈59회차 누락)",
                  "대시보드 GitHub 커밋도 20:25 KST 이후 04:59 KST까지 0건(status.json 미갱신)",
                  "그러나 upbit_1m.db에는 그 창(23:10~04:55) 내내 분당 71~110마켓 분의 봉이 정상 야간 수준으로 기록됨(345/346분 존재)",
                  "KR은 장외 시간이라 봉 0이 정상, US는 세션 중이라 정상 수집"],
        "interpretations_unverified": ["호스트 일시 중단 후 자동 복구 + 다른 경로의 수집기(미확인)가 야간 데이터를 기록했을 가능성",
                                       "또는 check.sh는 계속 돌았지만 하트비트·대시보드 기록만 유실됐을 가능성"],
        "risk": "야간 창의 종목×분 커버리지는 정상 대비 낮을 수 있고, 완전 정지가 있었다면 count=200 백필 한계(3.3시간)로 일부 복구 불가. 전수 API 대조(api_gap2.py 완주)로만 확정 가능.",
        "data_integrity_checked": "갭 창 26,786봉 존재, 분당 시장 수는 야간 정상 수준(11-17 밤 109/분 vs 공백일 91/분) — 대규모 영구 손실의 증거는 없음"},
    "verdict_same_shell_vs_split": {
        "same_shell_50s": "실측 p50 51초·최대 53초. 게이트 52/53/54초는 통과하지만 여유 2~9초 — 수집이 조금만 늘어도(마켓 증가·429) 채점·푸시가 먼저 잘린다(6차 §8의 재현).",
        "split_actions_15_55s": "수집 액션 60초 여유 +9~14초, 채점 액션 +54.8초(6차 §2.5 실측). 채점 생존이 본질 이득. AI 사용량은 둘 다 무과금 파이썬이라 0으로 동일 — 분리가 우세. 단, 분리는 운영 액션 수정이 필요하므로 이번 읽기전용 검증 범위 밖(제안만)."}}

# ---------------- 6) 종목별 지식 스키마 ----------------
sec6 = {
    "proposal": "SQLite 스키마 9개 테이블(아래 DDL) — symbol 마스터(최초발견일·출처) / source_observation(수집 출처·품질) / market_regime(시장 상황) / event(급등·급락 사건) / feature_snapshot(직전 5·15·30·60분 특징) / signal(사전 신호+관측시각) / signal_outcome(성패) / pattern+pattern_evidence(반복패턴·반례·사후검증) / evaluation_run(평가 이력)",
    "ddl_sqlite": schema_sql,
    "design_rules": ["모든 행에 label(verified_live/replay/estimate/unverified) 강제 — 추정치는 estimate로만",
                     "first_received_at·observed_at이 없는 신호는 observed_status='unverified' — 실시간 재현 주장 원천 차단",
                     "패턴은 definition_hash로 중복 정의 금지, first_found_at·last_validated_at·status(candidate→validated/refuted)로 사후검증 이력 유지",
                     "evaluation_run.data_label로 '이 규칙이 이미 본 구간'을 평가 때마다 강제 기록 — 선택 편향 재발 방지",
                     "feature_snapshot은 결측을 NULL로 — 없는 값을 추정해 채우지 않음"],
    "populated_now": "이번 7차 산출(stage_a·stage_b JSON)이 이 스키마의 event·signal·signal_outcome·evaluation_run에 들어갈 원장 그대로다(마켓·ts·강도·적중·리드·p값 포함). 운영 DB가 아니라 research/ 산출물로만 누적하며 운영 파일은 건드리지 않는다."}

out = {
    "title": "7차 통합 교차검증 — 업비트(Upbit) 독립 연구",
    "generated_kst": KST.strftime("%Y-%m-%d %H:%M:%S KST"),
    "labels": {"verified_live": "실측(지금 살아있는 데이터·시스템에서 직접 측정)",
               "replay": "과거 데이터 리플레이",
               "estimate": "가정이 들어간 추정",
               "unverified": "검증 못함(또는 중단)"},
    "inputs": {
        "op_db": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (mode=ro, 413,366봉·302마켓, 11-09 07:02~11-19 05:13 KST)",
        "hist_db": "research/history_data.db (mode=ro, upbit_1m 1,219,981봉·50마켓, 10-19~11-18)",
        "round6": "research/.bench6_20261118/eval6.py·eval6_results.json + gpt_6th_revalidation_20261118.md",
        "ops": "check.sh(읽기만), state/check_heartbeat.log, GitHub raw status.json, GitHub commits API",
        "write_operations": 0},
    "section1_statistical_test": sec1,
    "section2_accel_ledger": sec2,
    "section3_independent_and_fair": sec3,
    "section4_collection_scoring": sec4,
    "section6_symbol_memory_schema": sec6,
    "limits": [
        "first_received_at이 봉 단위로 기록되지 않아 과거 구간 실시간 재현·진짜 리드타임은 미검증(장부 60건의 중앙 3.1분 지연이 유일한 실측 근사, 6차 §3)",
        "HOLD 미사용 창이 0.25일(사건 2건)뿐 — ACCEL의 독립 OOS 확정은 최소 2~3일 후",
        "H1_EXT 리플레이는 유동 상위 47~48종목 한정(생존 편향) — 전수 30일 리플레이는 과거 DB에 없는 종목이 있어 불가",
        "야간 공백의 원인과 종목×분 완전성은 전수 API 대조 미완주로 미검증",
        "모든 실측은 2026-11-19 05:13~05:40 KST 스냅샷"],
    "artifacts": [".bench7_upbit/core7.py", ".bench7_upbit/repro.py", ".bench7_upbit/eval_a.py",
                  ".bench7_upbit/eval_b.py", ".bench7_upbit/api_gap2.py",
                  ".bench7_upbit/stage_a_repro_prefloor.json", ".bench7_upbit/stage_b.json",
                  ".bench7_upbit/symbol_memory_schema.sql",
                  ".bench7_upbit/api_gap.json(중단된 부분 시험)"]}
(WS / "v7_upbit.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
d = json.loads((WS / "v7_upbit.json").read_text())
print("VALID JSON, bytes:", (WS / "v7_upbit.json").stat().st_size)
print("keys:", list(d.keys()))
print("ledger28:", len(d["section2_accel_ledger"]["ledger_tp28"]))
