---
title: 🧠 P120 신경망·HGB Shadow 자동 구축
kind: scheduled-action
schedule:
- repeat: once
  date: '2026-11-30'
  at: 04:15
paused: true
---

2026-11-29 21:59 KST 정욱님 지시(`#24641`: "그럼 내일 4시에 진행시켜줘")에 따라, 일일 사용량 한도가 리셋되고 04시 종합 보고서가 끝난 직후인 **2026-11-30 04:15 KST**에 P120 통과 모델 **A(KR 1h 급락반등 ∩ MLP알파 상위 1%, +3.39%)** 및 **E(US 일봉 HGB 상위 2%, +2.03%)** 전진 Shadow를 구축·등록한다.

## 실행할 일

1. `research/reports/p120_long_horizon_mlp_swing_20261129.md` 및 `research/evaluation_summaries/p120_long_horizon_mlp_swing_20261129.json`, `research/.p120/models/`(`p120_kr1h_mlp_alpha.joblib`, `p120_usd_hgb_clf.joblib`)를 바탕으로 다음을 구축한다:
   - **방안 A** (`KR 1h 급락반등 ∩ MLP알파 상위1%`, 72h·TP+10%·무손절): 기존 `scheduled-actions/🕒-kr-시간봉-스윙-shadow/`에 4번째 규칙(`KR_INDEXDIP_MLP_A`)으로 통합하거나 별도 `scheduled-actions/🧠-p120-신경망-스윙-shadow/`를 생성해 연결한다(활성 체크 20/20 상한을 넘지 않도록 통합 또는 기각 Shadow 1개 정리).
   - **방안 E** (`US 일봉 HGB분류 상위2%`, 10일·TP+10%·무손절): `scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow/` 또는 `🧠-p120-신경망-스윙-shadow/`에 통합해 체크 슬롯을 절약한다.
   - 두 규칙 모두 P120 §Shadow 연결 명세와 100% 일치시키고(일별 횡단면 순위 고정·절대 임계값 금지, 상한가 락/갭 체결 필터, 5슬롯 분산 회계, AI 호출 0원), `전진검증 중 · 비거래` 고정, 실거래/텔레그램 잠금, `research/daily_report_generator.py` 연결 및 드라이런 `rc=0`, 셀프테스트·불변성 PASS, `scheduled-action check` → `quiet(exit 1)` 검증 후 정식 등록한다.
2. 완료 후 정욱님께 구축·등록 완료 사실과 첫 전진 신호 예상 시각(KR 11-30 10:00 마감 봉, US 12-01 07:10 확정 봉)을 간결히 보고한다.
