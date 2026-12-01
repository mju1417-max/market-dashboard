# REPRO_ENVIRONMENT — 실행 환경 스펙(실측)

작성 2026-12-01 KST · 이 환경에서 실제로 돌린 결과를 재현하기 위한 최소 정보.

## 1. 하드웨어·OS

| 항목 | 실측값 | 확인 명령 |
|---|---|---|
| OS | Linux 6.12.118-guest-1.2 (x86_64) | `uname -srm` |
| CPU | 2 코어 | `nproc` |
| 컨테이너 | `/workspace` 가 작업 루트, `/tmp` 는 작은 tmpfs(설치 시 `TMPDIR` 을 워크스페이스로) | — |
| 네트워크 | 수집기만 외부 접속. **재현 스크립트(repro_verify)는 네트워크 0** | — |

## 2. 파이썬 런타임

| 런타임 | 경로 | 버전 | 쓰임 |
|---|---|---|---|
| 운영 | `/usr/local/bin/python3` | 3.12.16 | 수집·발송·원장(`forecast_ledger`)·평가(`forecast_eval`)·`repro_verify` |
| 연구 | `<WORKSPACE>/.venv_research/bin/python` | 3.12.16 | P0 ML 벤치마크·무거운 스터디(lightgbm/duckdb/pyarrow) |

의존성 고정본은 **`requirements_frozen.txt`** (같은 폴더). 핵심 차이 하나만 기억하면 된다:
운영 `numpy==2.5.4`, 연구 `numpy==2.5.5`. 두 값 모두 `repro_verify` 의 rtol 1e-6 안에서 일치한다.

## 3. 이 저장소의 계산이 기대는 패키지

| 용도 | 패키지 | 비고 |
|---|---|---|
| 수치·특징·GP·MLP | numpy | 전 계산의 기반. 부트스트랩은 `default_rng(seed)`(PCG64) |
| 트리 벤치마크 | scikit-learn 1.9.1 | `MLPClassifier/Regressor`, `HistGradientBoosting*` (random_state=7) |
| 무거운 집계 | polars 2.1.0 / pyarrow 26.0.1 / duckdb 2.0.1 | 연구 런타임에만 |
| 시세 수집 | requests 2.34.2, websockets 17.4, yfinance 1.8.0 | 운영 런타임 |
| 없음 | torch, tensorflow | 의도적으로 미설치 |

## 4. 재현 명령(그대로 복사해 실행)

```bash
# 0) 폴더
cd research/repro_package

# 1) 의존성(운영 런타임 기준 — numpy 하나면 충분)
python3 -m pip install "numpy==2.5.4"

# 2) 계산 규칙 재현 + 기대값 대조 (네트워크·DB·원시 시세 불필요)
python3 repro_verify.py --report     # 지금 계산한 값 표
python3 repro_verify.py --check      # expected_outputs.json 과 대조 → PASS/FAIL
python3 test_repro_verify.py         # 21개 단위 테스트

# 3) 예측 성능 평가(P4) 재현 — 이쪽은 실데이터 원장이 필요하다(비공개 경로)
python3 ../../research/forecast_ledger.py --verify
python3 ../../research/forecast_eval.py
```

## 5. 실행 시간(실측)

| 명령 | 시간 | 비고 |
|---|---|---|
| `repro_verify.py --check` | 약 0.9초 | 합성 12종목×900봉, 부트스트랩 2000회×4회 |
| `test_repro_verify.py` | 약 0.8초 | 21 테스트 |
| `forecast_ledger.py --backfill` | 약 0.4초 | rec_live.db 1,476행 편입(읽기 전용) |
| `forecast_eval.py` | 약 1.5초 | 원장 1,476행 + 1분봉 재생 734건 |

## 6. 결정성에 영향을 주는 것들

- **시드**: 합성 표본 `SEED=20261201`, 부트스트랩 `seed=7`(2000회), 표준화 표본 추출 없음.
- **부동소수**: `repro_verify` 는 float64 로 계산하고 `rtol 1e-6` 로 비교한다. numpy 패치 버전이
  달라도 통과하지만, `expected_outputs.json` 을 다시 만들면(`--emit`) 값이 마지막 자리에서 바뀔 수 있다.
- **학습 모델**: MLP/HGB 가중치는 라이브러리·스레드 수에 따라 비트 단위로 재현되지 않는다.
  그래서 재현 대상에서 **제외**하고, 입력(특징·라벨·분할·체결필터)과 평가 게이트만 재현한다.
  (모델 사양은 `REPRO_SPEC.md` 7절에 적었다.)
- **DB**: SQLite 는 읽기 전용(`mode=ro`)으로만 연다. 평가가 원장·DB 를 쓰지 않는다.
