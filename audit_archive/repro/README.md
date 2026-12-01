# repro_package — 독립 재현 환경 (P3)

원시 시세를 재배포하지 않고도 **같은 연구를 제3자가 다시 돌려 검증**할 수 있게 만든 묶음.
GPT(감사자) 또는 다른 연구자가 이 폴더만 받아 `--check` 한 번으로 우리 계산을 확인한다.

## 파일

| 파일 | 무엇 | 전달 등급 |
|---|---|---|
| `REPRO_SPEC.md` | 스키마·특징 26개 수식·라벨·분할·시드·기대값·원장 스키마 | 공개 |
| `repro_verify.py` | 재현·검증기(numpy + 표준 라이브러리). `--report / --check / --emit / --json` | 공개 |
| `expected_outputs.json` | 기대 출력값(합성 표본 고정 시드) | 공개 |
| `test_repro_verify.py` | 단위 테스트 21개 | 공개 |
| `universe_frozen.json` | 동결 유니버스 3시장×150종목 + 해시 | 공개 |
| `REPRO_ENVIRONMENT.md` | OS·파이썬·패키지 실측, 실행 시간 | 공개 |
| `requirements_frozen.txt` | `pip freeze` 발췌(운영/연구 두 런타임) | 공개 |
| `NON_RECOVERABLE_DATA.md` | 재수집으로 복원 불가한 데이터와 사유 | 공개 |
| `DATA_ACCESS_GUIDE_ADDENDUM.md` | **공개 GitHub Releases 는 비공개 전달 수단이 아니다** 정정 + 전달 등급표 | 공개 |

## 30초 사용법

```bash
python3 -m pip install "numpy==2.5.4"
python3 repro_verify.py --check    # → PASS 독립 재현 일치 (rtol 1e-6)
python3 test_repro_verify.py       # → 21/21 OK
```

## 이 묶음이 재현하는 것 / 아닌 것

- 재현: 1시간봉 특징 26개(P119), 전방 라벨(MFE/MAE/만기), 체결 필터, 65%/72h 엠바고 분할과
  **Walk-Forward 4블록**(P120), GP 수식 파싱·평가와 상위 p% 선택·일 블록 부트스트랩·승격 게이트(P123),
  유니버스 해시.
- 재현 안 함: 신경망·부스트팅 **학습 가중치**(버전·스레드 의존), 원시 시세(재배포 제한),
  비공개 원장의 실데이터 수치(요약으로만 공유).

## 교차검증 기록(2026-12-01)

재현 구현을 생산 코드와 같은 합성 입력에서 직접 대조했다.

| 대상 | 생산 코드 | 최대 오차 |
|---|---|---|
| 특징 26개 | `research/.p119/lib119.compute` | 5.9e-08 (float32 반올림) |
| 전방 라벨(MFE/MAE/term 72h) | `lib119.forward` | 7.4e-09 |
| 체결 필터 | `lib120.fill_ok_hourly` | 0 (완전 일치) |
| 분할(dev/oos, cut/mid) | `lib120.split_hourly` | 0 (완전 일치) |
| 손익(TP/만기) | `lib120.payoff_hourly` | 6.5e-09 |
| GP 수식 평가 | `research/.p123/gp_symbolic.ev` | 0 |

발견한 결함: `P119-IDX-LABEL-SWAP` — `lib119` 의 `idx_dd20`·`idx_ma60` 두 열의 이름과 값이 서로
뒤바뀌어 있다. 재현은 값 그대로 하고, 해석 시 주의하도록 `REPRO_SPEC.md` 4절·`expected_outputs.json`
`known_defects` 에 적었다.
