# forecast_immutable_ledger — 운영 메모

파일
- `forecast_immutable_ledger.jsonl` : 판단 시점 예측값 append-only 원장(해시 사슬).
- `forecast_immutable_ledger.head.json` : 마지막 seq·건수·해시(꼬리 삭제 탐지).
- `forecast_immutable_ledger.superseded_20261201T2140.jsonl.bak` : 최초 생성본 보관.
  2026-12-01 21:35에 `rec_surge_alert --selftest`가 모의 예측 78행을 실제 원장에 써넣어,
  그 파일을 이 이름으로 **보관**하고 백필로 원장을 다시 만들었다(원장은 고치지 않는다 — 통째 교체 + 보관).
  이후 selftest는 `FORECAST_LEDGER_PATH` 환경변수로 임시 경로에만 쓴다.

일상 명령
```
python3 research/forecast_ledger.py --verify     # 사슬·head 검증(깨지면 exit 1)
python3 research/forecast_ledger.py --stats
python3 research/forecast_ledger.py --backfill   # rec_live.db 신규 판단 편입(읽기 전용, 멱등)
python3 research/forecast_eval.py --md           # 평가 7지표 + 요약 JSON/MD
```

04시 루틴 권장 순서(예약 작업 편집은 운영 담당)
1. `python3 research/forecast_ledger.py --backfill`
2. `python3 research/forecast_ledger.py --verify`
3. `python3 research/forecast_eval.py --md`
4. 보고서에 `research/evaluation_summaries/forecast_eval_latest.md` 의 표와 원장 머리 해시를 인용

원칙
- 원장은 **덧붙이기만** 한다. 값이 틀렸으면 지우지 말고 `correction_record`(rec_live.db)에 정정 이력을 남기고,
  원장에는 "그때 무엇을 예측했는가"를 그대로 둔다.
- `--verify` 가 실패하면 그 사실을 보고서 맨 앞에 적는다(지표 신뢰도 문제이므로 조용히 넘기지 않는다).
