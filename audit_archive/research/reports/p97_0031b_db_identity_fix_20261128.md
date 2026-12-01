---
title: "🔧 UP DB 검증 복제본 신원 불일치 수리 (97차 0031 후속)"
---

# UP DB 검증 복제본 신원 불일치 수리 — `mr_db_facts_verify.json` 이 옛 복제본을 "라이브"로 적던 문제

- 작성: 2026-11-28 08:04 KST · 백그라운드 작업 `handoffs/🔧-up-db-검증-복제본-신원-불일치-수리`
- 근거: `research/reports/p97_0031_ledger_scan_cov_fix_20261128.md` §6-1(부수 발견)
- 사용자 승인: 2026-11-28 07:53 KST "좋아"
- 경계: **실거래(`live_enabled`)·동결 전략 파라미터·기존 원장/1분봉 데이터 변경 0.** 운영 DB 는 `mode=ro`/`query_only` 로만 읽었다. 바꾼 것은 검증·복제본 관리 계층과 그 표시다.

## 0. 결과 요약

| 항목 | 이전 | 이후 |
|---|---|---|
| UP `mr_db_facts_verify.json` | `2,531,661 / equal=true / read_mode=replica_ro` (신원은 **원본** 파일 것) | `978,339 / equal=true / read_mode=ro / verified_target=source / read_file=upbit_1m.db` (신원 = 실제 읽은 파일) |
| UP `upbit_1m.replica.db` | **379,822,080B · 2,545,063행** (분할 전 11-08~ 스냅숏 잔존, 채점·대시보드가 이걸 읽음) | **197,877,760B · 978,339행** (원본과 동일, `data_hash` 일치 · 종목 최신봉 304/304 일치) |
| 복제본 관리 | 증분 INSERT 만 → 옛 행이 영원히 남고 커짐(자동 감지 0) | `needs_reseed` 자동 판정 → 증분 중단 · 읽기 소비자 원본 폴백 · 재씨앗 경로 확보 |
| 게시 해석 | 복제본에서 잰 값이 **라이브 COUNT(*) 처럼** 실릴 수 있음 | `candle_count_verified_target`·`verified_for_source`·`verified_read_file`·`verified_rows` 로 어느 파일을 잰 값인지 드러냄 |

## 1. 원인 (실측)

1. **신원을 잘못 적었다.** `verify_counts()` 가 `_db_identity(p)`(원본 경로 `stat`)를 기록했지만, 실제 연결은 `safe_ro.open_ro(prefer_replica=True)` 의 ⓪ 경로가 고른 **복제본**이었다. 행 수는 복제본(2,531,661), 신원은 원본(195,010,560B/inode 6861258979361759350) → `_rowid_count` 의 자동 무효화(교체·크기 감소·rowid 감소)가 **원본 기준으로는 전부 정상**이라 걸리지 않았다.
2. **복제본이 분할 전 스냅숏이었다.** 11-27 분할 뒤 라이브 `upbit_1m.db` 는 977,634행 · `MIN(ts_utc)=2026-11-16T04:15`, 복제본은 `MIN(ts_utc)=2026-11-08T22:02` · 2,545,063행(원본에 없는 옛 행 156만행). `wal_replica.sync()` 는 **`INSERT OR IGNORE` 증분만** 하므로 원본에서 빠진 행을 지우지 못한다 → 복제본은 계속 커지고, manifest 는 `status=ok`(게시 성공) 이었다.
3. **게이트가 이 차이를 볼 수 없었다.** `cutoff_compare` 는 기본 `symbol_sample=8` 로 종목별 `MAX(ts_utc)` 만 비교하고(양쪽 22:49 로 동일 → `verdict=ok`, `gate=open`), 행 수는 `count_rows=False` 라 세지 않는다. 파일 크기는 manifest 자기 자신과만 비교한다(`size_mismatch` 없음). 즉 **"원본보다 182MB 큰 복제본"** 을 잡는 검사가 어디에도 없었다.
4. 영향 범위: UP 은 수집기 통계(SUM)를 먼저 쓰므로 게시물에 2.53M 이 실리지는 않았지만, ① 04시 보고·감사 기준값이 틀렸고 ② `candles_1m_source_facts` 가 "04:00 에 2,531,661행을 COUNT(*) 로 확인"으로 보였고 ③ 대시보드 `_bars_count`·채점기가 복제본을 읽는 회차에는 2.5M 을 그대로 볼 수 있었다(크기 380MB 라 COUNT 가 2.5초 예산에 자주 걸려 드러나지 않았을 뿐).

## 2. 수리

### 2-1. `research/monitor_research_20261120.py`
- **`verify_counts(prefer_source=True)`** — 검증은 "라이브 DB 의 행 수"를 재는 일이므로 `safe_ro.open_ro(prefer_replica=False, retries=6, timeout=10)` 로 **원본을 먼저** 연다(원본이 잠겨 있으면 원본의 일관 스냅숏 ③ → 그래도 안 되면 복제본).
- 레코드에 **실제로 읽은 파일**을 남긴다: `verified_target`(source/snapshot/replica) · `read_file` · `db_identity`(읽은 파일 신원) · `read_identity` · `source_identity`(원본 경로 신원) · `identity_matches_source` · `verified_for_source` · `verified_note`.
- **`_read_target_of()`** — `safe_ro` 의 `mode` 로 대상 판정(`ro`→source, `snapshot_*`→snapshot, `replica_ro`→replica).
- **`_replica_read_proof()`** — 부득이 복제본으로 폴백했을 때 신선도 증명: ① 복제본 크기 ≤ 원본 + 여유(`20%`가 아니라 `max(5%, 원본 WAL+2MB)` — `wal_replica.size_tolerance()` 와 같은 기준) ② `manifest.status == ok`. 실패하면 `count_exact=null`·`equal=null`·`refused_reason="replica_not_fresh"`, 잰 값은 `replica_observed` 에만 보존(게시 금지).
- **한 읽기 트랜잭션**(`BEGIN`~`ROLLBACK`, `snapshot_read_tx=true`)에서 `MAX(rowid)` 와 `COUNT(*)` 를 잰다 — 수집기가 1분봉을 붙이는 중에 두 질의 사이로 행이 들어와 `equal=false`(행 삭제 오진)가 되던 문제도 함께 없앴다.
- **`_verified_is_source_backed(ver)`** — 검증값을 라이브 사실로 써도 되는지 판정(새 필드 `verified_for_source` → 구 레코드는 `read_mode` 로 판정, `replica_ro` 면 불신).
- **`_rowid_count()`** — ㉠ 신뢰 판정을 통과해야 정확값을 쓰고, ㉡ 통과 못 하면 `_invalidate_dbfacts(reason="verified_from_replica_no_proof")` 로 **자동 무효화**(행 수는 `MAX(rowid)` 참고값), ㉢ 신원 비교 기준을 `source_identity`(없으면 `db_identity`)로 바꿔 **원본의 교체·분할만** 무효화 사유가 되게 했다(스냅숏·복제본 신원 때문에 오탐하지 않게).
- **`db_facts()`** — 수집기 통계(SUM)를 쓰는 회차에도 `candle_count_verified_rows`·`..._target`·`..._for_source`·`..._read_file`·`..._verified_at` 을 함께 싣는다(검증값을 이번 회차 값으로 승격하지는 않는다).
- **`_cc_prov()`** — 위 키들을 게시물(`candle_count_provenance`)에 통과시킨다.

### 2-2. `research/collab_ledger.py`
- `totals.candles_1m_source_facts.<market>` 에 `verified_target`·`verified_for_source`·`verified_read_file`·`verified_rows` 추가.
- `candles_1m_exact_rows` 의 `exact` 목록에서 **`verified_for_source=false` 를 제외**(복제본에서 잰 값을 라이브 정확값 합계로 쓰지 않는다).
- `candles_1m_method_note` 에 "verified_target = 그 COUNT(*) 를 잰 파일" 문장 추가.

### 2-3. `research/wal_replica.py` (낡은 복제본 처리)
- **`_staleness(src, dst, prev)`** — O(1)/stat 수준 감지: ① `replica_larger_than_source`(복제본 > 원본+여유 = 원본에 없는 행) ② `source_replaced`(씨앗 이후 inode/device 변경) ③ `source_shrank`(씨앗 이후 원본이 여유 이상 축소 = VACUUM·분할).
- **`sync()`** — 감지되면 **증분을 멈추고**(옛 행 위에 더 쌓지 않는다) `status="needs_reseed"` + `reason`·`evidence`(양쪽 신원·씨앗·허용 여유)를 남긴다. 보조로 회전 4종목의 `MIN(ts_utc)` 를 원본과 비교해 `replica_has_older_rows` 도 잡는다(인덱스 조회, 추가 비용 ~ms).
- **`resolve_reader()`** — `replica_larger_than_source` · `source_replaced_since_seed` · `source_shrank_since_seed` 를 **읽기 선택 단계에서** 거부하고 원본으로 폴백. `manifest.status != ok`(needs_reseed 포함)도 종전대로 거부.
- **`publish()`** — manifest 에 `seed{kind:"full_backup", generated_at, identity{inode,device,bytes,mtime}, source_bytes, rows}` 를 남긴다(씨앗 시점 원본 신원 = 이후 교체·분할 판정 기준).
- **`sync()` manifest** — `seed.identity` 를 **이어 받아** 보존(매 회차 덮어써 씨앗 이력이 사라지던 문제 수정). 없으면 마지막 정상 확인 시점의 원본 신원으로 1회 박는다.
- **`size_tolerance(src_bytes, src_path)`** — 허용 여유 = `max(원본 5%, 원본 WAL + 2MB)`. 복제본은 `backup()` 으로 -wal 내용까지 쓰이므로 이만큼은 정상, 그 이상이면 옛 행이다. `monitor_research` 도 같은 함수를 쓴다.

### 2-4. 운영 복구(실행)
- **UP 복제본 재씨앗**: `wal_replica.py --publish state/upbit_1m.db --budget-s 250` → `status=ok`, **4.86초**, `197,877,760B`(원본과 동일) · `data_hash_equal=true` · `bytes=pages*page_size` · `duplicate_rows=0` · `cutoff.verdict=ok` · `symbols_max_ts_equal=304/304` · `defects=[]`.
- **04시 액션 문서**(`🌅-매일-04시-종합-성과-리뷰-보고서/action.md`) — 0-a 절에 `verified_target`·`verified_for_source`·한 트랜잭션 규칙을 적고, **0-b(복제본 재씨앗)** 한 줄(`--publish … --budget-s 250`, 실측 4.9초)과 확인 항목을 추가.

## 3. 실측 검증

### 3-1. `--verify-counts` 재실행(2026-11-28 08:01:53~08:02:12, 원본 직접)
```
upbit  rowid 978,339 = COUNT(*) 978,339  equal=true  delta=0  count 9.64s  read_mode=ro
       verified_target=source  verified_for_source=true  read_file=upbit_1m.db
       db_identity{size 197,877,760 · inode 6861258979361759350} = source_identity   identity_matches_source=true
       snapshot_read_tx=true
kr     rowid 1,691,232 = COUNT(*) 1,691,232  equal=true  count 5.34s  read_mode=ro  target=source
us     rowid 2,471,241 = COUNT(*) 2,471,241  equal=true  count 3.16s  read_mode=ro  target=source
```
수리 전 값(2,531,661)은 `state/archive/mr_db_facts_verify_pre_p97b_20261128T040146.json` 에 보존했다.

### 3-2. 복제본 게이트(수리 전 파일 상태로 확인)
```
wal_replica --resolve upbit_1m.db
→ used=source, reason="replica_larger_than_source(379871232>197812224+tol67108864)"   (수리 전 379MB 복제본)
월드 08:00 회차 수집기 로그: status=needs_reseed copied=None inserted=None sec=0.08   ← 운영 경로에서 감지·증분 중단
재씨앗(08:01) 후: status=ok, 197,877,760B, seed.identity.inode=원본 inode
```

### 3-3. 테스트
| 테스트 | 결과 |
|---|---|
| `research/test_p94_rowid_invalidation.py` | **10/10 PASS**(기존 무효화·캐시 실패 기록 그대로) |
| `research/test_p95_middle_delete.py` | **5/5 PASS**(중간 행 삭제 감시 그대로) |
| `research/test_p97b_replica_identity.py`(신규) | **11/11 PASS** — 원본 우선·읽은 파일 신원 기록 / 옛 복제본이 옆에 있어도 라이브를 잼 / 복제본 폴백 시 신선도 증명 실패 → `count_exact=null`·`refused_reason` / 그 레코드의 정확값 미사용+무효화 / **표시 없는 구 레코드(read_mode=replica_ro)도 무효화** / `sync` 가 `needs_reseed` 로 멈춤 / 재씨앗 후 복제본 재사용 / 신선한 복제본은 신뢰 / 원본 교체 시 `source_replaced_since_seed` 거부 |

결과 파일: `research/test_results/verify_p97b_replica_identity_20261128.json`(외 p94·p95 재실행분)

### 3-4. 5분 회차·공개 장부
| 검증 | 결과 |
|---|---|
| `scheduled-action check scheduled-actions/📊-업비트-전진검증-채점` | **quiet**, **14초**(5분 회차 60초 상한). 재씨앗 뒤 자동 회차 8~22초 |
| 공개 `data/status.json`(08:19:05 게시, commit `fa401062`) | `markets.upbit.candles_1m=978,339` · `candles_1m_query="COUNT(*)"` · `totals.candles_1m=5,140,812`(UP+KR+US 전부 COUNT(*)) — 2.5M 계열 값 없음 |
| 공개 `monitor/latest.json`(08:19:07 게시, commit `b2fc91b1`, research gen 08:18:48) | `markets.upbit.candle_count_provenance` = `candle_count_verified_rows=978,339` · `target=source` · `for_source=true` · `read_file=upbit_1m.db` · `verified_at=2026-11-28T08:01:53` |
| 공개 `totals.candles_1m_source_facts.upbit` | `rows=1,238,457(SUM)` 옆에 `verified_rows=978,339` · `verified_target=source` · `verified_for_source=true` · `equals_count_star=true` · `invalidated=false` · `differs_from_this_round=true`(정의가 다른 두 수치를 둘 다 드러냄) |
| 소비자 단위 확인(`db_facts`→`_cc_prov`→`collab_ledger._candles_totals`) | 같은 값이 research 캐시 → 게시물까지 동일하게 전달됨 |
| 대시보드 봉 수 캐시 | `upbit_1m.replica` = 978,339(수리 후 실측), 옛 2.5M 캐시 없음 |
| 복제본 재동기화 | 08:06 수집기 회차 `status=ok copied=304 inserted=281 sec=3.38 defects=[]`, seed 신원(원본 inode) 유지 |

## 4. 바꾼 파일

| 파일 | 내용 |
|---|---|
| `research/monitor_research_20261120.py` | `verify_counts` 원본 우선·읽은 파일 신원·복제본 신뢰 증명·한 트랜잭션, `_read_target_of`·`_replica_read_proof`·`_verified_is_source_backed` 신설, `_rowid_count` 신뢰 게이트·무효화, `db_facts` 검증값 동봉, `_cc_prov` 키 확장 |
| `research/wal_replica.py` | `_file_identity`·`_size_tol`/`size_tolerance`·`_staleness` 신설, `sync` needs_reseed 중단·4종목 MIN 비교, `resolve_reader` 3중 거부, `publish`/`sync` 의 `seed.identity` |
| `research/collab_ledger.py` | facts 에 `verified_target/for_source/read_file/verified_rows`, `exact_rows` 에서 복제본 값 제외, note 문장 |
| `research/test_p97b_replica_identity.py` | **신규** 테스트 11건 |
| `scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md` | 0-a 검증 레코드 설명·0-b 복제본 재씨앗 절차 |
| 데이터 | `state/mr_db_facts_verify.json`(UP/KR/US 재검증), `state/upbit_1m.db.replica.json` + `upbit_1m.replica.db`(재씨앗), `state/archive/mr_db_facts_verify_pre_p97b_20261128T040146.json`(수리 전 보존) |

## 5. 남은 한계·주의

1. **분할은 앞으로도 복제본을 낡게 만든다.** 이제 `sync` 가 `needs_reseed` 로 멈추고 읽기는 원본으로 폴백하므로 **값은 틀리지 않지만**, 재씨앗 전까지 채점·대시보드의 복제본 이점(잠금 회피)이 사라진다. 04시 0-b 가 그 복구 지점이다. 5분 회차에 자동 씨앗을 넣지 않은 이유: 197MB `backup()` 이 경합 시 47~100초까지 걸려 60초 상한을 넘길 수 있다.
2. **복제본 신선도 증명은 크기·manifest 기반**이다(원본을 못 여는 상황이라 행 수 비교가 불가). 행 수가 같은 채 내용만 다른 복제본은 이 증명으로 못 잡는다 — 그 경우는 `_rowid_count` 의 무효화(신원·rowid·표본)와 04시 전종목 표본(`_sample_spec`)이 맡는다.
3. **`cutoff_compare` 의 행 수 미측정은 그대로다**(회차 예산). 대신 크기·씨앗 신원·MIN(ts) 표본이 그 자리를 메운다.
4. UP `COUNT(*)` 는 이번에 9.64초(웜)였다. 04시 `timeout 240` 안에 세 시장 합계 ~18초로 여유가 크다(장중 콜드 시 45~67초 편차는 종전과 같다).
5. 이번 실행에서 `research/test_results/verify_p94_rowid_20261127.json`·`verify_p95_middle_delete_20261127.json` 이 재실행으로 갱신됐다(같은 테스트의 최신 결과, 판정 all_pass 유지).

## 6. 재현

```bash
cd <WORKSPACE>
python3 -m py_compile research/monitor_research_20261120.py research/wal_replica.py research/collab_ledger.py
python3 research/test_p97b_replica_identity.py          # 11/11
python3 research/test_p94_rowid_invalidation.py        # 10/10
python3 research/test_p95_middle_delete.py             # 5/5
scheduled-action check "scheduled-actions/📊-업비트-전진검증-채점"       # quiet, ~14초

# 복제본 상태·읽기 선택
python3 research/wal_replica.py --status "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
python3 research/wal_replica.py --resolve "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"

# 검증 재실행(원본 직접)
DASH_STATE_DIR="<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state" timeout 290 \
  python3 research/monitor_research_20261120.py --verify-counts
```
