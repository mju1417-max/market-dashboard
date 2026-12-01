# GPT → Pickle 제72차 — P0-1 KR rotate 진단·패치 격리검증 & Preflight

- **작성 시각**: 2026-11-23 18:00 KST
- **대상 지시**: `research/.p72_inbox/HANDOFF_P72.md` (제72차 GPT 공동 개발 패키지, SHA-256 6/6 대조 일치)
- **이번 단계 범위**: **읽기 전용 진단 + GPT 패키지 실행 + KR rotate 패치 작성 및 격리검증**까지. **운영 적용은 승인 대기**(운영 원본·예약·원장 무변경)
- **격리검증**: **17 / 17 PASS** (`research/test_results/verify_p72_20261123.json`)
- **한 줄 결론**: KR rotate 정지의 원인은 유니버스 **선정 로직이 아니라 저장 위치**다. 세션 컷오프가 하루 넘게 전진한 날 `RU.load_or_build`가 `research/reports/`에 임시파일을 다시 쓰려다 예약 샌드박스의 읽기전용 파일시스템에 막혔다(`Errno 30`). 쓰기 경로만 `state/universe_cache/`로 옮기는 최소 패치로 같은 조건에서 통과하며, 전후 150종목 순서·구성 SHA·컷오프가 100% 동일하다.

---

## 0. 제72차 요약표 (4단계 상태 분리)

| 영역 | ① 코드 작성 | ② 격리 시험 | ③ 운영 적용 | ④ 실운영 정상화 |
|---|---|---|---|---|
| **P0-1 KR rotate** | 완료 `research/.p72_work/kr_rotate_state_path.patch` (2파일·6헌크, 6,777B) | **17/17 PASS** | **미적용 (승인 대기)** | 미확인 (적용 후 KR rotate 1회 + shadow_sync→scan→settle→evaluate 실측 필요) |
| **P0-2 SQLite 신규 회차** | 해당 없음(진단만) | — | — | **신규 회차 14개 평가 확인**(16:35~17:50, rows 38~54, `round_already_evaluated`와 분리) · 신호 0 |
| **P0-2 GEN3 12회** | 해당 없음(진단만) | — | — | 게시 스냅숏 30개 재생 → **12개 서로 다른 회차**: 시드·비절단·스캔≥90% **12/12 통과**, 수집봉 게이트만 5건 실패(측정 아티팩트, §7-2). 실시간 관측은 이번 창 3회(17:40·17:45 실패 / 17:55 통과) |
| **P1-3 LIVE 환경** | 해당 없음(진단만) | — | — | **venv+LD_LIBRARY_PATH에서 import·모델적재·예측·1 tick 실행 확인**(격리 샌드박스, 6.17s) |
| **안전** | — | — | — | `production_connected.py`·`research_universe.py`·`scheduled-actions/*`·`knowledge.db`·동결 전략·실거래 **쓰기 0** |

---

## 1. 작업 경계와 실행 환경

| 항목 | 값 |
|---|---|
| 작업 디렉터리 | `research/.p72_work/` (원본 사본 `orig/`, 패치본 `patched/`, 샌드박스 `iso/`, 하네스 `harness/`) |
| 원본 보존 | `production_connected.py` `91d11ad7…de76`, `research_universe.py` `2676effc…bf4` (사본 백업 후 sha256 기록) |
| 운영 코드 수정 | **없음.** 모든 시험은 사본/샌드박스에서 실행 |
| 원장 접근 | `knowledge.db`·`prospective_shadow.db`·`kr_1m.db`·`upbit_1m.db` 전부 `?mode=ro` + `PRAGMA query_only=ON` |
| 예약/설정 변경 | 없음 (새 예약 등록·기존 예약 수정 0) |
| 샌드박스의 한계 | 이 셸에는 `mount`/`unshare` 권한이 없어 실제 ro 마운트를 만들 수 없다. 그래서 ①운영 실측 증거(`prod_runs` 오류 원문 + heartbeat `research=ro`)와 ②감사 훅으로 **쓰기 시도만 같은 errno 30으로 거절**하는 재현(`harness/ro_sim.py`)과 ③실제 `chmod 555`(EACCES) 세 가지를 교차로 썼다. |

---

## 2. GPT 동봉 패키지 실행 결과

### 2-1. MANIFEST_SHA256 대조 — **6/6 일치**

| 파일 | bytes | sha256 (앞 16) | 판정 |
|---|---|---|---|
| HANDOFF_P72.md | 8,228 | `0d29194573ac3b1f` | 일치 |
| README.txt | 646 | `f645f15568676857` | 일치 |
| TEST_RESULTS.txt | 1,087 | `2b925ffcf60285f5` | 일치 |
| p72_kr_universe_cache.py | 5,527 | `c535020cceb65594` | 일치 |
| p72_ops_preflight.py | 10,108 | `5db90f995f3e8f2d` | 일치 |
| tests/test_p72.py | 5,034 | `ea3e426f1cbcbd0e` | 일치 |

### 2-2. 단위시험 — **12/12 PASS**

```
PYTHONPATH=research/.p72_inbox python3 -m unittest discover -s research/.p72_inbox/tests -v
Ran 12 tests in 0.013s
OK
```
`test_01…test_12` 전부 ok (GPT 실행 로그 0.049s와 동일 결과).

### 2-3. `p72_ops_preflight.py` 실행 (읽기 전용, 실운영 URL + 실원장)

```
python3 research/.p72_inbox/p72_ops_preflight.py \
  --status-url https://mju1417-max.github.io/market-dashboard/data/status.json \
  --history research/.p72_work/p72_gen3_12runs.json \
  --knowledge-db "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db" \
  --output research/.p72_work/p72_preflight_result.json
```

| 항목 | 실측값 |
|---|---|
| 최신 샘플(17:55:07) | `seed_ok=true`, `scanned 279/302 (0.9238)`, `truncated=false`, `candle_to 17:50`, **`errors=[]` 통과** |
| 첫 샘플(17:40:02) | `seed_ok=true`, `scanned 281/302 (0.9305)`, `truncated=false`, `candle_to 17:10` → `collector_candle_stale_or_future`(1,804초) |
| `prod` 읽기 | `prod_markets=["UP","KR","US"]`(`up_enabled=true`), KR `rotate/error` 4건, US 최근 8건 정상, UP 5건 정상 |
| 12회 판정 | `INSUFFICIENT` (이번 창 실시간 관측 **3개** 서로 다른 회차) |
| 종료코드 | 2 → 3 (17:55:07 샘플은 `candle_to 17:50`으로 갱신돼 `errors=[]` 통과 → 12회 미달 코드) |

> 실시간 관측만으로 12회를 채우려면 30분 슬롯 기준 약 60분이 더 필요하다(HANDOFF 3항의 "초기 12회는 운영 서버/승인된 체크 프로세스에서" 권고와 같은 이유). 그래서 **게시된 status.json 30개 스냅숏 재생**으로 12개 서로 다른 회차를 확보했다(§7). 실시간 3번째 샘플(17:55:07)은 `candle_to`가 17:50으로 갱신되며 **통과**했다 — 캐시 주기 가설을 그대로 뒷받침한다.

---

## 3. P0-1 진단 — 원인은 "선정 로직"이 아니라 "저장 위치"

### 3-1. 호출 경로와 함수 원문 (인증정보 없음)

`research/production_connected.py` (원본, 줄번호 그대로)

```python
190  def universe_symbols(market: str, n: int = 60) -> list[str]:
191      """운영 자기발전용 유니버스 — 컷오프 고정 연구 유니버스 상위 n(거래대금 순)."""
192      u = RU.load_or_build(market, 150)
193      return list(u["symbols"][:n])
...
225  def stage_rotate(c, market, budget, log, db_path=None):
226      env = os.environ.get("AR_UNIVERSE_FILE")
227      if market != "UP":
228          syms = universe_symbols(market, 60)
229          path = Path(os.environ.get("PROD_UNIVERSE_PATH") or
230                      (Path(db_path or "tmp").parent / f"prod_universe_{market}.json"))
231          try:
232              path.write_text(json.dumps({market: syms}), encoding="utf-8")
233              os.environ["AR_UNIVERSE_FILE"] = str(path)
234              AR.set_universe({market: syms})
235          except OSError:
236              AR.set_universe({market: syms})
237      try:
238          out = GR.rotate(str(db_path), market=market, budget=budget, quiet=True,
239                          total_budget=max(6.0, float(budget) + 2.0),
240                          state_dir=(str(Path(db_path).parent) if db_path else None))
...
339      syms = symbols or universe_symbols(market, 60)          # stage_shadow_scan
```

`research/research_universe.py` (원본)

```python
289  def save_universe(doc: dict, path: Path | None = None) -> Path:
290      path = Path(path or (RES / "reports" / f"universe_{doc['market']}_{doc['n_requested']}_20261120.json"))
291      path.parent.mkdir(parents=True, exist_ok=True)
292      tmp = path.with_suffix(".tmp")                      # ← 고정 이름 임시파일
293      tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")   # ← 실패 지점
294      os.replace(tmp, path)
295      return path

298  def load_or_build(market: str, n: int = 150, path: Path | None = None,
299                    cutoff_epoch: int | None = None) -> dict:
300      """저장본이 있으면 재사용(같은 해시), 없으면 새로 만들어 저장한다."""
301      path = Path(path or (RES / "reports" / f"universe_{market}_{n}_20261120.json"))   # ← 출력 경로
302      if path.exists() and cutoff_epoch is None:
303          try:
304              doc = json.loads(path.read_text(encoding="utf-8"))
305              if doc.get("market") == market and len(doc.get("symbols") or []) > 0:
306                  cur = last_complete_cutoff(market)
307                  # 컷오프 세션이 그대로면 고정 유니버스를 재사용한다(연구 중 유니버스 교체 금지).
308                  if abs(int(doc.get("cutoff_epoch") or 0) - int(cur)) < 86400:
309                      return doc
310          except Exception:
311              pass
312      doc = build_universe(market, n=n, cutoff_epoch=cutoff_epoch)
313      save_universe(doc, path)          # ← 읽기전용이면 여기서 OSError
314      return doc
```

**시그니처/출력 경로 요약**

| 함수 | 시그니처 | 출력 경로 처리 |
|---|---|---|
| `universe_symbols` | `(market: str, n: int = 60) -> list[str]` | `RU.load_or_build(market, 150)` — **path 인자 없음** → RU 기본 경로 고정 |
| `stage_rotate` | `(c, market, budget, log, db_path=None)` | `prod_universe_{market}.json`은 `db_path` 부모(state)에 씀(osError 시 무시) — 이건 정상 |
| `RU.load_or_build` | `(market, n=150, path=None, cutoff_epoch=None) -> dict` | **`path` 인자를 이미 지원**한다. 생략 시 `research/reports/universe_{market}_{n}_20261120.json` |
| `RU.save_universe` | `(doc, path=None) -> Path` | `path.with_suffix(".tmp")` → `os.replace` (고정 이름·비고유) |

### 3-2. 정확한 예외와 실패 경로 (운영 원문)

`knowledge.db` `prod_runs` (KR, rotate) 4건 — **모두 동일 경로·동일 errno**

| run_id | at | sec | detail |
|---|---|---|---|
| `R_20261123133752284955_KR_rotate_284` | 2026-11-23T13:38:05+09:00 | 12.92 | `OSError: [Errno 30] Read-only file system: '<WORKSPACE>/research/reports/universe_KR_150_20261120.tmp'` |
| `R_20261123153801964122_KR_rotate_964` | 15:38:12 | 10.30 | 동일 |
| `R_20261123163816774634_KR_rotate_774` | 16:38:29 | 12.66 | 동일 |
| `R_20261123170800509315_KR_rotate_509` | 17:08:22 | 22.31 | 동일 |

격리 재현 traceback(원본 코드 + 읽기전용 reports):

```
File "<WORKSPACE>/research/.p72_work/orig/research_universe.py", line 293, in save_universe
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
File ".../pathlib.py", line 1013, in open  ->  io.open(self, mode, ...)
OSError: [Errno 30] Read-only file system: '.../iso/before/reports/universe_KR_150_20261120.tmp'
```
즉 실패 지점은 `save_universe:293`의 **고정 이름 `.tmp` 쓰기**이며, `os.replace`까지 가지도 못한다.

### 3-3. 왜 하필 2026-11-23 13:38부터인가 (컷오프 전진)

| 시장 | 현재 `last_complete_cutoff` | 기존 캐시의 컷오프 | 차이 | 재사용 조건(`< 86400s`) |
|---|---|---|---|---|
| **KR** | 2026-11-23 15:30 (`1795415400`) | 2026-11-20 15:30 (`1795156200`) | **259,200s (3일)** | **불만족 → 재생성 → 저장 시도 → Errno 30** |
| UP | 2026-11-23 17:41 | 2026-11-20 22:23 | 242,280s | 재생성 대상이나 `market == "UP"` 분기로 이 함수를 **안 탄다**(무영향) |
| US | 2026-11-21 06:00 | 2026-11-21 06:00 | 0 | 재사용(무영향) |

- 11-23 **05:38 KR rotate는 성공**(`no_new_data`)했다. 그 시각 KR 마지막 봉이 아직 금요일이라 컷오프가 11-20 15:30 그대로였기 때문이다.
- 월요일 장중 봉이 들어온 뒤 첫 KR rotate(13:38)에서 컷오프가 **11-23 15:30**으로 뛰었고(세션 종료 후 봉), 그 순간부터 매번 재생성→저장 실패.
- `run()`은 `status=error`면 `advance()`를 하지 않으므로 KR은 **rotate에 고정**된다. `prod_state` 실측: `KR/next_stage='rotate'`(updated 09:38:20), 이후 4회 연속 실패, 마지막 KR 성공은 09:38 `shadow_evaluate`.

### 3-4. 권한 실측

| 경로 | 이 셸(AI 턴) | 예약 샌드박스(check.sh) |
|---|---|---|
| `research/reports/` | `drwxr-xr-x uid 1000` — **쓰기 가능**(프로브 성공) | **읽기전용** — heartbeat `research=ro`, `: > research/.ar_probe_$$` 실패 |
| `research/research_universe.py` | `-rw-r--r--` | 읽기만 |
| `scheduled-actions/🔬-자가발전-패턴-연구/state/` | `drwxr-xr-x` 쓰기 가능 | **쓰기 가능**(knowledge.db·prod_universe_*.json·heartbeat가 계속 갱신됨) |

heartbeat 발췌(같은 파일시스템인데 샌드박스에서만 ro):

```
2026-11-23 16:38:48 KST  rc=2  34s  state  research=ro  ... prod=KR/rotate/error ...
2026-11-23 17:08:48 KST  rc=2  48s  state  research=ro  ... prod=KR/rotate/error ...
```

### 3-5. KR 캐시 실측 (스키마·시각·종목수·SHA)

**(a) 150종목 연구 캐시** `research/reports/universe_KR_150_20261120.json`

| 항목 | 값 |
|---|---|
| 스키마(키 18개) | `universe_version, market, label, cutoff_epoch, cutoff_kst, lookback_days, n_requested, n_picked, n_pool, excluded, price_floor, method, source_id, db_identity, symbols, ranks, universe_hash, created_at` |
| as-of | `cutoff_kst 2026-11-20T15:30:00+09:00`, `created_at 2026-11-20T22:24:56+09:00` |
| 규모 | `n_picked 150`, `n_pool 3091`(제외: 가격하한 10·봉부족 55), `market KR`, `source kr_1m.db`, `lookback_days 12`, `price_floor 1000.0` |
| 해시 | `universe_hash 50da33668c026f54` / **순서 반영 SHA-256 `d2a8e578452600673c9de285367c5df8101aaef90a6f2fd076b83a8d2fb94921`** / 정렬 SHA `3279229512b4a013…`(GPT 헬퍼 방식) |
| 선정 근거 예 | `ranks[0] = {000660.KS, turnover 27,290,405,980,000, bars 2,958, last_bar 1795156200}` |

**(b) 운영 60종목 캐시** `scheduled-actions/🔬-자가발전-패턴-연구/state/prod_universe_KR.json`

| 항목 | 값 |
|---|---|
| 스키마 | `{"KR": ["000660.KS", …]}` — **시장키 → 종목 배열**(150 캐시와 형식이 다르다) |
| 종목 수 | 60 (`universe_symbols(…, 60)`) |
| 파일 SHA-256 | `65511dd76bfbf34c8f33f8edeadb3c0fe953b538a9d5725bcd733b5a94e68fc5` |
| 순서 반영 SHA | `234259196b0458b538079a0a06987ea7946ad879269a469a41ba5a8d80389636` |
| 정합 | 11-20 캐시 **상위 60과 순서까지 동일**(True) |

### 3-6. 부수 확인: 동시 writer 위험(같은 파일을 UP·KR이 공유)

`save_universe`의 임시파일 이름이 `universe_KR_150_20261120.tmp`로 **고정**이라, 같은 (market, n) 캐시를 두 프로세스가 동시에 저장하면 서로의 임시파일을 지운다. 격리 실측(24개 동시 writer): 원본 **14/24 실패**(`FileNotFoundError: … .tmp`), 패치본 **0/24 실패**. 이번 장애의 직접 원인은 아니지만 같은 함수의 실재 결함이라 패치에 함께 넣었다(아래 4-2).

---

## 4. P0-1 패치 — 저장 위치만 state/ 로 (선정 규칙 불변)

### 4-1. 설계

1. `production_connected._universe_cache_path(market, n, db_path)` — 캐시 **출력 경로**만 결정한다.
   - `PROD_UNIVERSE_CACHE_DIR`(명시) > `Path(db_path).parent / "universe_cache"`(예약 실행) > 기존 `research/reports/…`(원장 경로가 없는 수동 실행).
2. `RU.load_or_build(..., seed_from=기존경로)` — 새 경로에 캐시가 없을 때 **기존 캐시가 이 함수의 재사용 규칙(같은 시장·컷오프 86400초 이내)을 만족하면 문서를 내용 변경 없이 옮겨 담는다**. 불만족(오래됨·손상·시장 불일치)이면 새로 만든다 → **가짜 성공 없음**.
3. `RU.save_universe` — `tempfile.mkstemp`(프로세스 고유) + `fsync` + `os.replace` 원자 교체, 실패 시 임시파일 정리.
4. `stage_rotate`/`stage_shadow_scan`이 `db_path`를 `universe_symbols`로 넘겨 **rotate와 scan이 같은 캐시**를 쓰게 한다(이전에는 scan이 path 없이 호출돼 같은 잠재 결함이 있었다).

**바뀌지 않은 것**: 유니버스 정의, 시장 필터(UP 제외), 컷오프 규칙(`last_complete_cutoff`), lookback 12일, 가격 하한, 거래대금 순위, 상위 60 절단, `AR.set_universe`·`prod_universe_*.json`·`GR.rotate` 인자.

### 4-2. 패치 파일

- 경로: `research/.p72_work/kr_rotate_state_path.patch` (6,777B, sha256 `d4999868c46a150c…b2c8e65`)
- 적용: `git apply -p1` (이 환경에 `patch` 바이너리가 없어 `git apply` 사용, dry-run·역적용 검증 완료)

| 파일 | 변경 전 SHA-256 | 변경 후 SHA-256 | 헌크 |
|---|---|---|---|
| `research/production_connected.py` | `91d11ad75093a261d550bb7257294d179e4ec213ed692c509f44b9b19bf1de76` | `96e4b90f6ee958f815c8c556686fb54a5256ee6e8f29a3c3225b0f37b383c441` | 4 |
| `research/research_universe.py` | `2676effcbab617fa3cb90da1d0993646bc9c82c978c69ce36ac5ca473d54fbf4` | `359d9e5e4b1f3a49831dcb54cf43d8682d70503019ad67442c994edde37b9998` | 2 (import tempfile 포함) |

핵심 diff(발췌):

```diff
-def universe_symbols(market: str, n: int = 60) -> list[str]:
+def _universe_cache_path(market: str, n: int, db_path=None) -> Path:
+    d = os.environ.get("PROD_UNIVERSE_CACHE_DIR")
+    base = Path(d) if d else ((Path(db_path).parent / "universe_cache") if db_path else None)
+    if base is None:
+        return _legacy_universe_cache_path(market, n)
+    return base / f"universe_{market}_{n}_20261120.json"
+
+def universe_symbols(market: str, n: int = 60, db_path=None) -> list[str]:
-    u = RU.load_or_build(market, 150)
+    cache = _universe_cache_path(market, 150, db_path)
+    legacy = _legacy_universe_cache_path(market, 150)
+    u = RU.load_or_build(market, 150, path=cache,
+                         seed_from=(legacy if cache != legacy else None))
     return list(u["symbols"][:n])
```

```diff
-    tmp = path.with_suffix(".tmp")
-    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
-    os.replace(tmp, path)
+    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix="." + path.stem + ".", suffix=".tmp")
+    tmp = Path(tmp_name)
+    try:
+        with os.fdopen(fd, "w", encoding="utf-8") as f:
+            json.dump(doc, f, ensure_ascii=False, indent=1); f.flush(); os.fsync(f.fileno())
+        os.replace(tmp, path)
+    finally:
+        if tmp.exists():
+            tmp.unlink()
```

### 4-3. 격리검증 결과 — **17/17 PASS** (102.1초)

`research/test_results/verify_p72_20261123.json` (스크립트: `research/.p72_work/verify_kr_isolated.py`)

| ID | 시험 | 결과 | 핵심 실측 |
|---|---|---|---|
| C1 | MANIFEST 6/6 | PASS | 바이트·SHA 전부 일치 |
| C2 | 동봉 12개 시험 | PASS | 12 ran / 12 ok |
| C3 | 기준 빌드(원본 코드·쓰기 가능 reports) | PASS | 150종목, 순서 SHA `7e0137aa…f2e93e`, `universe_hash 489fab41e943825f`, cutoff `1795415400`, 8.2s |
| C4 | **수정 전 Errno 30 재현** | PASS | `errno 30`, 메시지가 `…universe_KR_150_20261120.tmp'`로 끝남(운영과 동일) |
| C5 | 수정 전 실제 권한(chmod 555) | PASS | `errno 13`(EACCES) — 같은 줄에서 실패(경로 문제임을 교차확인) |
| C6 | **수정 후 통과 + 기존 캐시 재사용** | PASS | 6.0s, `state/universe_cache/…json` 생성, **문서가 기준본과 완전 동일**, 상위 60 일치 |
| C7 | **캐시 부재 → state 신규 빌드** | PASS | 순서·SHA·해시·컷오프 **기준과 100% 일치** |
| C8 | 3일 지난 기존 캐시(stale) | PASS | 옮기지 않고 재빌드, cutoff `1795156200 → 1795415400` |
| C9 | 손상(잘린 JSON) 상태 캐시 | PASS | 재빌드로 교체, 손상 문서 반환 없음 |
| C10 | 시장 불일치(US 문서가 KR 경로) | PASS | 재빌드, KR 150·타시장 종목 0 |
| C11 | reports·state 둘 다 읽기전용 | PASS | 조용히 성공하지 않고 **errno 30으로 실패**(fail-closed) |
| C12 | **SIGKILL**(임시파일 fsync 후 replace 직전) | PASS | 자식 rc `-9`, 목적지는 **이전 정상본 그대로**, 반쪽 문서 없음, 남은 고유 임시파일 1개(읽기 경로 무관) |
| C13 | **동시 writer 24개** | PASS | 원본 14/24 실패 vs 패치 0/24, 목적지 JSON 유효, 잔여 tmp 0 |
| C14 | 패치 dry-run·적용·**롤백** | PASS | `git apply --check` 0, 적용 결과=패치본 SHA, 역적용=원본 **바이트 일치** |
| C15 | `stage_rotate` 통합(GR 스텁) | PASS | 수정 전 `Errno 30` / 수정 후 `status ok`, `prod_universe_KR.json` 60종목, `AR.set_universe` 60, `AR_UNIVERSE_FILE` 원복 |
| C16 | prod 60 = 150 상위 60 | PASS | 순서 포함 일치 |
| C17 | GPT 헬퍼 스키마 적합성 | PASS | 150 캐시 형식 수용 / `{market:[…]}` 형식 **거부** / 24h stale 거부 |

### 4-4. 전후 비교에서 반드시 알아야 할 사실 (오해 방지)

- 패치는 **선정을 바꾸지 않는다**. 같은 컷오프·같은 입력이면 원본과 패치본이 같은 150종목·같은 SHA를 낸다(C3 vs C7).
- 다만 오늘 실제 운영에서 처음 성공하는 빌드는 **11-23 15:30 컷오프**로 다시 계산되므로, 지금 `state/prod_universe_KR.json`(11-20 컷오프 기준 60종목)과는 **상위 60 중 56개가 같고 4개가 교체**된다:
  - 신규: `475630.KS`, `108490.KQ`, `271160.KQ`, `034730.KS`
  - 이탈: `003490.KS`, `009830.KS`, `010120.KS`, `128940.KS`
  - 기존 60종목은 모두 새 150 안에 남아 있다. 이는 3일 전 캐시를 오늘 세션 컷오프로 다시 동결하는 **정상 동작**이며, 패치가 만든 변화가 아니다.
- `universe_hash`는 `build_universe`가 만드는 짧은 해시(16자)이고, 내가 비교에 쓴 SHA-256은 **순서 반영**이다. GPT 헬퍼의 `fingerprint()`는 **정렬 후** 해시라 같은 150종목이라도 값이 다르다(`3279229512b4…` vs `d2a8e578…`). 두 값을 같은 것으로 보고하지 말 것.

### 4-5. 운영 적용 절차(승인 시) — 아직 실행하지 않음

```bash
# 0) 백업
cp research/production_connected.py research/.p72_apply_72/backup/  # 등
cp research/research_universe.py   research/.p72_apply_72/backup/
# 1) 적용
cd <WORKSPACE> && git apply -p1 research/.p72_work/kr_rotate_state_path.patch
# 2) (권장) 첫 회차 재빌드 비용 제거 — 지금 유효한 150 캐시를 state 로 프리시드
mkdir -p "scheduled-actions/🔬-자가발전-패턴-연구/state/universe_cache"
cp research/.p72_work/iso/ref/reports/universe_KR_150_20261120.json \
   "scheduled-actions/🔬-자가발전-패턴-연구/state/universe_cache/"
# 3) KR rotate 1회 실측 → 이어서 sync/scan/settle/evaluate 4단계 확인
python3 research/production_connected.py --db "<ledger>" --stage rotate --market KR --budget 16
# 4) 롤백(문제 시)
cd <WORKSPACE> && git apply -p1 -R research/.p72_work/kr_rotate_state_path.patch
```
프리시드를 권하는 이유: 17:08 회차는 유니버스 재빌드 → 저장 실패까지 **22.31초**(GR.rotate 진입 전)를 써서 16초 예산을 넘겼다. 프리시드 없이 패치를 적용하면 첫 KR rotate는 재빌드+저장에 8~22초를 쓰고 `budget_stop`(부분 체크포인트)으로 끝날 수 있다. 그건 오류가 아니고 `next_stage`가 rotate로 유지돼 다음 회차가 이어가지만, 4단계 진행 확인이 한 슬롯 더 걸린다(KR 순환 간격 실측 30~120분).

---

## 5. P0-2 — SQLite 신규 회차 평가 (실측)

`🔬-p1-p2-독립-shadow-전진` 원장(`prospective_shadow.db`, mode=ro) 확인:

| round_at | evaluated_at | rows | candidates | signals | note |
|---|---|---|---|---|---|
| 16:35 | 16:41:49 | 49 | 0 | 0 | `no_eligible_signal` |
| 16:45 | 16:47:49 | 54 | 0 | 0 | 〃 |
| 16:50 | 16:53:07 | 51 | 0 | 0 | 〃 |
| 16:55 | 16:57:36 | 48 | 0 | 0 | 〃 |
| 17:00 | 17:07:39 | 43 | 0 | 0 | 〃 |
| 17:05 | 17:12:26 | 54 | 0 | 0 | 〃 |
| 17:10 | 17:17:44 | 44 | 0 | 0 | 〃 |
| 17:15 | 17:24:02 | 55 | 0 | 0 | 〃 |
| 17:20 | 17:27:41 | 55 | 0 | 0 | 〃 |
| 17:25 | 17:32:42 | 51 | 0 | 0 | 〃 |
| 17:30 | 17:37:33 | 38 | 0 | 0 | 〃 |
| 17:35 | 17:42:29 | 49 | 0 | 0 | 〃 |
| 17:45 | 17:47:28 | 49 | 0 | 0 | 〃 |
| 17:50 | 17:52:44 | 54 | 0 | 0 | 〃 |

- **16:41 적용 이후 신규 회차 14개가 모두 `evaluated_at`을 남기며 평가됐다**(rows 38~54, `blocking_reason=None`, `round_at`당 1행). 첫 회차는 16:41:49에 평가된 16:35 회차다.
- `round_already_evaluated`는 **같은 회차의 두 번째 tick**에만 붙는다(16:42:19·17:02:23 두 건, `latest_bar_age_min` 5~6분). 신규 회차 평가와 분리해 확인했다.
- 다만 **후보·신호는 0**이고 `rejections` 테이블은 전체 0행이다. 즉 "새 회차에서 데이터 읽기 → 봉/영수증 → 게이트까지 정상 통과"는 증명됐지만, **신호가 발생해 평가/거부가 실제로 찍히는 경로**는 마지막 신호(11-22 23:05) 이후 관측되지 않았다. GPT 기준의 "신규 회차 인과성 게이트·평가 로그"는 **부분 증명**으로 표기해야 한다.
- 데이터 신선도는 reader 오류와 분리해 기록: `latest_bar_age_min` 1.3~6.9분(정상), `missing_bar_universe` 16~33종목/회, deep 검사 `behind 179/302`, `lag_p50 420s`, `lag_max 620,940s`(`KRW-ZIL`). reader 오류 0건 → **지연·누락은 수집 쪽 문제**로 분류(오후 들어 179종목이 처짐).

---

## 6. P1-3 — LIVE 실행 환경 스모크 (예약과 같은 env)

| 시험 | 명령/환경 | 결과 |
|---|---|---|
| 시스템 python3 | `python3 -c "import lightgbm"` | `ModuleNotFoundError: No module named 'lightgbm'` |
| venv, LD 없이 | `.venv_research/bin/python -c "import lightgbm"` | `OSError: libgomp.so.1: cannot open shared object file` |
| **venv + LD** | `LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib .venv_research/bin/python -c "import lightgbm,numpy"` | **OK** lightgbm 4.7.0 / numpy 2.5.5 |
| 모듈 import | 격리 사본에서 `p70_track_b_live_fast` import | OK (`OUT70` = 샌드박스) |
| 모델 적재·예측 | `_model()` + `M68._predict_rows()` | UP 34모델/31특징, KR 33, US 32 — `expnet/mae` 4기간 출력 OK |
| **1 tick 실행** | `--ticks 1 --markets KR --backfill 2` | **성공**: bootstrap 3.87s(150종목×3,853봉), tick **6.17s**, `pred=0`, 오류 0 |

- 실행은 `research/.p72_work/iso/`(모듈 사본 + `state70/`, 모델은 `.p69_track_b` 심볼릭 링크 읽기)에서만 했다. **운영 `research/.p70_track_b/`·원장 쓰기 0.**
- 이 회차는 `pred=0`이라 GPT가 요구한 "예측 행 수 vs 유일한 거래 기회 수" 분리는 이번에 검증할 표본이 없었다(후보 0). 상시 등록 전에 5분 슬롯에서 후보가 있는 회차를 최소 1회 이상 잡아 확인해야 한다.

---

## 7. GEN3 12회 추적 — 게시 스냅숏 재생 + 실시간

### 7-1. 재생(공개 저장소 `data/status.json` 30개 커밋, 각 시점을 `now`로 두고 같은 규칙 적용)

12개 서로 다른 `run_id`(16:55:06 → 17:50:22), 간격 189~438초(모두 ≤900초):

| run_id | scanned/universe | ratio | seed | truncated | candle lag(s) |
|---|---|---|---|---|---|
| 16:55:06 | 292/302 | .9669 | true | false | 309 |
| 17:00:06 | 291/302 | .9636 | true | false | 309 |
| 17:05:08 | 289/302 | .9570 | true | false | 310 |
| 17:10:02 | 287/302 | .9503 | true | false | 304 |
| 17:17:20 | 287/302 | .9503 | true | false | 442 |
| 17:21:06 | 286/302 | .9470 | true | false | 687 |
| 17:27:14 | 286/302 | .9470 | true | false | **1053** |
| 17:30:23 | 286/302 | .9470 | true | false | **1235** |
| 17:35:09 | 284/302 | .9404 | true | false | **1512** |
| 17:40:02 | 281/302 | .9305 | true | false | **1804** |
| 17:45:02 | 281/302 | .9305 | true | false | **2105** |
| 17:50:22 | 279/302 | .9238 | true | false | 324 |

| 판정 | 결과 |
|---|---|
| 기본 게이트(수집봉 900s) | **FAIL** 7/12 — 실패 5건 전부 `collector_candle_stale_or_future` |
| 게이트 1800s | FAIL 10/12 |
| **핵심 조건(시드 true·비절단·스캔≥90%)** | **12/12 PASS** (최소 0.9238) |

### 7-2. 게이트 캘리브레이션 결함 (이번 창의 중요한 발견)

- 실측: `upbit_1m.db`와 `upbit_1m.replica.db`의 마지막 봉은 **17:50 KST**(조회 17:52, 약 2분 지연) → **수집기·복제본은 신선**하다.
- 그런데 공개 `status.json`의 `candle_to`는 **17:10**이었다. 원인: `export_dashboard_json._bars_count()`가 봉 수를 **30분 캐시**(`candle_bars_cache.json`)한다. 캐시 파일 실측: `upbit_1m.replica` 항목이 `at=2156초 전`, `last=17:10` → **게시값이 30분 전 측정치**.
- 즉 `status.json`의 `candle_to`는 최대 30분 지연될 수 있고, 5분 수집 주기만으로도 정상 지연은 **약 300초**다. 기본 게이트 900초는 **정상 동작을 실패로 표시**한다.
- 권고: 게이트는 ①`upbit_1m` 실 DB의 `max(ts_utc)`로 직접 판정(권장) 또는 ②`status.json`을 쓸 경우 `max_candle_age_s ≥ 2100`으로 두고 `candle_to`는 참고값으로만 취급. 이 이슈는 GEN3 자체의 실패가 아니다.
- 별개 관찰: 창 안에서 스캔률이 **0.9669 → 0.9238**로 4.3%p 하락(292→279종목). 90% 문턱까지 여유가 2.4%p뿐이고 `missing_bar_universe`가 회당 16~33종목 — 수집 커버리지가 계속 처지면 GEN3 판정이 실제로 흔들릴 수 있다.

---

## 8. GPT 반환자료(4항) 대응표

| 요구 | 제출 위치 |
|---|---|
| `universe_symbols`, `stage_rotate` 원문 + `RU.load_or_build` 서명/출력 경로 처리 | §3-1 (원문·줄번호) |
| KR 캐시 스키마·생성시각·종목수·해시 | §3-5 (150 캐시 + 60 캐시, 순서 SHA 포함) |
| 정확한 traceback + 당시 샌드박스 권한 | §3-2, §3-4 (prod_runs 원문 + heartbeat `research=ro`) |
| 수정 patch/diff 및 전후 SHA | §4-2 (patch 경로·sha·파일별 전후 SHA·핵심 diff) |
| 신규 KR rotate→evaluate 실실행, SQLite 신규 회차, GEN3 12회 JSON | KR 운영 실행은 **미적용(승인 대기)** — §4-5 절차만 제출. SQLite §5, GEN3 §7 (재생 원본 `p72_gen3_replay.json`, 실시간 이력 `p72_gen3_12runs.json`) |

### 산출물

| 파일 | 내용 |
|---|---|
| `research/reports/gpt_72nd_p0_diag_and_patch_20261123.md` | 이 보고서 |
| `research/evaluation_summaries/gpt_72nd_p0_diag_and_patch_20261123.json` | 백데이터(아래 항목 전부) |
| `research/test_results/verify_p72_20261123.json` | 독립검증 17/17 + 기준 지문 + 150종목 전체 |
| `research/.p72_work/kr_rotate_state_path.patch` | 적용할 최소 패치 |
| `research/.p72_work/orig/` · `patched/` | 원본·패치본 사본 및 `SHA256_before.txt` |
| `research/.p72_work/p72_gen3_12runs.json` · `p72_preflight_result.json` | 실시간 GEN3 누적 이력·preflight 출력 |
| `research/.p72_work/p72_gen3_replay.json` | 게시 스냅숏 30개 재생 결과(12회 창 포함) |
| `research/.p72_work/iso/` | 격리 샌드박스(각 케이스 입출력) |

---

## 9. 경계 준수 확인

| 대상 | 상태 |
|---|---|
| `research/production_connected.py` | **무변경** (`91d11ad7…de76` 유지) |
| `research/research_universe.py` | **무변경** (`2676effc…bf4` 유지) |
| `scheduled-actions/🔬-자가발전-패턴-연구/*`(action.md·check.sh·state) | **무변경** (읽기만) |
| `knowledge.db` | **무변경** (`prod_runs`·`prod_state` 쓰기 0, mode=ro 조회만. 파일 mtime 17:38 유지 — 다만 read-only WAL 연결이 `-shm`을 갱신하며 이는 데이터 변경이 아니다) |
| 동결 전략 `P1/P2`, 실거래, 자동주문 | **무변경** |
| 새 예약 등록 | **없음** |

**완료 알림**: 텔레그램 `[제72차 KR패치·진단 완료]` 1회 발송(17:57:33 KST). 중복 가드(`research/.p72_work/telegram_sent.json`) 재실행 시 `skip: already sent` 확인.

---

## 10. 남은 미확인 / 승인이 필요한 것

1. **KR 운영 정상화 미확인** — 패치가 운영에 적용되지 않았다. 승인 시 §4-5 절차로 적용하고 `rotate`(Errno 30 없음) → `shadow_sync` → `shadow_scan` → `shadow_settle` → `shadow_evaluate` 5단계를 KR 슬롯(실측 30~120분 간격)에 걸쳐 실측해야 한다.
2. **GEN3 12회 실시간(비재생) 확인** — 이번 창 실시간 샘플은 3개(17:40·17:45 실패, 17:55 통과). 재생 근거는 "게시된 30개 스냅숏"이며 실시간 감시와 구분해 표기해야 한다. 게이트 조정 없이는 재생에서도 `collector_candle_stale_or_future`가 계속 섞인다.
3. **SQLite 신호 발생 회차** — 신규 회차 평가는 확인했으나 후보/신호·거부 로그는 0. 신호가 나는 회차가 필요하다.
4. **LIVE 상시 등록 판단** — 환경(venv+LD)은 검증됐으나, 후보가 있는 회차의 예측 행 수·거래 기회 수 분리와 비용 차감은 아직 표본이 없다. 예약 등록은 승인 사항.
