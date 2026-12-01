# 환경·연구엔진 확장성 정밀조사 (12항목) — 2026-11-24

- 조사 시각: 2026-11-24 09:15~10:30 KST (Asia/Seoul) / 지시 #15919 12개 항목 전부 실측
- 조사 범위: 읽기 전용 환경 확인 + `research/.env_probe` **격리 설치·실행 시험**
- 무변경 원칙: 운영 코드·데이터·예약·DB·전략 원본 **일절 수정 없음**. 운영 1분봉 DB는 `mode=ro`로만 읽었고, 쓰기 시험은 전부 격리 사본에서 수행.
- 증빙 백데이터: `research/evaluation_summaries/env_research_engine_audit_20261124.json` (패키지 전체 목록·벤치 수치·시험 원문)

---

## 0. 4단 구분 요약

### ① 확인된 사실 (명령으로 실측)
1. **CPU 2 vCPU**(Xeon Platinum 8488C, AVX-512 포함), **RAM 2.51 GB(여유 1.25~1.38 GB, 스왑 0)**, 단일 프로세스 **힙 상한 2 GB**(RLIMIT_DATA), **프로세스당 CPU 시간 300초** 하드리밋.
2. **<WORKSPACE>만 쓰기 가능한 영속 볼륨**(virtiofs, 34 GB 사용 중). `/usr/local`·`/etc`·`<WORKSPACE>/memory`는 **읽기전용** → 시스템 경로 설치는 원천 불가. `pip install`은 자동으로 user-site(`<WORKSPACE>/.local`)에 떨어진다.
3. **단일 파일 512 MiB 상한** 실측(`EFBIG`, 536,870,912 bytes에서 정확히 절단). dd도 512 MiB에서 잘림.
4. **컴파일러·타 언어 런타임 전무**(gcc/g++/make/cmake/node/go/rustc/java/R 없음 = **Python 3.12.16 단일**). `setuptools`·`pkg_resources`·`wheel`도 없다.
5. **`/tmp`가 128 MB tmpfs** → 기본 상태의 `pip install`은 대용량 wheel에서 `No space left on device`로 실패. `TMPDIR`을 <WORKSPACE>로 지정하면 통과.
6. **PyPI 접근 정상**(JSON 0.11 s, 다운로드 221 MB/s). Julia 배포 CDN·DuckDB 확장 서버도 정상.
7. **백그라운드 프로세스는 살아남지 못한다.** `setsid nohup`으로 띄운 프로세스는 **호출이 끝나는 순간 함께 소멸**(호출마다 PID 네임스페이스가 새로 만들어짐).
8. **예약 `check.sh`는 60초 상한** — 수집 액션 하트비트 1,269회 실측: p50 47 s / p90 52 s / **최대 정확히 60 s / 60 s 초과 0회**.
9. **AI `shell` 도구는 기본 60초·최대 300초** — 420초를 지정해도 300으로 잘려 300초에 종료됨을 실측.
10. **크레딧 소진 구간에 예약 자체가 멈춘다** — 오늘 00:54:28 → 04:04:37 KST(3시간 10분) 수집 하트비트 공백, 30분 액션 00:38:36 → 04:08:24 KST(3시간 30분) 공백. 구간 내 로그 행이 **아예 없음**(= `check.sh`가 실행조차 되지 않음).
11. **체크포인트 분할·재개는 이미 작동 중** — `rotation_runs` 324행, `checkpoint_status` ok 124 / partial 130 / error 3, `resume_of` 실제 재개 11건, `deferred_steps` 예: `[6,8]`.

### ② 실행 시험 결과 (격리 환경에서 실제로 돌린 것)
운영 1분봉 **203.6만 행 / 338 MB**를 원천으로 동일 조건 비교(2 vCPU, 단일 프로세스):

| 작업 | 엔진 | 시간 | 비고 |
|---|---|---|---|
| 시장·일자 groupby (전체) | sqlite3 네이티브 SQL | **4.755 s** | 기준선 |
| 〃 | **duckdb**(parquet) | **0.117 s** | **약 40배 빠름** |
| 〃 | pandas(parquet) | 0.822 s | 읽기 0.60 + groupby 0.22 |
| 〃 | polars(lazy parquet) | 1.227 s | |
| 60봉 이동평균·최고가 (3종목) | duckdb | 0.098 s | |
| 〃 | polars | 0.284 s | |
| 운영 DB 직접 조회 | duckdb `sqlite_scanner` | 1.223 s | **변환 없이 원본 SQLite를 직접 읽음**(확장 설치 0.53 s, 네트워크 성공) |
| SQLite→Parquet 변환 | pyarrow+zstd | 12.07 s | 338 MB → **51.5 MB(15.2%)** |
| 이동평균 21,741행 | numba JIT | 0.0007 s | 컴파일 1.41 s, polars 대비 3.8배, 오차 0 |
| 온라인 학습 21,740행 | river | 0.21 s | 정확도 0.564 |
| LightGBM 100라운드 | lightgbm | 0.39 s | 17,392행 학습 / 4,349행 예측 0.005 s |
| 베이지안 탐색 | optuna TPE 100 trial | 0.15 s | 3변수 이차식 최적해 0.0526 vs 랜덤 1.0968 |
| 유전 프로그래밍 | gplearn | 0.82 s | 200×3에서 `X1 + X0²` 정확히 복원 |

### ③ 기술적 한계 (구조적으로 막히는 것)
1. **백그라운드 상주 불가** → 장시간 학습은 "한 번에 60초(예약) 또는 300초(shell) 안의 조각"으로만 가능. 상시 워커를 둘 수 없다.
2. **프로세스당 CPU 300초 하드리밋** → 2코어를 다 쓰면 **벽시계 150초**에 SIGKILL. 타임아웃보다 먼저 죽는 진짜 상한.
3. **힙 2 GB / 가용 RAM 1.3 GB** → PySR(Julia) 계열은 실행 불가로 실측됨(아래 4항).
4. **단일 파일 512 MiB** → DB·parquet·체크포인트 모두 이 선을 넘으면 즉시 실패. 파티션 분할 필수.
5. **컴파일러 부재** → sdist(소스 배포)만 있는 패키지는 설치 불가. **wheel이 없는 패키지는 사실상 사용 불가**.
6. **`setuptools` 부재** → `pkg_resources`를 쓰는 구식 패키지(featuretools, woodwork 등)가 import 단계에서 실패.
7. **`libgomp.so.1` 부재** → LightGBM wheel이 import 즉시 OSError. (해결법 실측 확보 — 3항 참조)

### ④ 확인 불가 사항
1. **플랫폼 크레딧 미터의 실제 차감 단위·집계 시점** — 샌드박스에서 계정 API·사용량 로그 접근 경로가 없다. (10항)
2. **AI 추론 1회 / Python 실행 1회의 정확한 과금량** — 계측 지점이 노출되지 않는다.
3. **컨테이너 재시작·앱 업데이트 시 `<WORKSPACE>` 유지 여부** — 재시작을 직접 유발할 수 없다(간접 증거만: 11-16 데이터가 그대로 남아 있음).
4. **예약 실행이 띄운 자식 프로세스의 실행 후 생존** — 예약 정의를 바꾸지 않는 조건이라 시험 불가.
5. **subagent 전용 shell 타임아웃** — 동일 하네스로 60/300초로 추정하나 별도 실측은 없음.
6. **xgboost·catboost·pyqlib·nautilus_trader·tsfresh의 실제 학습·백테스트 성능** — wheel/의존성까지만 확인.

---

## 1. pip 설치 권한 및 PyPI 접근

**확인된 사실**
- `python3 -m pip --version` → **pip 25.0.1** (Python 3.12.16). `ensurepip`·`venv` 모두 사용 가능.
- 시스템 site-packages `/usr/local/lib/python3.12/site-packages` → **읽기전용**(`errno 30`, 쓰기 시험 실패). `/usr/local/bin`도 동일.
- `ENABLE_USER_SITE=True`, `HOME=<WORKSPACE>` → user-site는 `<WORKSPACE>/.local/lib/python3.12/site-packages`(쓰기 가능, 현재 506 MB).
- `EXTERNALLY-MANAGED` 마커 없음 → `--break-system-packages` 불필요.
- 프록시: `PICKLE_FORWARD_PROXY`(127.0.0.1:46627)가 환경에 있고 pip는 전용 설정 없이 동작. `PIP_NO_CACHE_DIR=1`.

**실행 시험**
- `pip index versions polars` 정상, `https://pypi.org/pypi/polars/json` 200 · **0.11 s**.
- 일반 `pip install --force-reinstall gplearn`(시스템 대상) → **자동으로 user-site에 설치됨**(pip이 "normal site-packages is not writeable" 상황에서 user로 폴백). 설치 위치 확인 후 즉시 제거해 환경 원상복구.
- `TMPDIR` 미지정 상태의 `pip install --dry-run`이 대용량 wheel 단계에서 **`[Errno 28] No space left on device`**로 실패 → `/tmp` 128 MB가 원인. `TMPDIR=<WORKSPACE>/...` 지정 시 정상 통과.

**기술적 한계**
- 시스템 전역 설치는 **불가능**(파일시스템 수준 RO). 따라서 모든 패키지는 `<WORKSPACE>`(=영속 볼륨)에만 설치되고, 이는 결과적으로 12항의 답(영구 보존)과 같아진다.
- `/tmp`가 128 MB이므로 **pip·sqlite·tar 등 임시파일을 쓰는 모든 도구에 `TMPDIR`/`SQLITE_TMPDIR` 지정이 필수**. 운영 스크립트도 같은 제약을 받는다.

**확인 불가**
- 사내 프록시 정책상 차단되는 도메인 목록(전수 확인 안 함). 시험한 PyPI·Julia CDN·DuckDB 확장서버는 모두 통과.

---

## 2. 현재 설치된 Python 패키지 전체

**확인된 사실** — `importlib.metadata` 기준 **64개**, 2개 경로에 분산.

- 시스템(`/usr/local`, 21개): numpy 2.5.4, matplotlib 3.11.2, requests 2.34.2, lxml 6.1.3, pillow 13.0.0, openpyxl 3.1.5, python-docx/pptx, pymupdf 2.1, reportlab 5.1, onnxruntime 1.31.1, opencv-python-headless 5.0.0.93, protobuf, websockets 17.4, yfinance 1.8.0, curl_cffi, cryptography, …
- user-site(`<WORKSPACE>/.local`, 43개): **polars 2.1.0(+polars-runtime-32)**, **pandas 3.1.1**, scipy 1.18.1, scikit-learn 1.9.1, joblib, psutil, tabulate, xlrd/xlsxwriter, pypdf, korean_lunar_calendar, tzdata …
- 없는 주요 계열: duckdb, pyarrow, optuna, lightgbm, xgboost, catboost, tsfresh, featuretools, river, numba, statsmodels, torch, transformers.
- 표준 라이브러리: `sqlite3`, `ssl`, `zlib`, `bz2`, `lzma`, `ctypes`, `multiprocessing`, `venv`, `ensurepip` 정상. **`setuptools`/`pkg_resources`/`wheel`/`tkinter` 없음**.
- 셸 도구: `tar`, `dd`, `timeout`, `setsid`, `nohup`, `nice`, `ionice`, `taskset` 있음. **`ps`, `awk`, `free`, `which` 없음** → 프로세스 확인은 `/proc` 직접 조회로 해야 한다.

**전체 목록**은 백데이터 JSON `packages.installed_all`(64건, 이름·버전)에 그대로 담았다.

**기술적 한계** — `pandas 3.1.1`·`numpy 2.5.4`는 매우 최신이라 일부 라이브러리(예: statsmodels 구버전 핀, featuretools의 `pkg_resources`)가 이 조합에서 깨진다. 엔진 도입 시 **pandas 3.x 호환 여부를 개별 확인**해야 한다.

---

## 3. 지정 15종 패키지 — wheel·설치·실행

**확인된 사실 (사전 컴파일 wheel 존재 여부, cp312/manylinux 기준)**

| 패키지 | wheel | 크기 | 상태 | 실행 |
|---|---|---|---|---|
| polars 2.1.0 | `py3-none-any` | 0.9 MB | **기설치(정상)** | ✅ |
| duckdb 2.0.1 | `cp312-abi3-manylinux_2_27` | 24.9 MB | 격리 설치 | ✅ |
| pyarrow 26.0.1 | `cp312-cp312-manylinux_2_28` | 55.0 MB | 격리 설치 | ✅ |
| optuna 5.1.0 | `py3-none-any` | 0.44 MB | 격리 설치(의존 sqlalchemy 4.7 MB 등) | ✅ |
| lightgbm 4.7.0 | `py3-none-manylinux_2_27` | 3.5 MB | 격리 설치 | ⚠️ libgomp 보정 후 ✅ |
| xgboost 3.4.1 | `py3-none-manylinux_2_28` | 57.6 MB | 미설치 | 미시험 |
| catboost 1.2.10 | `cp312-cp312-manylinux2014` | 97.1 MB | 미설치 | 미시험 |
| tsfresh 0.21.2 | `py2.py3-none-any` | 0.10 MB | 부분 설치 | ❌ statsmodels 부재 |
| featuretools 1.31.0 | `py3-none-any` | 0.59 MB | 설치 | ❌ pkg_resources 부재 |
| river 0.27.0 | `cp311-abi3-manylinux_2_28` | 2.8 MB | 격리 설치 | ✅ |
| autogluon 1.6.3 | 메타 `py3-none-any` | 0.005 MB | 미설치 | 부분만 현실적 |
| qlib | PyPI의 `qlib`은 **무관한 2018년 패키지**(0.0.2.dev20) | — | — | 실제는 **`pyqlib` 0.9.7**(cp312 manylinux2014, 1.4 MB) |
| nautilustrader | **PyPI 404** | — | — | 실제 패키지명 **`nautilus_trader` 1.231.0**(cp312 manylinux_2_35, **189 MB**) |
| numba 0.68.1 (+llvmlite 0.50.0) | `cp312-cp312-manylinux_2_27` | 3.9 + 59.7 MB | 격리 설치 | ✅ |
| gplearn 0.4.3 | `py3-none-any` | 0.04 MB | 격리 설치 | ✅ |
| PySR 2.7.3 | `py3-none-any` | 0.16 MB | 부분 | ❌(4항) |

**실행 시험**
- 설치한 8종 모두 **import + 실제 연산 성공**(수치는 0항 표). `PYTHONPATH=<WORKSPACE>/research/.env_probe/pkgs` 방식으로 시스템을 건드리지 않고 사용.
- **LightGBM 장애·복구 실측**: `import lightgbm` → `OSError: libgomp.so.1: cannot open shared object file`. 원인은 OpenMP 런타임 부재.
  → `scikit_learn.libs/libgomp-e985bcbb.so.1.0.0`(scikit-learn wheel이 동봉한 정품 libgomp)을 `libgomp.so.1`로 복사하고 `LD_LIBRARY_PATH` 지정 → **정상 동작**(100라운드 0.39 s). 기존 `.venv_research/lib/libgomp.so.1`에 같은 우회가 이미 있었지만 `LD_LIBRARY_PATH`가 없어 실패하던 상태였다.
- **의존성 해석 결과**: 경량 스택(polars·duckdb·pyarrow·optuna·lightgbm·river·gplearn·tsfresh·featuretools·numba·pysr)을 한 번에 해석하면 **38개 패키지·183.6 MB**(최대: llvmlite 59.7, pyarrow 55.0, duckdb 24.9, statsmodels 12.0). 충돌 없이 해석된다.
- **duckdb `sqlite_scanner`**: `INSTALL sqlite; LOAD sqlite;`가 네트워크로 성공(0.53 s) → 운영 DB를 **복사 없이 read-only attach**해 직접 집계(1.22 s). 연구 파이프라인에 즉시 쓸 수 있는 가장 큰 실익.

**기술적 한계**
- xgboost는 Linux에서 **nvidia-nccl-cu13(206.6 MB)**를 조건부 의존성으로 끌어온다. GPU가 없어 무용지물이므로 `--no-deps` 후 수동 설치가 합리적.
- autogluon은 메타패키지가 timeseries/multimodal을 통해 **torch 539 MB + transformers**를 요구 → 전체 설치는 비현실적. `autogluon.tabular`/`core` 축소 구성만 검토 가치.
- nautilus_trader는 189 MB 단일 wheel + `manylinux_2_35`(glibc 2.41이라 호환은 됨). 백테스트 전용으로는 무겁다.
- `pip install --target`으로 **전체 의존성을 한 번에** 받는 방식은 간헐적으로 장시간 정지했다(3회, 150~290 s 초과). **`--no-deps`로 하나씩 명시 설치**가 안정적이다(단일 소형 패키지 2 s).
- tsfresh는 statsmodels 설치가 같은 정지에 걸려 미완. featuretools는 setuptools 부재로 import 불가 → `pip install setuptools`(user-site)로 해결 가능하나 이번엔 미적용.

**확인 불가** — xgboost/catboost/pyqlib/nautilus_trader/tsfresh의 실제 학습·백테스트 성능과 정확도.

---

## 4. PySR의 Julia 런타임 자동 설치

**확인된 사실**
- Julia 배포 CDN 접근 정상: `julia-1.11.7-linux-x86_64.tar.gz` **286.2 MB** HEAD 200, 실제 다운로드 **1.3 s(221 MB/s)**.
- 압축 해제 **131 s**, 풀린 크기 **996 MB**(virtiofs에서 gzip 단일 스레드).
- `julia-1.11.7/bin/julia` **정상 실행**(VERSION 1.11.7, 2 s). `JULIA_DEPOT_PATH`를 <WORKSPACE>로 두면 영속.
- Julia 할당 시험: 200 MB ✅ / 500 MB ✅ / 900 MB ✅ / **1,200 MB ❌**.
- `Pkg.add("SymbolicRegression")` → 레지스트리·패키지 다운로드 성공(depot 238 MB), **프리컴파일이 270 s 안에 끝나지 않음**.
- `using SymbolicRegression` 단독 → **110 s 후 `std::bad_alloc` abort**. 실제 탐색 실행도 **251 s에 `std::bad_alloc`**.
- juliacall 자체 자동 설치(`import juliacall`)는 **290 s 1회 호출로 미완료**. 중단 뒤 남은 것을 보면 **Julia 1.13.4를 `TMPDIR` 안에 풀다가** 끝난 상태였고(부분 트리), 재호출로 이어받지 못했다.

**실행 시험 결론**
- **PySR 경로는 이 환경에서 실행 불가.** 막는 것은 네트워크·디스크·권한이 아니라 **메모리**(힙 2 GB 상한, 가용 1.3 GB)와 **1회 300초/프로세스 CPU 300초**다.
- 부분적으로 가능한 우회는 "Julia를 미리 풀어두고(131 s) 상주 depot을 두는 것"까지이고, SymbolicRegression.jl의 프리컴파일·탐색은 메모리에서 죽는다.

**기술적 한계**
- `pysr 2.7.3`은 `juliacall<0.9.37`을 요구하는데 최신 juliacall은 0.9.37 → **핀 충돌**(명시 버전 설치 필요).

**확인 불가** — 메모리를 더 준 호스트에서의 PySR 성능(이 환경 기준으로만 불가).

**대안(같은 목적: 수식·변수 자동 발견)** — gplearn이 **동일 목적을 0.82 s에 수행**(`X1 + X0²` 복원 성공). PySR의 정밀도는 못 미치지만 2 vCPU·1.3 GB에서 **유일하게 실용적인 기호회귀 경로**다.

---

## 5. CPU·RAM·저장장치·파일 크기 실제 제한

**확인된 사실**

| 항목 | 실측값 | 근거 |
|---|---|---|
| vCPU | **2** (Xeon Platinum 8488C @2.4 GHz, 2 cores/2 siblings, avx512f·avx512_bf16·vaes) | `nproc`, `/proc/cpuinfo` |
| RAM | **2,570,700 kB (2.51 GB)**, 관측 여유 1.25~1.38 GB, **스왑 0** | `/proc/meminfo` |
| cgroup | `/sys/fs/cgroup` 비어 있음 → **메모리 한도는 rlimit으로만** | `mount`, `/proc/self/cgroup` |
| 힙 상한 | **2,147,483,648 bytes (2 GB)** — numpy 50 MB 블록 **1,900 MB**에서 MemoryError | `resource.getrlimit(RLIMIT_DATA)` + 할당 시험 |
| CPU 시간 | **300 s(soft=hard)** 프로세스당 | `RLIMIT_CPU` |
| 프로세스 수 | 256 | `RLIMIT_NPROC` |
| 파일 핸들 | 1024(soft)/4096(hard) | `RLIMIT_NOFILE` |
| **단일 파일** | **536,870,912 bytes = 512 MiB** | 파이썬 `errno 27 EFBIG`, dd 512 MiB 절단 |
| 저장장치 | `<WORKSPACE>` virtiofs **34 GB 사용 중**(statfs 값은 9.2 EB로 허위) | `du`, `statfs` |
| `/usr` overlay | 2.0 GB (여유 1.7 GB, **RO 마운트**) | `df`, 쓰기 시험 |
| `/tmp` | **tmpfs 128 MB** | `df`, mount |
| `/dev/shm` | 64 MB | `df` |
| 쓰기 속도 | 436 MB/s | `dd` |

**실행 시험**
- 2 프로세스 동시 CPU 작업: 단독 0.627 s → 동시 0.706 s (**효율 1.78배**).
- 4 프로세스: 1.291 s (**효율 1.94배**) → **2 vCPU를 넘는 병렬화는 이득이 없다**(오히려 메모리 압박).

**기술적 한계**
- **가용 RAM이 1.3 GB뿐**이라 pandas 전체 로딩(2 M행, 516~622 MB RSS)만으로도 여유가 급감한다. 5 M행 이상 전량 로딩은 위험 → **parquet 파티션 + 스트리밍 집계**가 강제된다.
- **단일 파일 512 MiB**는 실행 중인 원장·로드맵의 실질 상한(현재 KR DB 512 MB 한도 이슈와 동일 선).

**확인 불가** — 호스트 디스크의 실제 잔여량(게스트에서 신뢰할 수 있는 값이 없다). 34 GB 사용 중이며 수 TB 여유로 보이나 확정 불가.

---

## 6. 60초 제한의 정확한 적용 범위

**확인된 사실**

| 실행 주체 | 상한 | 근거 |
|---|---|---|
| 예약 액션 `check.sh` | **60 s** | 수집 하트비트 1,269회: p50 47 s, p90 52 s, **max 정확히 60 s, 60 s 초과 0회, 60 s 도달 3회**. `check.sh` 주석에도 "60초 셸 상한" |
| AI `shell` 도구 | **기본 60 s / 최대 300 s** | 290 s 지정 호출이 290 s에 종료, **420 s 지정은 300으로 클램프되어 300 s에 종료** |
| 예약이 여는 AI 턴 | 60 s 제한 없음(모델 턴) | 로그상 정상 |
| 프로세스 자체 | **CPU 시간 300 s**(벽시계 아님) | `RLIMIT_CPU` |

**실행 시험**
- 같은 연구 작업을 26~50 s 예산으로 쪼개는 기존 설계(`ROT_TIMEOUT=26`, 평가 우선 회차 50 s)와 하트비트 분포가 **정확히 일치**한다. 즉 60 s는 문서상 수치가 아니라 **실제로 지켜지고 있는 상한**이다.
- 300 s 클램프는 `timeout_s=420` 호출이 300 s에 `shell_timeout`으로 끝난 것으로 확인.

**기술적 한계**
- 2 vCPU에서 CPU 300 s는 **2코어 전부 사용 시 벽시계 150초**. 타임아웃 300 s보다 먼저 프로세스가 죽을 수 있다(긴 학습 시 반드시 코어 1~2개로 제한하고 체크포인트 필수).
- 예약 60 s 안에서는 **duckdb급 0.1~1.2 s 집계**는 여유, pandas 전량 로딩(수 초~수십 초)은 위험.

---

## 7. 백그라운드 프로세스의 장시간 독립 실행

**확인된 사실**
- `setsid nohup python3 … &`로 1초 간격 로그를 쓰는 프로세스를 2회 띄웠다.
  - 1회: 시작 후 4줄 기록 → 호출 종료 직후 정지.
  - 2회: 다음 호출까지 8초가 지났지만 로그는 **i=1에서 멈춘 채 증가 없음**.
- 각 `shell` 호출은 **독립 PID 네임스페이스**를 쓴다(호출마다 프로세스 번호가 2, 8, 9처럼 새로 시작). 호출이 끝나면 네임스페이스째 소멸한다.
- `/proc` 조회 결과, 이전 호출의 프로세스는 **어디에도 남아 있지 않다**.

**기술적 한계**
- **daemon·nohup·setsid·`&` 모두 무효.** 장시간 작업은 ① 예약 60 s 조각의 연쇄, ② AI shell 300 s 조각, ③ 체크포인트 재개 — 이 셋 중 하나로만 가능하다.
- 유일한 "상시" 실행 주체는 **플랫폼 스케줄러**이며, 그 스케줄러가 멈추면(8항) 아무것도 돌지 않는다.

**확인 불가** — 예약이 띄운 자식이 실행 종료 후 사는지(예약 정의 무변경 조건이라 시험 불가). 구조상 60 s 안에 회수된다고 보는 것이 합리적이다.

---

## 8. 크레딧 소진·세션 종료 후 독립 프로그램 지속 여부

**확인된 사실 (오늘 2026-11-24 실제 로그)**

| 액션 | 마지막 정상 | 재개 | 공백 |
|---|---|---|---|
| 업비트 수집(5분) | **00:54:28 KST** | **04:04:37 KST** | **3시간 10분** |
| 자가발전(30분) | **00:38:36 KST** | **04:08:24 KST** | **3시간 30분** |

- 공백 구간에 하트비트 **행 자체가 없다** → `check.sh`가 실행되지 않았다(= 플랫폼 스케줄러 단계에서 멈춤). 오류 행도 없다.
- 같은 유형의 공백이 반복 관측된다: `2026-11-23 02:08→04:08`(2.0 h), `2026-11-21 18:38→21:08`(2.5 h), `2026-11-19 10:15→11-20 04:02`(17.8 h).
- 재개 후 첫 회차는 정상 status로 복귀(수집 `tg-sent`, 자가발전 `budget_stop`/`no_new_data`).

**판정 (요청하신 3개 항목 분리)**
1. **"AI 호출 0회"** — ✅ 확인. 5분·30분 `check.sh` 회차는 파이썬만 실행하며 AI 턴을 열지 않는다(하트비트에 AI 관련 기록 없음, `fired` 7회만 AI 턴).
2. **"피클 사용량 차감 0"** — ⛔ **확인 불가**. 차감 계측 지점이 노출되지 않는다.
3. **"한도 소진 후에도 예약 실행 가능"** — ❌ **반증됨**. 소진 구간에 예약 실행 자체가 멈췄다. **스케줄 실행은 플랫폼 크레딧 상태에 종속**된다.

**세션 종료 후** — 독립 프로세스가 남지 않으므로(7항) 세션이 끝나면 실행 중이던 파이썬도 종료된다. 남는 것은 **파일에 저장된 상태(체크포인트·원장)** 뿐이고, 그것이 다음 예약 실행에서 이어진다.

**기술적 한계**
- "60초 안에서 도는 파이썬"은 AI 사용량과 **구조적으로 분리**되어 있지만, **스케줄러 가동 자체가 크레딧에 묶여 있어** 완전 독립은 아니다.
- 완전 독립이 필요하면 **플랫폼 밖 실행 환경**(상시 서버·클라우드 VM·GitHub Actions 등)이 유일한 경로이며, 이는 별도 비용·권한 결정 사항이다.

**확인 불가** — 소진 판정의 정확한 트리거(플랫폼 내부 정책), 부분 소진 상태에서의 예약 허용 임계값.

---

## 9. 체크포인트 기반 분할 연구·자동 재개

**확인된 사실 (운영 원장 실측, read-only 조회)**
- `rotation_runs` **324행**. `checkpoint_status`: **ok 124 / partial_checkpoint 130 / error 3 / null 67**.
- `run_status`: **no_new_data 118 / partial 133 / completed 6 / error 5 / null 62**.
- **`resume_of` 실제 재개 11건** — 분할 실행 뒤 이어받은 기록이 원장에 남아 있다.
- `state/rotation_checkpoint.json`: 시장별(UP/KR/US) `rotation_id`, `run_key`, `input_snapshot_id`, `data_cutoff`, `deferred_steps`, `checkpoint_status`, `run_status` 보존. 예: UP `ROT_e720cc6b4237`, `partial_checkpoint`, `deferred_steps=[6,8]`(09:08:40).
- 9단계 파이프라인(`connect → preserve_baseline → preserve → ingest_confirm → features_eval → store_pass_fail → shadow_register → failure_link → recollection`)이 단계별 예산·소요시간을 `stages_json`에 남기고, 예산 부족 단계는 `deferred`로 정직하게 기록.

**실행 시험**
- 회차 예산을 26~50 s로 두고 회차가 60 s 상한 안에서 끝나는 것을 하트비트로 확인(6항).
- 실패 시에도 JSON 한 줄을 남기도록 되어 있어 `no-json`이 원인을 숨기지 않는다(코드 확인 + 하트비트 `rc=2` 6회 관측).

**기술적 한계**
- **재개 단위는 "회차"이지 "임의 지점"이 아니다.** 60 s 안에 끝나지 않는 단일 계산(예: 대형 행렬 연산)은 쪼갤 수 없으면 그 자체로 불가하다.
- 부분 상태가 `partial_checkpoint` 130건(40%)으로 많다는 것은, **한 회차 예산이 구조적으로 부족**하다는 뜻이다(현재 평가 우선 회차로 완화 중).

**확인 불가** — 새 엔진(duckdb 등)으로 갈아탈 때 기존 체크포인트 스키마를 그대로 재사용할 수 있는지(코드 수정 필요 여부).

---

## 10. 일반 Python 연산과 AI 추론의 사용량 집계 차이

**확인된 사실**
- 이 환경에서 **계정 사용량을 읽는 API·로그·파일이 존재하지 않는다**(탐색 결과 없음). 따라서 차감 수치 자체는 **원리적으로 확인 불가**.
- 대신 **구조**는 관측된다:
  - 파이썬 실행은 모델 호출이 없으므로 **AI 추론 토큰이 발생하지 않는다**(5분·30분 회차 1,269+272회 전부 AI 턴 없음).
  - 그러나 **크레딧이 소진되면 예약 실행이 멈춘다**(8항 실측). 즉 **플랫폼은 "실행"과 "크레딧"을 묶어 관리**한다.
- 사용자가 아침에 확인한 사용량 50%·이후 급증은 **사용자 보고**이며, 여기서 원인별 차감량을 분해할 근거는 없다.

**판정**
- **"AI 호출 0회"와 "사용량 차감 0"은 다른 문제다.** 전자는 이 환경에서 항상 참(파이썬 회차), 후자는 **이 환경에서 검증 불가**이며, 적어도 스케줄 가동 측면에서는 **차감에 종속**된다.
- 8항 ③(소진 후 예약 가능)이 반증되었으므로, **"파이썬만 쓰면 한도와 무관"이라는 가정은 성립하지 않는다.**

**기술적 한계** — 계측 지점이 없으므로 어떤 실험으로도 "Python 1회 = 0 크레딧"을 증명할 수 없다. 이 항목은 **플랫폼 쪽 정보 제공이나 지원 문의**로만 확정 가능하다.

**확인 불가** — 집계 기간·초기화 시각·작업별 차감량·부분 소진 시 예약 허용 임계값.

---

## 11. 수집기와 연구 프로그램의 연산 자원 분리

**확인된 사실**
- **CPU**: 2 vCPU. 2 프로세스 병렬 **효율 1.78배**, 4 프로세스 1.94배 → **2개 초과 이득 없음**.
- **메모리**: 프로세스당 할당 상한 **1,900 MB**(실측), 전체 가용 1.3 GB → **두 개의 무거운 pandas 작업을 동시에 돌리면 OOM 위험**.
- **SQLite 동시성 시험**(격리 사본, WAL): writer 12.9 commit/s(오류 0), 동시 reader 40회 **실패 0**, p50 **6.7 ms**, **최대 1,068 ms**(체크포인트 구간 일시 정지).
- 기존 코드에 이미 **겹침 회피 장치**가 있다: 30분 연구 액션이 5분 수집 회차(46~49 s)와 겹치지 않도록 **0~4초 지연**을 둔다.

**판정**
- **논리적 분리는 가능**: 수집기는 SQLite `mode=ro` 읽기, 연구는 parquet/duckdb 읽기, 쓰기는 각자 원장으로 분리 → **잠금 경합은 WAL로 사실상 해소**(reader 실패 0).
- **물리적 분리는 불가**: CPU 2개·RAM 1.3 GB를 공유하므로 "동시에 무겁게"는 성립하지 않는다. 분산 스케줄링은 **시각 분산(지연·오프셋)** 으로만 가능하고, 병렬 처리량은 2배가 상한이다.
- 실무 권고: 수집은 경량(현행 43~55 s 중 대부분이 네트워크 대기), 연구는 **duckdb 단일 프로세스 + 1스레드**가 가장 안전(0.1~1.2 s로 끝나 60 s 예산에 여유).

**확인 불가** — 플랫폼 차원의 동시 실행 제한(예약 2개 동시 허용 여부)의 공식 규칙.

---

## 12. 패키지·연구 데이터의 영구 보존

**확인된 사실**
- 쓰기 가능한 곳은 **`<WORKSPACE>`(virtiofs, rw)** 하나. `/usr/local`(RO 마운트)·`/etc`(권한 거부)·`<WORKSPACE>/memory`(RO) 모두 쓰기 불가. `/tmp`(128 MB)·`/dev/shm`(64 MB)은 쓰기가 되지만 휘발성이다.
- `pip`은 시스템 경로가 RO이므로 **항상 user-site(`<WORKSPACE>/.local`)로 설치**된다.
- 보존 증거: **11-23에 설치된 polars 2.1.0이 오늘 정상 import**, 11-21 생성 `.venv_research`(840 MB) 그대로, 11-16 스크립트·데이터 전부 잔존, `<WORKSPACE>` 총 **34 GB** 사용.

**판정**
- **패키지·연구 데이터는 영구 보존된다** — 다만 그것은 "<WORKSPACE>에 설치했기 때문"이 아니라 **"<WORKSPACE> 외에는 설치 자체가 불가능"** 하기 때문이다. 시스템 경로(`/usr/local`) 설치는 선택지가 아니다.
- 컨테이너 재시작/업데이트를 직접 시험하지는 못했지만, 8일간 누적된 파일이 모두 남아 있고 볼륨이 별도 마운트(virtiofs, `memory`는 ro로 따로 마운트)되어 **영속 볼륨임이 간접 확인**된다.

**기술적 한계**
- `<WORKSPACE>`가 영속이므로 **용량 관리 책임도 사용자에게 있다**(현재 34 GB). 원장·parquet 파티션·julia depot 같은 대용량 산출물은 정리 규칙이 필요.
- 단일 파일 512 MiB와 합쳐지면 **DB는 반드시 분할 아카이브**여야 한다.

**확인 불가** — 앱 업데이트·마이그레이션 시 `<WORKSPACE>` 경로·마운트가 동일하게 유지되는지(공식 보장 문서 접근 불가).

---

## 13. 권고 — 도입 순서와 실제 배포 레시피

### 즉시(오늘) 적용 가치가 큰 것
1. **duckdb**: 운영 DB를 `sqlite_scanner`로 **복사 없이 직접 조회**. 2 M행 groupby 4.76 s → **0.12 s(약 40배)**. 60 s 예산 안에서 연구 회차 수를 몇 배로 늘릴 수 있다.
2. **Parquet 파생본 + polars**: 338 MB SQLite → **51.5 MB zstd parquet**(15.2%). 단일 파일 512 MiB 회피 + 읽기 1.2 s. 원천 DB는 그대로 두고 파생만 만든다(무변경 원칙 유지).
3. **numba**: 파이썬 루프 기반 지표 계산을 C급으로(컴파일 1.4 s, 실행 0.0007 s). 60 s 안에 "지표 계산 + 평가"까지 가능.
4. **optuna**: 고정 272 격자 대신 **베이지안 탐색**. 100 trial 0.15 s → 같은 60 s로 수천 배 탐색 공간.
5. **gplearn**: PySR 대체 기호회귀(0.82 s). 수식·변수 자동 발견 목적을 이 환경에서 유일하게 수행.

### 조건부
- **lightgbm**: `LD_LIBRARY_PATH` + `libgomp.so.1`(scikit-learn 동봉본) 준비가 전제. 이미 `.venv_research/lib`에 파일이 있으니 **환경변수만 연결**하면 된다.
- **xgboost**: `--no-deps` 설치로 206 MB NCCL 제외.
- **tsfresh/featuretools**: `setuptools`(user-site) 설치 후 재시험.

### 불가/보류
- **PySR(Julia)**: 메모리 한도(2 GB)에서 `bad_alloc`. 호스트 메모리 증설 없이는 불가.
- **autogluon 전체, nautilus_trader(189 MB)**: 이 자원에서 비합리적.
- **qlib**: `pyqlib` 이름으로만 유효, 의존성(mlflow·redis·pymongo)이 무겁다.

### 배포 레시피(검증된 형태)
```sh
# 1) 설치: user-site가 자동 선택되지만, 격리하려면 --target
export TMPDIR=<WORKSPACE>/research/.env_probe/tmp     # /tmp 128MB 회피 (필수)
python3 -m pip install --target <WORKSPACE>/research/.env_probe/pkgs --no-deps \
        duckdb pyarrow numba llvmlite lightgbm polars   # 하나씩/소량씩이 안정적
# 2) 실행: PYTHONPATH + OpenMP 경로
export PYTHONPATH=<WORKSPACE>/research/.env_probe/pkgs
export LD_LIBRARY_PATH=<WORKSPACE>/research/.env_probe/libs   # libgomp.so.1
export SQLITE_TMPDIR=<WORKSPACE>/…                            # SQLite 임시공간
python3 연구스크립트.py
```
- `TMPDIR` 미지정 시 **pip 설치가 반드시 실패**한다(`No space left on device`).
- `LD_LIBRARY_PATH` 미지정 시 **lightgbm import 실패**.
- 512 MiB를 넘는 산출물은 파티션 분할.

---

## 부록 — 증빙 위치

- 백데이터: `research/evaluation_summaries/env_research_engine_audit_20261124.json`
- 격리 시험 폴더: `research/.env_probe/` (설치 엔진 `pkgs` 627 MB, `libs/libgomp.so.1`, 벤치 스크립트 `b_*.py`, 결과 `b_*_result.json`, 의존성 해석 `dryrun_light*.json`)
- 스케줄 증빙: `scheduled-actions/📈-업비트-모의투자-분석/state/check_heartbeat.log`(1,269행), `scheduled-actions/🔬-자가발전-패턴-연구/state/check_heartbeat.log`(272행)
- 체크포인트 증빙: `scheduled-actions/🔬-자가발전-패턴-연구/state/rotation_checkpoint.json`, 동 폴더 `state/knowledge.db`(read-only 조회)
- 정리 완료: Julia tarball 286 MB · julia-1.11.7 996 MB · `.julia_depot` 238 MB · contend.db 340 MB · pq_bars 50 MB 삭제, 시험 설치한 gplearn(user-site) 제거
