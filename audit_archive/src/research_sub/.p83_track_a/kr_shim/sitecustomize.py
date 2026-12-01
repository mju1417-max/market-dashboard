"""비파괴 통합 조회 shim (제83차 트랙A).

목적: `kr_1m.db`만 직접 여는 기존 연구 스크립트를 **소스 수정 없이** 라이브+백업 통합 조회로
연결한다. `PYTHONPATH=research/.p83_track_a/kr_shim` 로 실행하면 sitecustomize 가 자동 import 된다.

동작
  · sqlite3.connect(path) / connect(f"file:{path}?mode=ro") 에서 path 가
    `scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db` 면 백업을 ATTACH 하고
    TEMP 뷰 `candles_1m`(라이브∪백업, 중복 키는 라이브 우선)으로 main 테이블을 가린다.
  · 쓰기 시도는 TEMP 뷰라서 실패한다(비파괴).
  · **함정(실측)**: `PRAGMA temp_store=...` 를 실행하면 SQLite 가 임시 객체를 전부 지운다.
    기존 스크립트들이 connect 직후 `pragma temp_store=MEMORY` 를 실행하므로, 프록시가 그
    문장을 감지해 실행 후 뷰를 다시 만든다. (이 처리가 없으면 조용히 라이브만 읽는다 — p83 실측)
  · 그 밖의 DB 연결은 건드리지 않는다.
환경변수
  · KR_SHIM=0 → 비활성(종전과 동일하게 라이브만)
  · KR_SHIM_LIVE_ONLY=1 → 활성하되 백업 ATTACH 없이(대조 실험용)
"""
import os
import sqlite3

_ENABLED = os.environ.get("KR_SHIM", "1") != "0"
_LIVE_ONLY = os.environ.get("KR_SHIM_LIVE_ONLY") == "1"
_KR_STATE = "/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
_orig_connect = sqlite3.connect
_patched = False

UNION_VIEW = """
CREATE TEMP VIEW candles_1m AS
  SELECT h.symbol, h.ts_utc, h.ts_kst, h.open, h.high, h.low, h.close, h.volume
    FROM hist.candles_1m h
   WHERE (h.ts_utc + 32400) / 86400
         < (SELECT (min(ts_utc) + 32400) / 86400 FROM main.candles_1m)
  UNION ALL
  SELECT m.symbol, m.ts_utc, m.ts_kst, m.open, m.high, m.low, m.close, m.volume
    FROM main.candles_1m m
  UNION ALL
  SELECT h.symbol, h.ts_utc, h.ts_kst, h.open, h.high, h.low, h.close, h.volume
    FROM hist.candles_1m h
   WHERE (h.ts_utc + 32400) / 86400
         >= (SELECT (min(ts_utc) + 32400) / 86400 FROM main.candles_1m)
     AND NOT EXISTS (SELECT 1 FROM main.candles_1m m
                      WHERE m.symbol = h.symbol AND m.ts_utc = h.ts_utc)
"""


class _UnionConn:
    """Connection 프록시. temp_store 변경 직후 통합 뷰를 다시 만든다."""

    _needs_view = ("temp_store",)

    def __init__(self, con, view_sql, live_only):
        object.__setattr__(self, "_con", con)
        object.__setattr__(self, "_view_sql", view_sql)
        object.__setattr__(self, "_live_only", live_only)
        object.__setattr__(self, "_view", not live_only)

    def _ensure_view(self):
        if not self._view:
            return
        try:
            self._con.execute(self._view_sql)
        except sqlite3.OperationalError:
            pass  # 이미 있음

    def execute(self, sql, *a):
        low = sql.lstrip().lower()
        if low.startswith("pragma") and any(k in low for k in self._needs_view):
            r = self._con.execute(sql, *a)
            if not self._live_only:
                self._con.execute("PRAGMA query_only=OFF")
                self._ensure_view()
                self._con.execute("PRAGMA query_only=ON")
            return r
        return self._con.execute(sql, *a)

    def executemany(self, sql, *a):
        return self._con.executemany(sql, *a)

    def executescript(self, sql, *a):
        r = self._con.executescript(sql, *a)
        self._ensure_view()
        return r

    def cursor(self, *a, **kw):
        return self._con.cursor(*a, **kw)

    def __getattr__(self, name):
        return getattr(self._con, name)

    def __setattr__(self, name, value):
        setattr(self._con, name, value)

    def __enter__(self):
        self._con.__enter__()
        return self

    def __exit__(self, *exc):
        return self._con.__exit__(*exc)


def _install():
    global _patched
    if _patched or not _ENABLED:
        return

    def connect(database, *a, **kw):
        try:
            p = os.fspath(database) if not isinstance(database, bytes) else database.decode()
        except TypeError:
            p = ""
        if isinstance(p, str) and p.startswith("file:"):
            p = p[5:].split("?")[0]
        if isinstance(p, str) and p.endswith(_KR_STATE):
            con = _orig_connect(f"file:{p}?mode=ro", uri=True, timeout=60)
            con.execute("PRAGMA busy_timeout=60000")
            con.execute("PRAGMA temp_store=MEMORY")   # 스크립트가 바꾸기 전에 먼저 고정
            if not _LIVE_ONLY:
                import sys
                if "<WORKSPACE>/research" not in sys.path:
                    sys.path.insert(0, "<WORKSPACE>/research")
                import kr_history as kh
                files = kh.archive_files()
                if files:
                    con.execute("ATTACH DATABASE ? AS hist", (f"file:{files[-1]}?mode=ro",))
                    con.execute(UNION_VIEW)
                    try:
                        con.execute("PRAGMA hist.query_only=ON")
                    except sqlite3.Error:
                        pass
            con.execute("PRAGMA query_only=ON")
            return _UnionConn(con, UNION_VIEW, _LIVE_ONLY)
        return _orig_connect(database, *a, **kw)

    sqlite3.connect = connect
    _patched = True


_install()
