"""US 1분봉 통합 조회 shim (제84차 트랙A, 2026-11-24 절체 후).

목적: `state/us_1m.db`만 직접 여는 **기존 연구 스크립트를 고치지 않고** 라이브+이력 통합 조회로 연결한다.

사용(옵트인 — 기본 비활성):
    PYTHONPATH=<WORKSPACE>/research/.p84_track_a/us_shim US_SHIM=1 python3 research/어떤_연구.py

동작
  · `sqlite3.connect(...)` 로 여는 경로가 `scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db` 이면
    라이브를 mode=ro 로 열고, `us_history_manifest.json` 의 이력 파일들을 ATTACH 한 뒤
    TEMP 뷰 `candles_1m`(라이브 ∪ 이력, 중복 키는 라이브 우선)으로 main 테이블을 가린다.
  · 쓰기는 TEMP 뷰라서 불가능하다(비파괴). `PRAGMA temp_store=...` 실행 뒤에는 뷰를 다시 만든다
    (SQLite 가 temp 객체를 지우기 때문 — 83차 실측).
  · **기본 비활성(US_SHIM=1 필요)** — 수집기(check.sh)가 같은 경로를 쓰기 모드로 열기 때문에
    실수로 수집 경로에 걸리면 안 된다.
  · US_SHIM=0/US_SHIM 미설정 → 종전과 완전히 동일(라이브만).
"""
import os
import sqlite3

_STATE_SUFFIX = "/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
_ENABLED = os.environ.get("US_SHIM") == "1"
_orig_connect = sqlite3.connect
_patched = False

VIEW_SQL = """
CREATE TEMP VIEW candles_1m AS
  SELECT symbol, ts_utc, ts_kst, open, high, low, close, volume FROM main.candles_1m
  UNION ALL
  SELECT h.symbol, h.ts_utc, h.ts_kst, h.open, h.high, h.low, h.close, h.volume
    FROM hist.candles_1m h
   WHERE NOT EXISTS (SELECT 1 FROM main.candles_1m m
                      WHERE m.symbol = h.symbol AND m.ts_utc = h.ts_utc)
"""


class _UnionConn:
    _needs_view = ("temp_store",)

    def __init__(self, con, view_sql):
        object.__setattr__(self, "_con", con)
        object.__setattr__(self, "_view_sql", view_sql)

    def _ensure_view(self):
        try:
            self._con.execute(self._view_sql)
        except sqlite3.OperationalError:
            pass

    def execute(self, sql, *a):
        low = sql.lstrip().lower()
        if low.startswith("pragma") and any(k in low for k in self._needs_view):
            r = self._con.execute(sql, *a)
            self._con.execute("PRAGMA query_only=OFF")
            self._ensure_view()
            self._con.execute("PRAGMA query_only=ON")
            return r
        return self._con.execute(sql, *a)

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
        raw = p
        if isinstance(p, str) and p.startswith("file:"):
            p = p[5:].split("?")[0]
        if isinstance(p, str) and p.endswith(_STATE_SUFFIX):
            con = _orig_connect(f"file:{p}?mode=ro", uri=True, timeout=60)
            con.execute("PRAGMA busy_timeout=60000")
            con.execute("PRAGMA temp_store=MEMORY")
            import sys
            if "<WORKSPACE>/research" not in sys.path:
                sys.path.insert(0, "<WORKSPACE>/research")
            import us_history as uh
            files = uh.history_files()
            if files:
                con.execute("ATTACH DATABASE ? AS hist", (f"file:{files[0]}?mode=ro",))
                con.execute(VIEW_SQL)
                try:
                    con.execute("PRAGMA hist.query_only=ON")
                except sqlite3.Error:
                    pass
            con.execute("PRAGMA query_only=ON")
            return _UnionConn(con, VIEW_SQL)
        return _orig_connect(database, *a, **kw)

    sqlite3.connect = connect
    _patched = True


_install()
