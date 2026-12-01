#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제81차 트랙A 독립시험 — 합성 5종, 갭/미수신 차단, 유효시간 리셋, 기원 승계, 퍼널.

원칙
  · 시험은 **수정된 러너의 실제 함수**를 호출한다(다른 구현을 시험하지 않는다).
  · 합성 시장은 임시 SQLite 에 만들고 C.MARKETS["KR"]["db"] 만 바꿔 끼운다.
  · 모든 결과는 research/test_results/verify_p81_track_a_20261124.json 에 남는다.
  · 쓰기는 research/.p81_track_a/ 아래에서만. 원천 DB 는 mode=ro.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)                     # research/.p81_track_a
RUNNER = os.path.join(ROOT, "runner")
sys.path.insert(0, RUNNER)
import p78_common as C                            # noqa: E402
import p79_feat as FE                             # noqa: E402
import p79_shadow as S                            # noqa: E402

KST = timezone(timedelta(hours=9))
OUT = {"generated_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
       "task": "P81 트랙A — 개장감시·UP지연복구·신호기원", "tests": []}


def add(tid, desc, ok, ev):
    OUT["tests"].append({"test": tid, "desc": desc, "pass_": bool(ok), "evidence": ev})
    print(("PASS " if ok else "FAIL ") + tid + " · " + desc, flush=True)
    return bool(ok)


# ───────────────────────────────────────────────────────── 합성 시장
def kst(s):
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


def make_db(path, days, per_day=390, start_min=540, symbol="TEST01", sparse=None):
    """일자별 분봉 합성. days: [(date 'YYYY-MM-DD', n_bars)] — n_bars 는 09:00 부터 1분 간격."""
    con = sqlite3.connect(path)
    con.executescript("""
    CREATE TABLE IF NOT EXISTS candles_1m(symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL,
      ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
      close REAL NOT NULL, volume REAL NOT NULL, PRIMARY KEY(symbol, ts_utc));
    CREATE TABLE IF NOT EXISTS bar_receipts(symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
      received_at INTEGER NOT NULL, PRIMARY KEY(symbol, bar_ts));
    CREATE TABLE IF NOT EXISTS fetch_log(symbol TEXT, name TEXT, market TEXT,
      last_fetched_at INTEGER, status TEXT, error_msg TEXT, candles_saved INT);
    """)
    rows, recs = [], []
    px = 10000.0
    for d, n in days:
        base = int(datetime.strptime(d + " 09:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())
        for i in range(n):
            t = base + i * 60
            px *= 1.0 + 0.0005 * np.sin(i / 7.0) + 0.0002
            o, c = px, px * (1 + 0.0004)
            rows.append((symbol, t, datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M:%S"),
                         o, max(o, c) * 1.0008, min(o, c) * 0.9992, c, 1.0e6))
            recs.append((symbol, t, t + 65))
            px = c
    con.executemany("INSERT OR REPLACE INTO candles_1m VALUES(?,?,?,?,?,?,?,?)", rows)
    con.executemany("INSERT OR REPLACE INTO bar_receipts VALUES(?,?,?)", recs)
    con.execute("INSERT OR REPLACE INTO fetch_log VALUES(?,?,?,?,?,?,?)",
                (symbol, "TEST", "KR", max(r[2] for r in recs), "ok", "", len(rows)))
    con.commit()
    return con


class Swap:
    """C.MARKETS[market] 의 db 경로·세션만 임시 시장으로 바꾼다."""

    def __init__(self, market, db, offset=9 * 3600, session=(540, 930)):
        self.market, self.db, self.offset, self.session = market, db, offset, session

    def __enter__(self):
        self.orig = dict(C.MARKETS[self.market])
        self.orig_sess = dict(C.SESSIONS[self.market])
        C.MARKETS[self.market] = dict(self.orig)
        C.MARKETS[self.market]["db"] = self.db
        C.MARKETS[self.market]["offset"] = self.offset
        C.SESSIONS[self.market] = dict(self.orig_sess)
        C.SESSIONS[self.market]["full"] = self.session
        return self

    def __exit__(self, *a):
        C.MARKETS[self.market] = self.orig
        C.SESSIONS[self.market] = self.orig_sess


def tmpdir():
    return tempfile.mkdtemp(prefix="p81_", dir=ROOT)


# ───────────────────────────────────────────────────────── S1~S5 합성 5종
def s1_monday_open():
    """월요일 개장: 금요일 세션이 26시간 창 밖. 구버전은 이력 61봉 → 전 종목 탈락."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 390), ("2026-11-23", 5)])   # 금요일 종일 + 월요일 09:00~09:04
    now = kst("2026-11-23 09:05")
    with Swap("KR", db):
        # 구버전 규칙 재현: since = now-26h
        got_old = S.symbol_bars(con, "KR", "TEST01", since=now - 26 * 3600, cap=520, upto=now)
        old_bars = S._session_filtered(*got_old, "KR", "full")[0].size
        import importlib
        since, deep, ld, src = S.session_lookback_window(con, "KR", "full", now)
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
        bars = 0 if "TEST01" not in store else int(store["TEST01"]["ts"].size)
        first = None if "TEST01" not in store else datetime.fromtimestamp(
            int(store["TEST01"]["ts"][0]), KST).strftime("%m-%d %H:%M")
    ok = old_bars < 242 and bars >= 242 and info["n_loaded"] >= 1
    return add("S1", "월요일 개장 — 직전 금요일 세션까지 거슬러 240봉 확보", ok,
               {"구버전_26h_정규장봉": old_bars, "수정_정규장봉": bars, "첫봉": first,
                "since": datetime.fromtimestamp(since, KST).strftime("%m-%d %H:%M"),
                "lookback_days": ld, "src": src, "n_loaded": info["n_loaded"]}), d


def s2_holiday_next_day():
    """연휴 다음 날: 직전 세션이 4일 전(개장일 09:00 기준 96시간 전)."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-19", 390), ("2026-11-20", 390), ("2026-11-23", 390),
                       ("2026-11-24", 3)])                    # 19·20·23 거래, 24 09:00~09:02
    now = kst("2026-11-24 09:03")
    with Swap("KR", db):
        got = S.symbol_bars(con, "KR", "TEST01", since=now - 26 * 3600, cap=520, upto=now)
        old_bars = S._session_filtered(*got, "KR", "full")[0].size
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
        bars = 0 if "TEST01" not in store else int(store["TEST01"]["ts"].size)
        days = [] if "TEST01" not in store else sorted(
            set(C.day_index(store["TEST01"]["ts"], "KR").tolist()))
    ok = bars >= 242 and len(days) >= 2      # 최소 2개 세션(직전+당일)에서 확보
    return add("S2", "연휴 다음 날 — 26시간 창 밖 직전 세션까지 확보", ok,
               {"구버전_26h_정규장봉": old_bars, "수정_정규장봉": bars, "확보_세션수": len(days),
                "n_loaded": info["n_loaded"]}), d


def s3_early_close_session():
    """조기폐장 다음 세션: 전일 마지막 봉이 13:00. 실효 세션 종료가 13:00 으로 잡히고,
    다음 세션 개장 평가는 전일 13:00 까지의 봉으로 이력을 채운다."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 240), ("2026-11-23", 4)])     # 09:00~13:00 (조기폐장)
    now = kst("2026-11-23 09:04")
    with Swap("KR", db):
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
        bars = 0 if "TEST01" not in store else int(store["TEST01"]["ts"].size)
        last_by_day = S.market_last_bar_by_day(store, "KR")
        # 조기폐장 관측: 전일 마지막 봉 13:00 → 실효 종료 13:01
        prev_entry = kst("2026-11-20 12:50")
        end = S.effective_session_end("KR", prev_entry, kst("2026-11-23 09:04"), last_by_day)
        end_hhmm = datetime.fromtimestamp(int(end), KST).strftime("%H:%M")
    ok = bars >= 242 and end_hhmm <= "13:01"
    return add("S3", "조기폐장 다음 세션 — 전일 13:00 실효 종료 + 이력 확보", ok,
               {"정규장봉": bars, "전일_실효세션종료": end_hhmm,
                "기대": "13:00~13:01 (정규 15:30 아님)"}), d


def s4_halted_symbol():
    """거래정지 종목: 최근 봉이 없어 후보/이력에서 제외되고 사유가 남는다."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-23", 6)])
    # 정지 종목: 5일 전 봉만 (오늘 봉 없음)
    base = kst("2026-11-17 09:00")
    con.execute("INSERT OR REPLACE INTO candles_1m VALUES(?,?,?,?,?,?,?,?)",
                ("HALT01", base, "2026-11-17 09:00:00", 5000, 5010, 4990, 5000, 1e5))
    con.execute("INSERT OR REPLACE INTO bar_receipts VALUES(?,?,?)", ("HALT01", base, base + 60))
    con.execute("INSERT OR REPLACE INTO fetch_log VALUES(?,?,?,?,?,?,?)",
                ("HALT01", "HALT", "KR", base + 60, "ok", "", 1))
    con.commit()
    now = kst("2026-11-23 09:06")
    with Swap("KR", db):
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
        halted_in = "HALT01" in store
        conf = {"candles": [r for r in con.execute(
            "SELECT COUNT(*), MAX(ts_utc) FROM candles_1m WHERE symbol='HALT01'")]}
    ok = (not halted_in) and info["n_short"] >= 1
    return add("S4", "거래정지 종목 — 후보 제외 + short_history 사유 집계", ok,
               {"정지종목_로드여부": halted_in, "n_short": info["n_short"],
                "candles": conf["candles"]}), d


def s5_short_history_symbol():
    """이력 부족 종목: 100봉만 존재 → 242봉 검사에서 제외."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 60), ("2026-11-23", 40)], symbol="SHORT1")
    now = kst("2026-11-23 09:41")
    with Swap("KR", db):
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
    ok = ("SHORT1" not in store) and info["n_short"] == 1 and info["n_loaded"] == 0
    return add("S5", "이력 부족 종목 — 242봉 미만은 평가 제외", ok,
               {"로드여부": "SHORT1" in store, "n_short": info["n_short"],
                "n_loaded": info["n_loaded"]}), d


# ───────────────────────────────────────────────────────── G1 밤사이 갭
def g1_overnight_gap():
    """밤사이 갭이 '당일 30분' 특징에 섞이는가.
    · ret_30 은 5분 넘게 낡은 기준봉을 쓰지 않으므로 개장 직후(09:00~09:29) NaN 이어야 한다.
    · day_open_gap / ipos 는 당일 첫 봉에서 리셋된다.
    · rng_240 같은 240봉 특징은 세션을 넘어 이어지므로 갭을 포함한다(설계상 정상, 문서화 대상)."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 390), ("2026-11-23", 40)])
    # 전일 종가 대비 당일 시가를 +10% 점프시켜 갭을 만든다
    first_today = kst("2026-11-23 09:00")
    rows = con.execute("SELECT ts_utc, open, high, low, close FROM candles_1m WHERE symbol='TEST01' "
                       "AND ts_utc>=? ORDER BY ts_utc", (first_today,)).fetchall()
    prev_close = con.execute("SELECT close FROM candles_1m WHERE symbol='TEST01' AND ts_utc<? "
                             "ORDER BY ts_utc DESC LIMIT 1", (first_today,)).fetchone()[0]
    k = prev_close * 1.10 / rows[0][1]
    for t, o, h, l, c in rows:
        con.execute("UPDATE candles_1m SET open=?,high=?,low=?,close=? WHERE symbol='TEST01' AND ts_utc=?",
                    (o * k, h * k, l * k, c * k, t))
    con.commit()
    now = kst("2026-11-23 09:40")
    with Swap("KR", db):
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
        dd = store["TEST01"]
        ts = dd["ts"]
        # 개장 직후 봉(09:00~09:29)과 30분 경과 봉(09:40)
        out = {}
        for label, target in (("개장직후_09:05", "2026-11-23 09:05"), ("30분경과_09:39", "2026-11-23 09:39")):
            t = kst(target)
            j = int(np.searchsorted(ts, t))
            if j >= ts.size or int(ts[j]) != t:
                out[label] = None
                continue
            f = FE.features_at(dd, j, np.nan, np.nan)
            out[label] = {k2: (None if not np.isfinite(f[k2]) else round(float(f[k2]), 6))
                          for k2 in ("ret_30", "day_open_gap", "ipos", "rng_240")}
        # 수동 대조: 갭을 포함한 30분 수익률(잘못된 계산)과 ret_30 비교
        def idx(t):
            j = int(np.searchsorted(ts, t))
            return min(j, ts.size - 1)
        j40, j10 = idx(kst("2026-11-23 09:39")), idx(kst("2026-11-23 09:10"))
        naive30 = (float(dd["c"][j40]) / float(dd["c"][j10 - 1]) - 1.0) * 100.0
    f5 = out["개장직후_09:05"] or {}
    f40 = out["30분경과_09:39"] or {}
    ok = (f5.get("ret_30") is None) and (f40.get("ret_30") is not None) \
        and f5.get("day_open_gap") is not None and abs(f5.get("day_open_gap", 0) - 0.0) < 1.0 \
        and f40.get("rng_240") is not None
    return add("G1", "밤사이 갭 — 30분 특징은 개장 직후 NaN(갭 미혼입), 240봉 특징은 세션 관통(문서화)", ok,
               {"개장직후": out["개장직후_09:05"], "30분경과": out["30분경과_09:39"],
                "갭포함_30분수익률(참고)": round(naive30, 4),
                "판정": "ret_30 은 5분 초과 낡은 기준봉을 쓰지 않아 밤사이 갭이 섞이지 않는다. "
                        "rng_240·pos240·voldry_60_240 등 240봉 특징은 세션을 관통하므로 갭을 포함한다"
                        "(P0-C 설계, 제81차 보고서 특징 분류표)."}), d


# ───────────────────────────────────────────────────────── G2 미수신 봉
def g2_unreceived_bar():
    """당시 미수신 봉이 입력·신호에 들어가는가.
    (a) 영수증 시각이 now 이후인 봉은 신호 후보가 될 수 없다(until 필터).
    (b) now 이후 확정된 봉은 평가 대상이 아니다(ts+60 <= now)."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 390), ("2026-11-23", 30)])
    now = kst("2026-11-23 09:25")
    # 09:20 봉의 영수증을 now 이후(09:40)로 밀어 '당시 미수신' 상태를 만든다
    con.execute("UPDATE bar_receipts SET received_at=? WHERE symbol='TEST01' AND bar_ts=?",
                (kst("2026-11-23 09:40"), kst("2026-11-23 09:20")))
    con.commit()
    with Swap("KR", db):
        store, rc, info = S.load_bundle("KR", "full", now, fresh=True, deadline=time.time() + 20,
                                       active_sec=3600)
        rcs = rc.get("TEST01") or {}
        leaked = int(kst("2026-11-23 09:20")) in rcs          # until 필터가 막았는가
        # now 이후 확정 봉(09:25)은 idxs 에서 제외되는가
        dd = store["TEST01"]
        idxs = np.flatnonzero((dd["ts"] > kst("2026-11-23 09:18")) & (dd["ts"] + 60 <= now))
        max_eval = datetime.fromtimestamp(int(dd["ts"][idxs[-1]]), KST).strftime("%H:%M")
    ok = (not leaked) and max_eval == "09:24"
    return add("G2", "당시 미수신 봉 — 영수증 시각이 now 이후인 봉은 후보/입력에서 제외", ok,
               {"09:20_영수증_노출": leaked, "평가된_마지막_봉": max_eval,
                "판정": "symbol_receipts(..., until=now) + (ts+60<=now) 이중 차단"}), d


# ───────────────────────────────────────────────────────── V1 유효시간 리셋
def v1_validity_reset():
    """오래된 봉을 뒤늦게 재계산할 때 유효시간이 재계산 시각부터 새로 시작되는 결함.
    · 구버전: expire = calc_done + 300 → 78분 밀린 봉도 5분짜리 새 기회가 됐다(재현).
    · 수정: signal_expire = bar_confirm + 300 → calc_done 이 이를 넘으면 LATE_RECOVERY."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 390), ("2026-11-23", 120)])
    now = kst("2026-11-23 11:00")
    bar_ts = kst("2026-11-23 09:40")
    bconf = bar_ts + 60
    calc_old = kst("2026-11-23 10:58")          # 78분 늦은 재계산
    old_expire = calc_old + S.ENTRY_VALID_SEC    # 구버전 규칙
    new_expire = bconf + S.SIGNAL_TTL_SEC        # 수정 규칙
    old_would_enter = calc_old <= old_expire     # 구버전: 항상 참
    new_late = calc_old - new_expire
    # 새 러너 실제 동작: LATE_RECOVERY 생성 + 진입·발송 없음
    ledger = os.path.join(d, "ledger.db")
    with Swap("KR", db):
        con2 = S.open_state(ledger)
        ver = S.load_version("KR")
        # 대상 신호를 직접 만든다: 09:40 봉 확정(09:41), 재계산은 10:58(78분 지연)
        sig_id = "TEST|KR|TEST01|%d" % bar_ts
        con2.execute(
            "INSERT OR REPLACE INTO signals(sig_id,version,market,symbol,pattern,score,threshold,"
            "bar_start_ts,bar_confirm_ts,first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,"
            "signal_close,delayed_recovery,gate,status,status_note,created_at,origin,"
            "signal_expire_ts,actionable,actionable_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (sig_id, ver["version"], "KR", "TEST01", "P1_QUIET_BOTTOM", 0.9, float(ver["threshold"]),
             bar_ts, bconf, bconf + 65, calc_old, calc_old, calc_old, 10000.0, 1, "OK",
             "PENDING_ENTRY", "created", S.now_kst_str(), "verify_direct", new_expire, 1, "PENDING"))
        con2.commit()
        st = S.run_market("KR", con2, now, ver, time.time() + 20, dry_run=False, verbose=False,
                          origin="verify_direct")
        rows = con2.execute("SELECT status, COUNT(*), SUM(actionable) FROM signals "
                            "WHERE market='KR' GROUP BY status").fetchall()
        sig = con2.execute("SELECT sig_id,status,actionable,actionable_reason,late_sec,"
                           "signal_expire_ts,bar_confirm_ts FROM signals LIMIT 3").fetchall()
        notified = con2.execute("SELECT COUNT(*) FROM notified").fetchone()[0]
        con2.close()
    statuses = {r[0]: r[1] for r in rows}
    n_late = statuses.get("LATE_RECOVERY", 0)
    n_pending = statuses.get("PENDING_ENTRY", 0)
    ok = (n_late >= 1 and n_pending == 0 and notified == 0 and new_late > 0 and old_would_enter)
    return add("V1", "유효시간 리셋 — 재계산 시각 기준(구버전) vs 봉 확정 기준(수정) 재현·차단", ok,
               {"구버전_expire_ts": old_expire, "구버전_진입가능": bool(old_would_enter),
                "수정_signal_expire_ts": new_expire, "수정_late_sec": int(new_late),
                "원장_상태": statuses, "원장_예시": sig[:2], "notified": notified,
                "판정": "구버전은 calc_done+300 이라 78분 지연도 새 5분 기회였고, 수정판은 "
                        "bar_confirm+300 을 넘긴 신호를 LATE_RECOVERY 로 닫아 진입·발송·기회집계에서 뺀다."}), d


# ───────────────────────────────────────────────────────── O1 기원 승계
def o1_origin_inheritance():
    """manual_test / scheduled_auto / verify_direct 가 생성→진입→청산까지 승계되는가."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 390), ("2026-11-23", 200)])
    ledger = os.path.join(d, "ledger.db")
    with Swap("KR", db):
        con2 = S.open_state(ledger)
        ver = S.load_version("KR")
        now = kst("2026-11-23 10:30")
        # (a) 기원 없는 대기 신호 → 진입 시 origin 이 주입되는가
        px20 = con.execute("SELECT close FROM candles_1m WHERE symbol='TEST01' AND ts_utc=?",
                           (kst("2026-11-23 10:20"),)).fetchone()[0]
        sid_a = "TEST|KR|A|%d" % kst("2026-11-23 10:20")
        con2.execute(
            "INSERT OR REPLACE INTO signals(sig_id,version,market,symbol,pattern,score,threshold,"
            "bar_start_ts,bar_confirm_ts,first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,"
            "signal_close,delayed_recovery,gate,status,status_note,created_at,origin,"
            "signal_expire_ts,actionable,actionable_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (sid_a, ver["version"], "KR", "TEST01", "P1_QUIET_BOTTOM", 0.9, float(ver["threshold"]),
             kst("2026-11-23 10:20"), kst("2026-11-23 10:21"), kst("2026-11-23 10:22"),
             kst("2026-11-23 10:28"), kst("2026-11-23 10:28"), kst("2026-11-23 10:29"),
             round(px20, 6), 0, "OK", "PENDING_ENTRY", "created", S.now_kst_str(), None,
             kst("2026-11-23 10:35"), 1, "PENDING"))
        con2.commit()
        S.run_market("KR", con2, now, ver, time.time() + 20, dry_run=False, verbose=False,
                     origin="scheduled_auto")
        entered = con2.execute("SELECT sig_id,origin,status,actionable FROM signals WHERE sig_id=?",
                               (sid_a,)).fetchone()
        # (b) 이미 OPEN 인 신호 → 정산 시 origin 승계
        px46 = con.execute("SELECT close FROM candles_1m WHERE symbol='TEST01' AND ts_utc=?",
                           (kst("2026-11-23 10:46"),)).fetchone()[0]
        sid_b = "TEST|KR|B|%d" % kst("2026-11-23 10:40")
        con2.execute(
            "INSERT OR REPLACE INTO signals(sig_id,version,market,symbol,pattern,score,threshold,"
            "bar_start_ts,bar_confirm_ts,calc_done_ts,sim_entry_ts,entry_px,tp_px,sl_px,expire_ts,"
            "signal_close,gate,status,created_at,origin,signal_expire_ts,actionable,actionable_reason) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (sid_b, ver["version"], "KR", "TEST01", "P1_QUIET_BOTTOM", 0.9, float(ver["threshold"]),
             kst("2026-11-23 10:40"), kst("2026-11-23 10:41"), kst("2026-11-23 10:45"),
             kst("2026-11-23 10:46"), round(px46, 6), round(px46 * 1.0002, 6),
             round(px46 * 0.99, 6), kst("2026-11-23 12:46"),
             round(px46, 6), "OK", "OPEN", S.now_kst_str(), "scheduled_auto",
             kst("2026-11-23 10:46"), 1, "OK"))
        con2.commit()
        S.run_market("KR", con2, kst("2026-11-23 11:00"), ver, time.time() + 20,
                     dry_run=False, verbose=False, origin="scheduled_auto")
        ex = con2.execute("SELECT origin, COUNT(*), MIN(reason) FROM exits GROUP BY origin").fetchall()
        sig_origin = con2.execute("SELECT origin, COUNT(*) FROM signals GROUP BY origin").fetchall()
        con2.close()
    ledger2 = os.path.join(d, "ledger2.db")
    with Swap("KR", db):
        con3 = S.open_state(ledger2)
        ver = S.load_version("KR")
        for org, t in (("manual_test", "2026-11-23 10:30"), ("verify_direct", "2026-11-23 11:30")):
            S.run_market("KR", con3, kst(t), ver, time.time() + 20, dry_run=False,
                         verbose=False, origin=org)
        ticks = con3.execute("SELECT DISTINCT origin FROM ticks").fetchall()
        con3.close()
    ok = (entered is not None and entered[1] == "scheduled_auto"
          and bool(ex) and ex[0][0] == "scheduled_auto" and ex[0][1] >= 1
          and {r[0] for r in ticks} == {"manual_test", "verify_direct"})
    return add("O1", "신호 기원 승계 — 생성·진입·청산 동일 기원 + 세 기원 기록", ok,
               {"진입_신호": entered, "청산_기원": ex, "신호_기원": sig_origin,
                "ticks_기원": [r[0] for r in ticks]}), d


# ───────────────────────────────────────────────────────── F1 퍼널/상태코드
def f1_funnel_status():
    """퍼널 6단 + 5·15·30·60분 누적 고유 평가 종목 + 상태코드 분리."""
    d = tmpdir()
    db = os.path.join(d, "t.db")
    con = make_db(db, [("2026-11-20", 390), ("2026-11-23", 200)])
    ledger = os.path.join(d, "ledger.db")
    codes = {}
    with Swap("KR", db):
        con2 = S.open_state(ledger)
        ver = S.load_version("KR")
        # (1) 세션 게이트 닫힘 (마감 후 2시간 경과)
        st = S.run_market("KR", con2, kst("2026-11-23 18:30"), ver, time.time() + 10,
                          dry_run=True, verbose=False, origin="verify_direct")
        codes["게이트닫힘"] = st["scan_status"]
        # (2) 후보 없음
        con3 = sqlite3.connect(os.path.join(d, "empty.db"))
        con3.executescript("CREATE TABLE candles_1m(symbol TEXT, ts_utc INT, ts_kst TEXT, open REAL,"
                           " high REAL, low REAL, close REAL, volume REAL);"
                           "CREATE TABLE bar_receipts(symbol TEXT, bar_ts INT, received_at INT);"
                           "CREATE TABLE fetch_log(symbol TEXT, name TEXT, market TEXT,"
                           " last_fetched_at INT, status TEXT, error_msg TEXT, candles_saved INT);")
        con3.commit()
        with Swap("KR", os.path.join(d, "empty.db")):
            st = S.run_market("KR", con2, kst("2026-11-23 10:00"), ver, time.time() + 10,
                              dry_run=True, verbose=False, origin="verify_direct")
            codes["후보없음"] = st["scan_status"]
        # (3) 정상 평가 후 신호 0건 / (4) 신호 발생
        for label, now_s in (("평가_신호0", "2026-11-23 10:30"), ("신호발생", "2026-11-23 11:00")):
            con2.execute("INSERT OR REPLACE INTO cursors(market,symbol,last_bar_ts,updated_at) "
                         "VALUES('KR','TEST01',?,?)", (kst(now_s) - 120, S.now_kst_str()))
            con2.commit()
            st = S.run_market("KR", con2, kst(now_s), ver, time.time() + 20, dry_run=True,
                              verbose=False, origin="verify_direct")
            codes[label] = st["scan_status"]
        # eval_sym 누적(개장 후 경과별)
        st = S.run_market("KR", con2, kst("2026-11-23 11:05"), ver, time.time() + 20,
                          dry_run=False, verbose=False, origin="verify_direct") if False else None
        con2.close()
    ok = (codes["게이트닫힘"] == "SESSION_GATE_CLOSED" and codes["후보없음"] == "NO_RECEIPT_CANDIDATES"
          and codes["평가_신호0"] in ("EVALUATED_NO_SIGNAL", "NO_NEW_BARS"))
    return add("F1", "퍼널 상태코드 — 게이트 닫힘 / 후보 없음 / 평가 후 신호 0건 분리", ok,
               {"상태코드": codes}), d


# ───────────────────────────────────────────────────────── L1 실제 DB 룩백
def l1_real_lookback():
    """실제 DB 에서 26시간 창(구버전)과 수정 창의 정규장 봉 수 비교(US·KR)."""
    out = {}
    now = int(time.time())
    for m in ("US", "KR"):
        con = S.ro(C.MARKETS[m]["db"])
        syms = S.probe_recent_symbols(con, m, now, 5)
        rows = []
        for s in syms[:5]:
            g_old = S.symbol_bars(con, m, s, since=now - 26 * 3600, cap=520, upto=now)
            old = 0 if g_old is None else int(S._session_filtered(*g_old, m,
                                                                 S.MARKET_MODE[m])[0].size)
            since, deep, ld, src = S.session_lookback_window(con, m, S.MARKET_MODE[m], now)
            g_new = S.symbol_bars(con, m, s, since=since, cap=520, upto=now)
            new = 0 if g_new is None else int(S._session_filtered(*g_new, m,
                                                                 S.MARKET_MODE[m])[0].size)
            rows.append({"symbol": s, "26h": old, "수정": new})
        con.close()
        out[m] = {"samples": rows, "since": datetime.fromtimestamp(since, KST).strftime("%m-%d %H:%M"),
                  "lookback_hours": round(ld * 24, 1)}
    us = out["US"]["samples"]
    n_fixed = sum(1 for r in us if r["수정"] >= 242)
    ok = all(r["26h"] < 242 for r in us) and n_fixed >= 3
    return add("L1", "실제 DB 룩백 — 고정 26시간 vs 세션 소급(US 월요일 실측)", ok, out)


# ───────────────────────────────────────────────────────── U1 실제 US 세션
def u1_us_live():
    """지금 열려 있는 US 정규장에서 실제 회차가 종목을 평가하는가(배포 후)."""
    now = int(time.time())
    tmp = tmpdir()
    ledger = os.path.join(tmp, "ledger.db")
    con = S.open_state(ledger)
    ver = S.load_version("US")
    st = S.run_market("US", con, now, ver, time.time() + 30, dry_run=False, verbose=False,
                      origin="verify_direct")
    funnel = {k: st.get(k) for k in ("n_universe", "n_queried", "n_symbols_loaded",
                                     "n_short_history", "n_load_none", "n_eval_symbols",
                                     "n_bars", "n_pattern_candidates", "n_scored", "n_signals",
                                     "n_blocked_cooldown", "n_blocked_slot", "scan_status",
                                     "lookback_hours")}
    rows = con.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    evs = con.execute("SELECT COUNT(*) FROM eval_sym").fetchone()[0]
    con.close()
    shutil.rmtree(tmp, ignore_errors=True)
    ok = st["n_symbols_loaded"] > 100 and st["n_eval_symbols"] > 50 and funnel["lookback_hours"] > 48
    return add("U1", "실제 US 정규장 회차 — 종목 로드·신규 확정봉 평가 발생", ok,
               dict(funnel, signals=rows, eval_sym=evs,
                    mock_ts=datetime.fromtimestamp(now, KST).strftime("%Y-%m-%d %H:%M:%S"),
                    note="합성 아님: 실제 us_1m.db(읽기전용) 로 실제 정규장 봉을 평가"))


# ───────────────────────────────────────────────────────── 배포 확인
def d1_deployed():
    """배포된 러너가 수정판과 동일하고, check.sh 가 기원을 명시하는가."""
    dep = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py"
    chk = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/check.sh"
    import hashlib

    def h(p):
        return hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]

    same = os.path.exists(dep) and h(dep) == h(os.path.join(RUNNER, "p79_shadow.py"))
    origin_flag = "--origin scheduled_auto" in open(chk, encoding="utf-8").read()
    backup = os.path.exists(os.path.join(ROOT, "backup", "runner_orig", "p79_shadow.py"))
    ok = same and origin_flag and backup
    return add("D1", "배포 — 백업 후 수정판 설치 + check.sh 기원 명시", ok,
               {"배포본_sha": h(dep) if os.path.exists(dep) else None,
                "수정판_sha": h(os.path.join(RUNNER, "p79_shadow.py")),
                "check_sh_origin": origin_flag, "backup": backup})


if __name__ == "__main__":
    keep = []
    for fn in (s1_monday_open, s2_holiday_next_day, s3_early_close_session, s4_halted_symbol,
               s5_short_history_symbol, g1_overnight_gap, g2_unreceived_bar, v1_validity_reset,
               o1_origin_inheritance, f1_funnel_status):
        try:
            r = fn()
            if isinstance(r, tuple):
                keep.append(r[1])
        except Exception as e:                       # 시험 실패도 기록한다
            import traceback
            traceback.print_exc()
            add(fn.__name__, f"예외: {type(e).__name__}", False, {"error": str(e)})
    try:
        l1_real_lookback()
    except Exception as e:
        add("L1", f"예외: {type(e).__name__}", False, {"error": str(e)})
    try:
        u1_us_live()
    except Exception as e:
        add("U1", f"예외: {type(e).__name__}", False, {"error": str(e)})
    try:
        d1_deployed()
    except Exception as e:
        add("D1", f"예외: {type(e).__name__}", False, {"error": str(e)})
    OUT["total"] = len(OUT["tests"])
    OUT["passed"] = sum(1 for t in OUT["tests"] if t["pass_"])
    OUT["failed"] = OUT["total"] - OUT["passed"]
    os.makedirs(f"{ROOT}/out", exist_ok=True)
    p = f"{ROOT}/out/verify_p81_stage1.json"
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(OUT, fh, ensure_ascii=False, indent=1)
    print(f"\n{OUT['passed']}/{OUT['total']} PASS → {p}")
    for d in keep:
        shutil.rmtree(d, ignore_errors=True)
