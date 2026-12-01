#!/usr/bin/env python3
"""88차 트랙D — UP 조회 실패 재검증 (동일 DB·동일 시점) + KR 집계 차이 재계산.

UP 절차
  ① 같은 시점 T 에 라이브·복제본의 행수·최신 봉을 읽어 일치 여부 기록
  ② 운영 읽기 경로(safe_ro.open_ro, label=upbit_1m, prefer_replica)로 1회 열어 mode 기록
  ③ 6분간 열기 폭풍(수집기 회차 종료와 겹치도록 1.2초 간격) — 실패마다 SQLite 확장 오류코드와
     그 시각의 수집기 heartbeat 를 남긴다(파일 열기 실패 CANTOPEN vs 잠금 BUSY 구분)
  ④ db_read_health.json 누적 counts(upbit_1m|failed 등)와 대조

KR 절차(같은 실행·같은 시점)
  · kr_1m.db, kr_s16_data.db, kr_vcp_data.db 의 날짜별 행수
  · S16 장부(forward_trades_kr_s16.json)의 신호 날짜별 건수
  · 66 = 11-23 28 + 11-24 38, 11-25 0 인지 / 11-25 1분봉이 언제 끊겼는지
산출: research/.p88_track_d/d7_read_kr.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
UP_STATE = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state"
UP_DB = f"{UP_STATE}/upbit_1m.db"
UP_REP = f"{UP_STATE}/upbit_1m.replica.db"
GRADE_STATE = "<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state"
KR_STATE = "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
OUT = "<WORKSPACE>/research/.p88_track_d/d7_read_kr.json"
sys.path.insert(0, "<WORKSPACE>/research")


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def up_counts(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
    c.execute("pragma busy_timeout=30000")
    d = {"rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
         "markets": c.execute("select count(distinct market) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "bytes": os.path.getsize(p)}
    c.close()
    return d


def heartbeat():
    try:
        with open(f"{UP_STATE}/check_heartbeat.log", "rb") as f:
            f.seek(0, 2); size = f.tell(); f.seek(max(0, size - 2000))
            lines = f.read().decode("utf-8", "replace").strip().splitlines()
        return lines[-1] if lines else None
    except OSError:
        return None


def err_code(exc):
    return {"type": type(exc).__name__, "msg": str(exc)[:200],
            "code": getattr(exc, "sqlite_errorcode", None),
            "name": getattr(exc, "sqlite_errorname", None)}


t_start = now_iso()
res = {"kind": "p88_up_read_kr", "started_at": t_start}

# ① 같은 시점 T 의 라이브·복제본
T = now_iso()
res["T"] = T
res["live"] = up_counts(UP_DB)
res["replica"] = up_counts(UP_REP)
res["same_moment"] = {
    "rows_equal": res["live"]["rows"] == res["replica"]["rows"],
    "max_ts_equal": res["live"]["max_ts_kst"] == res["replica"]["max_ts_kst"],
    "rows_delta": res["live"]["rows"] - res["replica"]["rows"],
}
try:
    rep_man = json.load(open(f"{UP_DB}.replica.json"))
    res["replica_manifest"] = {"generated_at": rep_man.get("generated_at"),
                               "status": rep_man.get("status"),
                               "cutoff_gate": (rep_man.get("cutoff_gate") or {}).get("state"),
                               "watermark_rows": (rep_man.get("watermark") or {}).get("rows")}
except Exception as e:
    res["replica_manifest"] = {"error": type(e).__name__}

# ② 운영 읽기 경로 1회
import safe_ro  # noqa: E402
try:
    conn, info = safe_ro.open_ro(UP_DB, timeout=3.0, snap_dir=None, health_path=None,
                                 label="p88_probe", snapshot_ttl=0)
    res["prod_reader"] = {"ok": True, "mode": info.get("mode"),
                          "retries": info.get("retries"), "last_error": info.get("last_error"),
                          "replica_reject": info.get("replica_reject"),
                          "rows": conn.execute("select count(*) from candles_1m").fetchone()[0]}
    conn.close()
except Exception as e:
    res["prod_reader"] = {"ok": False, **err_code(e)}

# ③ 열기 폭풍 (6분, 1.2초 간격)
storm = []
t0 = time.time()
i = 0
last_hb = heartbeat()
while time.time() - t0 < 150:
    i += 1
    rec = {"i": i, "at": datetime.now(KST).strftime("%H:%M:%S.%f")[:-3]}
    try:
        c = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=1.0)
        c.execute("pragma busy_timeout=1000")
        c.execute("select count(*) from sqlite_master").fetchone()
        c.execute("select count(*) from candles_1m where ts_kst>=(select max(ts_kst) from candles_1m)")
        c.close()
        rec["ok"] = True
    except Exception as e:
        rec.update({"ok": False, **err_code(e)})
    hb = heartbeat()
    if hb != last_hb:
        rec["heartbeat_changed"] = hb
        last_hb = hb
    storm.append(rec)
    time.sleep(1.2)
fails = [r for r in storm if not r["ok"]]
res["storm"] = {"attempts": len(storm), "failures": len(fails),
                "failure_rate": round(len(fails) / max(1, len(storm)), 4),
                "codes": {str(k): sum(1 for r in fails if r.get("code") == k)
                          for k in {r.get("code") for r in fails}},
                "detail": fails[:20]}
res["storm"]["near_heartbeat_changes"] = sum(1 for r in storm if r.get("heartbeat_changed"))
res["storm"]["seconds"] = round(time.time() - t0, 1)

# ④ 누적 health counts
try:
    h = json.load(open(f"{GRADE_STATE}/db_read_health.json"))
    res["health_counts"] = h.get("counts")
    res["health_updated_at"] = h.get("updated_at")
except Exception as e:
    res["health_counts"] = {"error": type(e).__name__}

# ---------------- KR 집계 (같은 시점) ----------------
kr = {"at": now_iso()}
c = sqlite3.connect(f"file:{KR_STATE}/kr_1m.db?mode=ro", uri=True, timeout=30)
kr["kr_1m"] = {"rows": c.execute("select count(*) from candles_1m").fetchone()[0],
               "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
               "per_day": {r[0]: r[1] for r in c.execute(
                   "select substr(ts_kst,1,10) d, count(*) from candles_1m group by d")}}
c.close()
for name, f in (("s16", "kr_s16_data.db"), ("vcp", "kr_vcp_data.db")):
    try:
        c = sqlite3.connect(f"file:{KR_STATE}/{f}?mode=ro", uri=True, timeout=30)
        cols = [x[1] for x in c.execute("pragma table_info(daily)")]
        tcol = "date" if "date" in cols else ("ts" if "ts" in cols else cols[0])
        tables = [r[0] for r in c.execute("select name from sqlite_master where type='table'")]
        kr[f"{name}_db"] = {"tables": tables, "cols": cols,
                            "per_day": {str(r[0])[:10]: r[1] for r in c.execute(
                                f"select {tcol}, count(*) from daily group by 1 order by 1")}
                            if "daily" in tables else None}
        c.close()
    except Exception as e:
        kr[f"{name}_db"] = {"error": type(e).__name__, "msg": str(e)[:150]}
try:
    s16 = json.load(open(f"{KR_STATE}/forward_trades_kr_s16.json"))
    sig = s16.get("signals") or []
    by = {}
    for s in sig:
        d = (s.get("signal_date") or s.get("date") or "")[:10]
        by[d] = by.get(d, 0) + 1
    kr["s16_signals"] = {"total": len(sig), "by_date": dict(sorted(by.items())),
                         "last_signal_date": s16.get("last_signal_date"),
                         "last_run_at": s16.get("last_run_at")}
except Exception as e:
    kr["s16_signals"] = {"error": type(e).__name__, "msg": str(e)[:150]}
try:
    vcp = json.load(open(f"{KR_STATE}/forward_trades_kr_vcp.json"))
    sig = vcp.get("signals") or []
    by = {}
    for s in sig:
        d = (s.get("signal_date") or s.get("date") or "")[:10]
        by[d] = by.get(d, 0) + 1
    kr["vcp_signals"] = {"total": len(sig), "by_date": dict(sorted(by.items())),
                         "last_evaluated_date": vcp.get("last_evaluated_date")}
except Exception as e:
    kr["vcp_signals"] = {"error": type(e).__name__}
try:
    p86 = json.load(open("<WORKSPACE>/research/.p86_track_c/artifacts/rec_class.json"))
    kr["p86_rec_class_KR_S16"] = p86.get("sets", {}).get("KR_S16_signals", {}).get("KR")
except Exception as e:
    kr["p86_rec_class_KR_S16"] = {"error": type(e).__name__}
res["kr"] = kr
res["finished_at"] = now_iso()
json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
log(f"UP storm {len(storm)}회 중 실패 {len(fails)} · same_moment={res['same_moment']} · prod_reader={res['prod_reader'].get('mode') or res['prod_reader']}")
log("KR: " + json.dumps({k: (v if k != 'kr_1m' else {kk: v[kk] for kk in ('rows', 'max_ts_kst')})
                          for k, v in kr.items() if k in ('kr_1m', 's16_signals', 'vcp_signals')},
                         ensure_ascii=False)[:1200])
