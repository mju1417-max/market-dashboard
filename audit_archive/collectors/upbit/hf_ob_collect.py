#!/usr/bin/env python3
"""업비트 **호가만** 고빈도(기본 15초 간격 4스냅숏) 수집기 → state/upbit_ob_hf.db

설계 근거
  · P107(research/reports/p107_upbit_micro_cross_section_20261129.md §7-1): 5분 스냅숏으로는
    실측 테이커 왕복비용(중앙 45bp·평균 53bp)을 넘길 진입 타이밍 정밀도가 나오지 않았다.
    → "수집 예산(회차 60초) 안에서 호가만 고빈도로 받는 분리 수집"이 필요하다.
  · 플랫폼 규약(skills/workspace-authoring/references/scheduled-actions.md): 한 액션의 회차 간격은
    최소 5분(체크가 있으면). `every: 1m` 은 지정할 수 없다(시스템 고정). 따라서 **5분 회차 안에서
    여러 스냅숏을 15초 간격으로 받는 것**이 플랫폼에서 가능한 최고 해상도다(회차 60초 상한).
  · 업비트 `/v1/orderbook` 은 **전종목(302마켓) 1회 호출**로 온다(실측 2026-11-29 06:19:
    820,762바이트·0.14~0.38초 keep-alive). 스냅숏 1회 = 요청 1회이므로 레이트리밋 부담이 없다
    (분당 0.8회 수준, 업비트 orderbook 그룹 600/분·기존 캔들 8rps 공용 버킷과 무관).

원칙
  · **AI 호출 0** — check.sh 가 직접 부르는 Python 단독 실행. 어떤 경우에도 회차를 열지 않는다(quiet).
  · 저장은 이 액션의 `state/upbit_ob_hf.db` **별도 파일**(upbit_micro.db·upbit_1m.db 와 분리 → 락 경합 0).
  · 스냅숏을 받으면 **즉시 커밋**한다(회차가 중간에 잘려도 앞 스냅숏은 남는다).
  · 호가가 비어 있는 마켓(최우선 매수/매도 0)은 행을 만들지 않는다(0 으로 채우지 않음).
  · 재실행·중복은 `PRIMARY KEY(market, ts)` + `INSERT OR IGNORE` 로 흡수한다.

스키마
  ob_hf(market, ts, ob_ms, ask1, bid1, ask1_sz, bid1_sz, spread_bp10,
        ask5_krw, bid5_krw, imb5_bp, imb_all_bp)
    · ts          : 이 스냅숏의 **수집 시각**(epoch 초). 한 스냅숏 = 모든 마켓이 같은 ts.
    · ob_ms       : 업비트가 응답에 실어 준 호가 시각(ms). 수집 시각과의 차이 = 시계·지연 실측.
    · ask1/bid1   : 최우선 매도/매수 가격(원). ask1_sz/bid1_sz = 그 1단 잔량(코인, REAL).
    · spread_bp10 : (ask1-bid1)/mid × 1e4 × 10  (micro_5m.spread_bp10 과 같은 단위 = bp×10).
    · ask5_krw/bid5_krw : 매도/매수 5단 원화 깊이(원).
    · imb5_bp     : 매수 5단 잔량 ÷ 매도 5단 잔량 × 1e4 (micro_5m.bar_top5_bp 와 같은 정의).
    · imb_all_bp  : total_bid_size ÷ total_ask_size × 1e4.
  snaps(snap_ts PRIMARY KEY, n_rows, n_miss, recv_s, http, err)
    · 스냅숏 단위 실행 기록(하루 1,152행 안팎). 공백(gap)·커버리지 계산의 원천.
  meta(key, value) — 누적 카운터·마지막 실행·실패 연속 횟수.

보관: 기본 7일(행 348,672/일 ≈ 25~27MB/일, 실측 77~84B/행). 04:00~04:09 회차와 320MiB 초과 시에만 정리한다.
"""
import argparse
import http.client
import json
import os
import signal
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
API_HOST = "api.upbit.com"
UA = "UpbitObHighFreq/1.0"
SCHEMA_VERSION = 1
SIZE_GUARD_MB = 320
STABLE = ("KRW-USDT", "KRW-USDC")
UNIVERSE_MAX_AGE_S = 1800     # 이보다 낡은 market_history.json 은 쓰지 않고 market/all 로 대체

_STOP = False


def _on_term(signum, frame):
    # check.sh 의 `timeout` 이 보내는 SIGTERM: 지금까지 받은 스냅숏은 이미 커밋되어 있다.
    global _STOP
    _STOP = True


def iso_kst(epoch):
    return datetime.fromtimestamp(epoch, KST).isoformat(timespec="seconds")


def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json_atomic(path, data):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def parse_iso_epoch(value):
    try:
        d = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        return d.timestamp()
    except Exception:
        return None


class Client:
    """keep-alive 연결 1개를 재사용하는 GET 클라이언트."""

    def __init__(self, timeout=6.0):
        self.timeout = timeout
        self.conn = None
        self.status = []          # 요청별 응답코드(관측성)
        self.net_errors = 0

    def close(self):
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None

    def get(self, path, timeout=None):
        last = None
        tmo = self.timeout if timeout is None else max(0.8, min(self.timeout, timeout))
        for attempt in (0, 1):
            try:
                if self.conn is None:
                    self.conn = http.client.HTTPSConnection(API_HOST, timeout=tmo)
                else:
                    try:
                        self.conn.sock.settimeout(tmo)
                    except Exception:
                        pass
                self.conn.request("GET", path, headers={
                    "Accept": "application/json",
                    "Accept-Encoding": "identity",
                    "User-Agent": UA,
                })
                resp = self.conn.getresponse()
                raw = resp.read()
                self.status.append(int(resp.status))
                if resp.status != 200:
                    raise ValueError("HTTP %s" % resp.status)
                return json.loads(raw.decode("utf-8"))
            except Exception as exc:
                last = exc
                self.close()
                if attempt == 1:
                    break
        self.net_errors += 1
        raise last if last else RuntimeError("request failed")


def _q(value, lo=None, hi=None):
    if value is None:
        return None
    try:
        v = int(round(float(value)))
    except (TypeError, ValueError):
        return None
    if lo is not None and v < lo:
        v = lo
    if hi is not None and v > hi:
        v = hi
    return v


def _f(value):
    if value is None:
        return None
    try:
        return round(float(value), 8)
    except (TypeError, ValueError):
        return None


def quote_rows(ob, ts):
    """`/v1/orderbook` 응답 → (rows, missing) — 최우선 호가가 없는 마켓은 행을 만들지 않는다."""
    rows = []
    missing = 0
    for x in ob or []:
        try:
            m = x["market"]
            u = x.get("orderbook_units") or []
            if not u:
                missing += 1
                continue
            b1 = float(u[0]["bid_price"])
            a1 = float(u[0]["ask_price"])
            if b1 <= 0 or a1 <= 0:
                missing += 1
                continue
            mid = (a1 + b1) / 2.0
            b5 = sum(float(d["bid_size"]) for d in u[:5])
            a5 = sum(float(d["ask_size"]) for d in u[:5])
            ball = float(x.get("total_bid_size") or 0.0)
            aall = float(x.get("total_ask_size") or 0.0)
            rows.append((
                m, ts, _q(x.get("timestamp"), 0),
                _q(a1), _q(b1), _f(u[0]["ask_size"]), _f(u[0]["bid_size"]),
                _q((a1 - b1) / mid * 1e4 * 10, 0, 1_000_000) if mid > 0 else None,
                _q(sum(float(d["ask_price"]) * float(d["ask_size"]) for d in u[:5])),
                _q(sum(float(d["bid_price"]) * float(d["bid_size"]) for d in u[:5])),
                _q(b5 / a5 * 1e4, 0, 1_000_000) if a5 > 0 else None,
                _q(ball / aall * 1e4, 0, 1_000_000) if aall > 0 else None,
            ))
        except Exception:
            missing += 1
            continue
    return rows, missing


def open_db(db_path):
    conn = sqlite3.connect(str(db_path), timeout=6.0, isolation_level=None)
    conn.execute("PRAGMA busy_timeout=6000")
    try:
        conn.execute("PRAGMA journal_mode=DELETE")   # WAL 미사용: 다른 도구의 읽기전용 열기(-shm) 호환
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS ob_hf (
        market TEXT NOT NULL,
        ts INTEGER NOT NULL,
        ob_ms INTEGER,
        ask1 INTEGER, bid1 INTEGER,
        ask1_sz REAL, bid1_sz REAL,
        spread_bp10 INTEGER,
        ask5_krw INTEGER, bid5_krw INTEGER,
        imb5_bp INTEGER, imb_all_bp INTEGER,
        PRIMARY KEY(market, ts)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS snaps (
        snap_ts INTEGER PRIMARY KEY,
        n_rows INTEGER, n_miss INTEGER, recv_s REAL, http TEXT, err TEXT
    )""")
    conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
    return conn


def meta_get(conn, key, default=None):
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def meta_set(conn, key, value):
    conn.execute("INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                 (key, str(value)))


def load_universe(state_dir, client):
    """(markets, source) — 수집 액션이 방금 쓴 market_history.json 을 우선 쓰고(추가 호출 0),
    20분 넘게 낡았거나 마켓이 100개 미만이면 `/v1/market/all` 로 직접 만든다(1회 호출)."""
    sib = (Path(state_dir).resolve().parent.parent / "📈-업비트-모의투자-분석" / "state"
           / "market_history.json")
    hist = read_json(sib, {}) or {}
    prev = hist.get("prev_snapshot") or {}
    age = None
    pt = parse_iso_epoch(hist.get("prev_time"))
    if pt:
        age = time.time() - pt
    if len(prev) >= 100 and age is not None and age <= UNIVERSE_MAX_AGE_S:
        return sorted(prev.keys()), "market_history(age=%ds)" % int(age)
    allm = client.get("/v1/market/all?isDetails=true")
    if not isinstance(allm, list) or not allm:
        raise ValueError("invalid market/all response")
    markets = sorted(m["market"] for m in allm
                     if isinstance(m, dict) and str(m.get("market", "")).startswith("KRW-")
                     and m.get("market_warning") != "CAUTION")
    if not markets:
        raise ValueError("no KRW markets")
    return markets, "api(%s)" % ("stale_history" if prev else "no_history")


def main(argv=None):
    ap = argparse.ArgumentParser(description="업비트 호가 고빈도(기본 15초×4) → state/upbit_ob_hf.db")
    ap.add_argument("--state-dir", default=str(Path(__file__).resolve().parent / "state"))
    ap.add_argument("--budget-s", type=float, default=52.0, help="내부 마감(초). check.sh timeout-4 로 넘긴다")
    ap.add_argument("--spacing", type=float, default=15.0, help="스냅숏 간격(초)")
    ap.add_argument("--snapshots", type=int, default=4, help="회차당 스냅숏 수")
    ap.add_argument("--retain-days", type=int, default=7)
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args(argv)

    t0 = time.monotonic()
    deadline = t0 + max(5.0, args.budget_s)
    state_dir = Path(args.state_dir).resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    db_path = state_dir / "upbit_ob_hf.db"
    spacing = max(1.0, float(args.spacing))
    n_want = max(1, int(args.snapshots))
    now = time.time()

    result = {
        "schema": SCHEMA_VERSION, "ok": False, "snaps_ok": 0, "snaps_planned": n_want,
        "rows": 0, "missing": 0, "elapsed_s": 0.0, "spacing_s": spacing,
        "universe": 0, "source": None, "http": {}, "http_429": 0, "net_errors": 0,
        "snap_ts": [], "skew_ms_p50": None, "errors": [], "fail_streak": 0,
        "db_bytes": 0, "rows_total": 0, "capped": 0,
    }

    client = Client(timeout=6.0)
    try:
        markets, source = load_universe(state_dir, client)
    except Exception as exc:
        result["errors"].append("universe:%s" % type(exc).__name__)
        result["elapsed_s"] = round(time.monotonic() - t0, 2)
        print(json.dumps(result, ensure_ascii=False))
        return 1
    result["universe"] = len(markets)
    result["source"] = source
    url = "/v1/orderbook?markets=" + ",".join(markets)

    try:
        conn = open_db(db_path)
    except Exception as exc:
        result["errors"].append("db_open:%s" % type(exc).__name__)
        result["elapsed_s"] = round(time.monotonic() - t0, 2)
        print(json.dumps(result, ensure_ascii=False))
        return 1

    skews = []
    for i in range(n_want):
        if _STOP:
            result["errors"].append("sigterm")
            break
        want_at = t0 + i * spacing
        wait = want_at - time.monotonic()
        if wait > 0:
            # 남은 시간이 모자라면 다음 스냅숏을 걸지 않는다(회차 60초 상한 보호).
            if time.monotonic() + wait > deadline - 3.0:
                result["capped"] += 1
                break
            time.sleep(wait)
        if time.monotonic() > deadline - 3.0:
            result["capped"] += 1
            break
        ts = int(time.time())
        t_req = time.monotonic()
        recv_ms = int(time.time() * 1000)
        try:
            ob = client.get(url, timeout=min(5.0, max(1.5, deadline - time.monotonic())))
            rows, missing = quote_rows(ob, ts)
            if not rows:
                raise ValueError("empty orderbook")
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                "INSERT OR IGNORE INTO ob_hf (market, ts, ob_ms, ask1, bid1, ask1_sz, bid1_sz,"
                " spread_bp10, ask5_krw, bid5_krw, imb5_bp, imb_all_bp)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
            ob_ms = sorted(r[2] for r in rows if r[2])
            if ob_ms:
                skews.append(recv_ms - ob_ms[len(ob_ms) // 2])
            conn.execute("INSERT OR REPLACE INTO snaps (snap_ts, n_rows, n_miss, recv_s, http, err)"
                         " VALUES (?,?,?,?,?,?)",
                         (ts, len(rows), missing, round(time.monotonic() - t_req, 3),
                          ",".join(str(s) for s in client.status[-1:]) or "-", None))
            conn.execute("COMMIT")
            result["snaps_ok"] += 1
            result["rows"] += len(rows)
            result["missing"] += missing
            result["snap_ts"].append(ts)
        except Exception as exc:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            msg = "%s:%s" % (type(exc).__name__, str(exc)[:60])
            result["errors"].append("snap%d:%s" % (i, msg))
            try:
                conn.execute("INSERT OR REPLACE INTO snaps (snap_ts, n_rows, n_miss, recv_s, http, err)"
                             " VALUES (?,?,?,?,?,?)",
                             (ts, 0, 0, round(time.monotonic() - t_req, 3),
                              ",".join(str(s) for s in client.status[-1:]) or "-", msg[:120]))
            except Exception:
                pass
    client.close()
    if skews:
        skews.sort()
        result["skew_ms_p50"] = skews[len(skews) // 2]
    for s in client.status:
        result["http"][str(s)] = result["http"].get(str(s), 0) + 1
    result["http_429"] = result["http"].get("429", 0)
    result["net_errors"] = client.net_errors

    # ── 누적·상태 갱신 ──────────────────────────────────────────────────────
    try:
        prev_rows = int(meta_get(conn, "rows_total", 0) or 0)
        prev_snaps = int(meta_get(conn, "snaps_total", 0) or 0)
        prev_streak = int(meta_get(conn, "fail_streak", 0) or 0)
        streak = 0 if result["snaps_ok"] else prev_streak + 1
        meta_set(conn, "rows_total", prev_rows + result["rows"])
        meta_set(conn, "snaps_total", prev_snaps + result["snaps_ok"])
        meta_set(conn, "fail_streak", streak)
        meta_set(conn, "schema_version", SCHEMA_VERSION)
        meta_set(conn, "last_run_at", iso_kst(int(now)))
        if result["snaps_ok"]:
            meta_set(conn, "last_ok_at", iso_kst(max(result["snap_ts"])))
            meta_set(conn, "spacing_s", spacing)
            meta_set(conn, "snapshots_per_run", n_want)
        result["fail_streak"] = streak
        conn.execute("DELETE FROM snaps WHERE snap_ts < ?", (int(now) - 31 * 86400,))

        # 보관 정리: 04:00~04:09 회차에 하루 1번, 또는 파일이 380MiB 를 넘으면 매번.
        kst = datetime.fromtimestamp(now, KST)
        size = db_path.stat().st_size if db_path.exists() else 0
        prune_now = (kst.hour == 4 and kst.minute < 10) or size > SIZE_GUARD_MB * 1024 * 1024
        keep = args.retain_days
        if prune_now:
            if size > SIZE_GUARD_MB * 1024 * 1024:
                keep = max(3, min(keep, 7))
                result["errors"].append("prune:size_guard")
            before = conn.total_changes
            conn.execute("DELETE FROM ob_hf WHERE ts < ?", (int(now) - keep * 86400,))
            meta_set(conn, "last_prune_at", iso_kst(int(now)))
            meta_set(conn, "last_prune_deleted", conn.total_changes - before)
            meta_set(conn, "retain_days", keep)
        result["rows_total"] = prev_rows + result["rows"]
        result["db_bytes"] = db_path.stat().st_size if db_path.exists() else 0

        # 관측용 요약 — 갭·커버리지·최근 실행.
        snaps_total = prev_snaps + result["snaps_ok"]
        cut24 = int(now) - 86400
        s24 = conn.execute("SELECT COUNT(*) FROM snaps WHERE snap_ts >= ? AND n_rows > 0",
                           (cut24,)).fetchone()[0]
        r24 = conn.execute("SELECT COUNT(*) FROM ob_hf WHERE ts >= ?", (cut24,)).fetchone()[0]
        recent = [int(r[0]) for r in conn.execute(
            "SELECT snap_ts FROM snaps WHERE n_rows > 0 ORDER BY snap_ts DESC LIMIT 400").fetchall()]
        gaps = [recent[i] - recent[i + 1] for i in range(len(recent) - 1)] if len(recent) > 1 else []
        gap_max = max(gaps) if gaps else None
        gap_at = None
        if gaps:
            k = gaps.index(gap_max)
            gap_at = [iso_kst(recent[k + 1]), iso_kst(recent[k])]
        result["gap_max_s"] = gap_max
        theoretical = int(86400.0 / 300.0) * n_want    # 5분 회차 288회 × 회차당 스냅숏 수
        stats = {
            "schema": SCHEMA_VERSION,
            "generated_at": iso_kst(int(now)),
            "db": "state/upbit_ob_hf.db",
            "db_bytes": result["db_bytes"],
            "rows_total": result["rows_total"],
            "snaps_total": snaps_total,
            "spacing_s": spacing,
            "snapshots_per_run": n_want,
            "universe": len(markets),
            "universe_source": source,
            "recent_snap_gap_max_s": gap_max,
            "recent_snap_gap_at": gap_at,
            "snaps_24h": s24,
            "rows_24h": r24,
            "coverage_24h_pct": round(100.0 * s24 / theoretical, 2) if theoretical else None,
            "retain_days": int(meta_get(conn, "retain_days", args.retain_days) or args.retain_days),
            "fail_streak": streak,
            "last_run": {
                "snap_ts": result["snap_ts"], "snaps_ok": result["snaps_ok"],
                "snaps_planned": n_want, "rows": result["rows"], "missing": result["missing"],
                "elapsed_s": round(time.monotonic() - t0, 2), "http": result["http"],
                "http_429": result["http_429"], "net_errors": result["net_errors"],
                "skew_ms_p50": result["skew_ms_p50"], "capped": result["capped"],
                "errors": result["errors"],
            },
        }
        write_json_atomic(state_dir / "upbit_ob_hf_stats.json", stats)
        conn.close()
    except Exception as exc:
        result["errors"].append("finalize:%s" % type(exc).__name__)
        try:
            conn.close()
        except Exception:
            pass

    try:
        with open(state_dir / "hf_ob.log", "a", encoding="utf-8") as fh:
            fh.write("%s\tsnaps=%d/%d\trows=%d\tmiss=%d\t%.1fs\t429=%d\tgap_max=%s\t%s\n" % (
                iso_kst(int(now)), result["snaps_ok"], n_want, result["rows"], result["missing"],
                time.monotonic() - t0, result["http_429"],
                (str(result.get("gap_max_s")) if result.get("gap_max_s") else "-"),
                ",".join(result["errors"]) or "ok"))
        if datetime.fromtimestamp(now, KST).minute == 0:
            p = state_dir / "hf_ob.log"
            lines = p.read_text(encoding="utf-8").splitlines()[-600:]
            p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception:
        pass

    result["ok"] = result["snaps_ok"] > 0
    result["elapsed_s"] = round(time.monotonic() - t0, 2)
    if not args.quiet and result["errors"]:
        print("errors: %s" % ",".join(result["errors"]), file=sys.stderr)
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    try:
        signal.signal(signal.SIGTERM, _on_term)
        signal.signal(signal.SIGINT, _on_term)
    except Exception:
        pass
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception as exc:      # 어떤 예외도 check.sh 종료코드를 흔들지 않는다(호출부가 처리)
        print(json.dumps({"schema": SCHEMA_VERSION, "ok": False,
                          "error": "%s:%s" % (type(exc).__name__, str(exc)[:160])}, ensure_ascii=False))
        sys.exit(1)
