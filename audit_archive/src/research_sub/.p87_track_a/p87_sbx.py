#!/usr/bin/env python3
"""87차 트랙A — 절체 격리 시험(샌드박스) 준비·주입·최종 검증.

운영 경로는 읽기만 한다(라이브는 sqlite backup API 로 사본 생성, 아카이브 부품은 매니페스트에서
읽기 전용으로 참조). 새 부품·라이브 교체는 전부 `research/.p87_track_a/sbx/` 안에서만 일어난다.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
PROD = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
W = f"{ROOT}/research/.p87_track_a"
SBX = f"{W}/sbx"
SBX_STATE = f"{SBX}/state"


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def sha(p, bs=1 << 22):
    import hashlib
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def setup():
    """샌드박스 state 디렉터리 구성(운영 읽기 전용)."""
    if os.path.exists(SBX):
        shutil.rmtree(SBX)
    os.makedirs(f"{SBX_STATE}/archive", exist_ok=True)
    # 1) 작은 상태 파일 복사(수집기와 같은 환경을 만든다)
    for fn in sorted(os.listdir(PROD)):
        p = f"{PROD}/{fn}"
        if not os.path.isfile(p):
            continue
        if fn.endswith(".db"):
            continue          # us_1m.db 는 별도 스냅숏, knowledge/rec_ledger 는 수집기 대상 아님
        shutil.copy2(p, f"{SBX_STATE}/{fn}")
    # 2) 라이브 일관 스냅숏
    src = sqlite3.connect(f"file:{PROD}/us_1m.db?mode=ro", uri=True, timeout=180)
    src.execute("pragma busy_timeout=180000")
    t0 = time.time()
    dst = sqlite3.connect(f"{SBX_STATE}/us_1m.db")
    dst.execute("pragma journal_mode=delete")
    src.backup(dst, pages=8192)
    dst.close()
    sec = round(time.time() - t0, 2)
    snap = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"), "seconds": sec,
            "bytes": os.path.getsize(f"{SBX_STATE}/us_1m.db"),
            "rows": src.execute("select count(*) from candles_1m").fetchone()[0],
            "watermark": src.execute("select max(ts_utc) from candles_1m").fetchone()[0]}
    src.close()
    # 3) 매니페스트: 기존 부품은 운영 파일을 읽기 전용으로 참조(복사하지 않음, 삭제·수정 없음)
    man = json.load(open(f"{PROD}/archive/us_history_manifest.json"))
    sman = dict(man)
    sman["live"] = f"{SBX_STATE}/us_1m.db"
    sman["history_files"] = [p for p in man["history_files"] if os.path.exists(p)]
    sman["note"] = "87차 트랙A 격리 시험용 매니페스트: 기존 부품은 운영 파일을 읽기 전용 참조."
    json.dump(sman, open(f"{SBX_STATE}/archive/us_history_manifest.json", "w"), ensure_ascii=False, indent=1)
    # 4) 수집기 사본(chceck.sh) + research 심링크: 교체 후 '첫 정상 수집' 시험용
    os.makedirs(f"{SBX}/check/state", exist_ok=True)
    shutil.copy2(f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh", f"{SBX}/check/check.sh")
    os.chmod(f"{SBX}/check/check.sh", 0o755)
    link = f"{SBX}/research"
    if os.path.islink(link) or os.path.exists(link):
        os.remove(link) if os.path.islink(link) else None
    os.symlink(f"{ROOT}/research", link)
    # 수집기가 쓰는 state 는 샌드박스 state 를 가리키게 한다
    if os.path.islink(f"{SBX}/check/state") or os.path.exists(f"{SBX}/check/state"):
        shutil.rmtree(f"{SBX}/check/state", ignore_errors=True)
    os.symlink(SBX_STATE, f"{SBX}/check/state")
    json.dump({"snapshot": snap, "manifest": sman}, open(f"{SBX}/setup.json", "w"), ensure_ascii=False, indent=1)
    log(f"setup done: snapshot {snap['bytes']/2**20:.1f}MiB {sec}s rows={snap['rows']} wm={snap['watermark']}")
    log(f"  history parts 참조: {len(sman['history_files'])}개(운영 파일, 읽기 전용)")


def inject(tag, n, base=None, symbol="SIM87", after_merge=False, nsym=20):
    """샌드박스 라이브에 '수집기 유입'을 주입한다(스냅숏 이후 새 봉).

    봉 시각은 **이미 수집된 마지막 봉 + 1분부터** 1분 간격으로 올리고, 종목을 nsym 개로 나눠
    ET 날짜가 새 세션으로 넘어가지 않게 한다(세션 유지 = 분할 계획이 흔들리지 않게).
    """
    db = f"{SBX_STATE}/us_1m.db"
    c = sqlite3.connect(db, timeout=60)
    if base is None:
        base = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    ins = 0
    for i in range(n):
        ts = int(base) + (i // nsym + 1) * 60
        sym = f"{symbol}{i % nsym:02d}"
        cur = c.execute("INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) "
                        "VALUES (?,?,?,?,?,?,?,?)",
                        (sym, ts, datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                         1.0 + i * 1e-4, 1.1, 0.9, 1.05 + i * 1e-4, 100 + i))
        ins += cur.rowcount
        c.execute("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)",
                  (sym, ts, int(time.time())))
    c.commit()
    rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    mx = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    c.close()
    rec = {"inject": tag, "requested": n, "inserted": ins, "symbol": symbol, "base_ts": int(base),
           "max_ts_utc": mx, "rows_after": rows,
           "at_kst": datetime.now(KST).isoformat(timespec="seconds"), "after_merge": after_merge}
    with open(f"{SBX}/injections.jsonl", "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    log(f"inject[{tag}] +{ins}/{n} rows ({symbol}) base={base} rows_now={rows}")
    return rec


def final():
    """최종 검증: 주입분 전부 존재·손실 0·통합 조회·중복 키."""
    man = json.load(open(f"{SBX_STATE}/archive/us_history_manifest.json"))
    live = f"{SBX_STATE}/us_1m.db"
    old = None
    for fn in sorted(os.listdir(f"{SBX_STATE}/archive")):
        if fn.startswith("us_1m_precutover_") and fn.endswith(".db"):
            old = f"{SBX_STATE}/archive/{fn}"
    injs = [json.loads(l) for l in open(f"{SBX}/injections.jsonl")] if os.path.exists(f"{SBX}/injections.jsonl") else []
    expected = [i for i in injs]
    c = sqlite3.connect(f"file:{live}?mode=ro", uri=True, timeout=180)
    c.execute("pragma temp_store=memory"); c.execute("pragma cache_size=-200000")
    out = {"live": {}, "injections": injs}
    out["live"]["bytes"] = os.path.getsize(live)
    out["live"]["mib"] = round(out["live"]["bytes"] / 1048576, 3)
    out["live"]["rows"] = c.execute("select count(*) from candles_1m").fetchone()[0]
    out["live"]["symbols"] = c.execute("select count(distinct symbol) from candles_1m").fetchone()[0]
    out["live"]["receipts"] = c.execute("select count(*) from bar_receipts").fetchone()[0]
    out["live"]["max_ts_kst"] = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    out["live"]["quick_check"] = c.execute("pragma quick_check").fetchone()[0]
    out["live"]["per_et_date"] = {r[0]: r[1] for r in c.execute(
        "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}
    # 주입분 존재
    per = []
    for i in injs:
        n = c.execute("select count(*) from candles_1m where symbol=?", (i["symbol"],)).fetchone()[0]
        per.append({"symbol": i["symbol"], "in_live": n, "expected": i["requested"]})
    out["injected_in_live"] = per
    # 옛 라이브 대비 손실 0
    if old:
        c.execute("ATTACH DATABASE ? AS o", (f"file:{old}?mode=ro",))
        out["old_live"] = {"path": old, "rows": c.execute("select count(*) from o.candles_1m").fetchone()[0]}
        out["lost_vs_old_live_only"] = c.execute(
            "select count(*) from o.candles_1m x where not exists (select 1 from main.candles_1m y "
            "where y.symbol=x.symbol and y.ts_utc=x.ts_utc)").fetchone()[0]
        out["lost_vs_old_live_incl_archive"] = c.execute(
            "select count(*) from o.candles_1m x where not exists (select 1 from main.candles_1m y "
            "where y.symbol=x.symbol and y.ts_utc=x.ts_utc) and not exists "
            "(select 1 from hist.candles_1m z where z.symbol=x.symbol and z.ts_utc=x.ts_utc)"
        ).fetchone()[0] if c.execute("ATTACH DATABASE ? AS hist", (f"file:{[p for p in man['history_files'] if 'pre' in p][-1]}?mode=ro",)) is not None else None
        out["old_live_cutoff_et_rows_moved"] = c.execute(
            "select count(*) from o.candles_1m x where x.ts_utc < (select min(ts_utc) from main.candles_1m "
            "where ts_utc >= (select min(ts_utc) from main.candles_1m))").fetchone()[0]
        c.execute("DETACH DATABASE hist") if "hist" in [r[1] for r in c.execute("pragma database_list")] else None
    c.close()

    # 통합 조회(라이브 ∪ 부품) — us_history 규칙
    import sys
    sys.path.insert(0, f"{ROOT}/research")
    n = len(man["history_files"])
    con = sqlite3.connect(f"file:{live}?mode=ro", uri=True, timeout=180)
    con.execute("pragma temp_store=memory"); con.execute("pragma cache_size=-200000")
    for i, f in enumerate(man["history_files"]):
        con.execute(f"ATTACH DATABASE ? AS h{i}", (f"file:{f}?mode=ro",))

    def newer(i):
        return "".join(f" AND NOT EXISTS (SELECT 1 FROM h{j}.candles_1m d WHERE d.symbol=v.symbol "
                       f"AND d.ts_utc=v.ts_utc)" for j in range(i + 1, n))

    parts = [f"SELECT v.symbol,v.ts_utc FROM h{i}.candles_1m v WHERE 1{newer(i)}" for i in range(n)]
    con.execute("CREATE TEMP VIEW all_keys AS SELECT symbol,ts_utc FROM main.candles_1m UNION ALL "
                f"SELECT v.symbol,v.ts_utc FROM ({' UNION ALL '.join(parts)}) v "
                "WHERE NOT EXISTS (SELECT 1 FROM main.candles_1m m WHERE m.symbol=v.symbol AND m.ts_utc=v.ts_utc)")
    out["union_rows"] = con.execute("select count(*) from all_keys").fetchone()[0]
    out["union_duplicates"] = con.execute("select count(*) from (select symbol,ts_utc,count(*) n "
                                          "from all_keys group by 1,2 having n>1)").fetchone()[0]
    out["part_rows"] = [dict(zip(("path", "rows"), r)) for r in
                        [(f, con.execute(f"select count(*) from h{i}.candles_1m").fetchone()[0])
                         for i, f in enumerate(man["history_files"])]]
    con.close()
    json.dump(out, open(f"{SBX}/final.json", "w"), ensure_ascii=False, indent=1)
    log(f"final: live {out['live']['mib']}MiB rows={out['live']['rows']} union={out['union_rows']} "
        f"union_dup={out['union_duplicates']} lost_only={out.get('lost_vs_old_live_only')} "
        f"lost_all={out.get('lost_vs_old_live_incl_archive')}")
    return out


def collector_test():
    """샌드박스에서 실제 수집기 1회 실행(첫 정상 수집 시험). US_TEST_MODE=1 로 발송·전진장부 차단."""
    import subprocess
    env = dict(os.environ, US_STATE_DIR=f"{SBX_STATE}", US_FORCE_RUN="1", US_TEST_MODE="1",
               US_RESEARCH_DIR=f"{SBX}/research")
    db = f"{SBX_STATE}/us_1m.db"
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=60)
    before = {"rows": c.execute("select count(*) from candles_1m").fetchone()[0],
              "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
              "max_ts": c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
              "bytes": os.path.getsize(db),
              "sha": sha(db)}
    c.close()
    t0 = time.time()
    p = subprocess.run(["sh", f"{SBX}/check/check.sh"], cwd=f"{SBX}/check", env=env,
                       capture_output=True, text=True, timeout=180)
    sec = round(time.time() - t0, 1)
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=60)
    after = {"rows": c.execute("select count(*) from candles_1m").fetchone()[0],
             "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
             "max_ts": c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
             "bytes": os.path.getsize(db),
             "symbols_max": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
             "qc": c.execute("pragma quick_check").fetchone()[0],
             "dup_keys": c.execute("select count(*) from (select symbol,ts_utc,count(*) n from candles_1m "
                                   "group by 1,2 having n>1)").fetchone()[0]}
    new_rows = c.execute("select count(*) from candles_1m where ts_utc > ?", (before["max_ts"],)).fetchone()[0]
    c.close()
    rec = {"exit_code": p.returncode, "seconds": sec, "stdout_tail": p.stdout[-1500:],
           "stderr_tail": p.stderr[-800:], "before": before, "after": after,
           "new_rows_beyond_prev_max": new_rows,
           "receipts_added": after["receipts"] - before["receipts"],
           "rows_added": after["rows"] - before["rows"],
           "at_kst": datetime.now(KST).isoformat(timespec="seconds")}
    json.dump(rec, open(f"{SBX}/collector_test.json", "w"), ensure_ascii=False, indent=1)
    log(f"collector rc={p.returncode} {sec}s rows {before['rows']}→{after['rows']} "
        f"rec {before['receipts']}→{after['receipts']} new_beyond_max={new_rows} dup={after['dup_keys']} qc={after['qc']}")
    return rec


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["setup", "inject", "final", "collector"])
    ap.add_argument("--rows", type=int, default=600)
    ap.add_argument("--tag", default="A")
    ap.add_argument("--symbol", default="SIM87A")
    a = ap.parse_args()
    if a.action == "setup":
        setup()
    elif a.action == "inject":
        inject(a.tag, a.rows, symbol=a.symbol)
    elif a.action == "final":
        final()
    elif a.action == "collector":
        collector_test()
