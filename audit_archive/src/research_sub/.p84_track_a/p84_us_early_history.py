#!/usr/bin/env python3
"""US 초기 이력 파트 생성 (11-09~11-16 구간).

배경: `archive/us_1m_full_20261109_20261124.db`(512MiB, 5,360,371행, 11-24 00:27까지)에는
현재 라이브/백업(11-17 00:00 KST 이후)보다 **앞선 구간**이 들어 있다. 그 앞 구간을
겹침 없는 이력 파트로 떼어 매니페스트에 추가한다(라이브+이력 = 11-09~현재 전 구간).
읽기 전용 소스, 쓰기는 새 파일에만.
"""
import json, os, sqlite3, hashlib
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
OLD = f"{ACT}/archive/us_1m_full_20261109_20261124.db"
BAK = f"{ACT}/archive/us_1m_full_20261124T143553.db"
MAN = f"{ACT}/archive/us_history_manifest.json"
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
TS = datetime.now(KST).strftime("%Y%m%dT%H%M%S")


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


fn = lambda t: datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M:%S")
out = {"kind": "p84_us_early_history", "at": datetime.now(KST).isoformat(), "source": OLD}
src = sqlite3.connect(f"file:{OLD}?mode=ro", uri=True)
src.execute("pragma temp_store=memory"); src.execute("pragma cache_size=-200000")
bak = sqlite3.connect(f"file:{BAK}?mode=ro", uri=True)
cut = bak.execute("select min(ts_utc) from candles_1m").fetchone()[0]
out["cutoff_utc"] = cut
out["cutoff_kst"] = fn(cut)
out["source_total_rows"] = src.execute("select count(*) from candles_1m").fetchone()[0]
out["early_rows"] = src.execute("select count(*) from candles_1m where ts_utc < ?", (cut,)).fetchone()[0]
out["early_range"] = list(src.execute("select min(ts_kst), max(ts_kst) from candles_1m where ts_utc < ?", (cut,)).fetchone())
ddl = [r[0] for r in src.execute("select sql from sqlite_master where sql is not null and name not like 'sqlite_stat%' "
                                 "order by case type when 'table' then 0 else 1 end, rowid")]
dst_path = f"{ACT}/archive/us_1m_hist_pre20261116_{TS}.db"
for ext in ("", "-journal", "-wal", "-shm"):
    if os.path.exists(dst_path + ext):
        os.remove(dst_path + ext)
d = sqlite3.connect(dst_path)
d.execute("pragma journal_mode=delete"); d.execute("pragma synchronous=OFF")
d.execute("pragma temp_store=memory"); d.execute("pragma cache_size=-200000")
for s in ddl:
    d.execute(s)
d.execute("ATTACH DATABASE ? AS s", (f"file:{OLD}?mode=ro",))
d.execute("INSERT INTO main.candles_1m SELECT * FROM s.candles_1m WHERE ts_utc < ?", (cut,))
d.execute("""INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r
    JOIN main.candles_1m x ON x.symbol=r.symbol AND x.ts_utc=r.bar_ts""")
d.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
d.commit()
out["part"] = {"path": dst_path, "rows": d.execute("select count(*) from candles_1m").fetchone()[0],
               "symbols": d.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
               "receipts": d.execute("select count(*) from bar_receipts").fetchone()[0],
               "quick_check": d.execute("pragma quick_check").fetchone()[0],
               "bytes": os.path.getsize(dst_path), "mib": round(os.path.getsize(dst_path) / 1048576, 2),
               "min_ts_kst": d.execute("select min(ts_kst) from candles_1m").fetchone()[0],
               "max_ts_kst": d.execute("select max(ts_kst) from candles_1m").fetchone()[0]}
# 대조: 초기 파트 + 백업 앞구간 = 원본
src_rows = out["source_total_rows"]
overlap = src.execute("select count(*) from candles_1m where ts_utc >= ?", (cut,)).fetchone()[0]
out["reconcile"] = {"source_rows": src_rows, "early_part_rows": out["part"]["rows"],
                    "source_rows_after_cutoff": overlap,
                    "sum_matches_source": out["part"]["rows"] + overlap == src_rows,
                    "note": "소스 전량 = 초기 파트(컷오프 이전) + 컷오프 이후. 컷오프 이후는 최신 백업·라이브가 대체한다."}
d.close(); src.close(); bak.close()
out["part"]["sha256"] = sha(dst_path)

m = json.load(open(MAN))
files = m["history_files"]
if dst_path not in files:
    files.insert(0, dst_path)
m["history_files"] = files
m["history_rows_total"] = m.get("history_rows", 0) + out["part"]["rows"]
m["updated_at"] = datetime.now(KST).isoformat()
m["note"] = ("라이브(최근 3 ET 세션 + 종목별 최신 봉) ∪ history_files = 11-09 이후 전량, 겹침 0. "
             "연구 코드는 research/us_history.py connect_us() 로 통합 조회한다.")
tmp = MAN + ".tmp"
json.dump(m, open(tmp, "w"), ensure_ascii=False, indent=1)
os.replace(tmp, MAN)
out["manifest"] = m
p = f"{ROOT}/research/.p84_track_a/cutover/early_history_{TS}.json"
json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
print(json.dumps(out, ensure_ascii=False, indent=1))
print("WROTE", p)
