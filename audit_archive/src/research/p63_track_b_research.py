#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
63차 트랙B 연구 — 항목 4 · 5 · 6 · 9 일부
================================================================
(4) 업비트 **공식** 무료 장기 데이터(Historical Market Data + Open API 캔들) 조사 및
    소규모 표본(3종목 · BTC/BTT/PIEVERSE) 실측 검증:
    제공 기간·형식·크기·누락률·`acc_trade_price` 정확성, 무거래/수집실패/거래정지/
    상장전/상장폐지/심볼변경 구분 가능성, 생존편향(상장폐지 누락) 실측, 해시·버전 기록 체계.
(5·9) `WATCH_P61_FROZEN`(무변경) 선행 탐지력의 국면별 검증:
    6대 선행 특징군 vs 같은 시각·유동성·국면 대조군, 선행시간과 수익기회 분리,
    사건(+5%) 외 +1~3%·지속추세·스파이크·하락반전 결과 분리.
(6) 제62차 OOS 30분 executed 51건 분해: 최고 1건/상위 3건/반복종목/거래일/에피소드 단위
    제외 영향, 성공 vs 같은 시각 실패 비교 → **차기 검증용 가설만**(같은 51건 재평가로
    새 전략 성공 주장 금지).

[경계]
- 읽기 전용: 운영 수집기 DB(mode=ro), `.p62_causal/` 텐서·원장, `.p61_track_a/` 동결 WATCH.
- 쓰기: `research/p63_track_b_research.py`, `research/verify_p63_track_b.py`,
        `research/.p63_track_b/`, 보고서·요약·검증 JSON.
- 자동주문 0 · REST 주문 0 · 신규 예약 0 · 원시 데이터 삭제 0 · 트랙A 영역 미접근.

실행:
  python3 research/p63_track_b_research.py --stage data
  python3 research/p63_track_b_research.py --stage watch
  python3 research/p63_track_b_research.py --stage decomp
  python3 research/p63_track_b_research.py --stage all
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import sqlite3
import statistics
import time
import urllib.error
import urllib.request
import warnings
import zipfile
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

warnings.filterwarnings("ignore")

ROOT = Path("<WORKSPACE>")
RES = ROOT / "research"
OUT = RES / ".p63_track_b"
SAMPLE = OUT / "upbit_sample"
DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P62 = RES / ".p62_causal"
KST = timezone(timedelta(hours=9))

BRIEF_DATE = "20261122"


def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def kst(ts) -> str:
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def r4(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    if not math.isfinite(v):
        return None
    return round(v, d)


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def jload(p: Path, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def http_json(url: str, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": "p63-track-b/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, json.loads(r.read())


def http_code(url: str, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": "p63-track-b/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return None


# ══════════════════════════════════════════════════════════════════════
# 항목 4 — 업비트 공식 장기 데이터
# ══════════════════════════════════════════════════════════════════════
HIST = "https://www.upbit.com/historical_data/download?prefix="
CRIX = "https://crix-data.upbit.com/candle"
API = "https://api.upbit.com/v1"

SAMPLE_PLAN = [
    # (market, unit, date, why)
    ("KRW-BTC", "day", "20171024", "공식 파일 데이터 최초일(일봉)"),
    ("KRW-BTC", "day", "20261120", "현재 구간 일봉(1분 합계와 대조)"),
    ("KRW-BTC", "1m", "20261120", "유동성 최상위 · 1분 완전성"),
    ("KRW-BTC", "1m", "20261110", "유동성 최상위 · 다른 날짜"),
    ("KRW-BTT", "1m", "20261120", "저유동성 · 무거래 결측 실측"),
    ("KRW-BTT", "1m", "20261110", "저유동성 · 다른 날짜"),
    ("KRW-PIEVERSE", "1m", "20260420", "신규 상장일 경계"),
    ("KRW-PIEVERSE", "1m", "20261120", "신규 종목 현재 구간"),
    ("KRW-PIEVERSE", "day", "20260420", "신규 상장일 일봉"),
]

CRIX_FNAME = {"day": "candle-day", "1m": "candle-1m"}


def crix_url(mk: str, unit: str, date: str) -> str:
    return f"{CRIX}/{mk}/daily/{unit}/{date[:4]}/{mk}_{CRIX_FNAME[unit]}_{date}.zip"


def read_candle_zip(path: Path):
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        if len(names) != 1:
            raise RuntimeError(f"unexpected zip members {names}")
        raw = z.read(names[0]).decode("utf-8")
    rows = list(csv.DictReader(io.StringIO(raw)))
    return names[0], rows


def ensure_sample(mk: str, unit: str, date: str, log: list) -> dict:
    """공식 파일 1개 + .checksum 만 내려받는다(대량 다운로드 금지)."""
    u = crix_url(mk, unit, date)
    local = SAMPLE / Path(u).name
    SAMPLE.mkdir(parents=True, exist_ok=True)
    rec = {"market": mk, "unit": unit, "date": date, "url": u, "file": str(local)}
    if not local.exists():
        req = urllib.request.Request(u, headers={"User-Agent": "p63-track-b/1.0"})
        with urllib.request.urlopen(req, timeout=60) as r:
            local.write_bytes(r.read())
        log.append(f"downloaded {local.name} {local.stat().st_size}B")
    chk_local = Path(str(local) + ".checksum")
    if not chk_local.exists():
        cu = u + ".checksum"
        req = urllib.request.Request(cu, headers={"User-Agent": "p63-track-b/1.0"})
        with urllib.request.urlopen(req, timeout=60) as r:
            chk_local.write_bytes(r.read())
        log.append(f"downloaded {chk_local.name}")
    src = chk_local.read_text().strip().split()[0].lower()
    got = sha256_file(local)
    name, rows = read_candle_zip(local)
    rec.update({"bytes": local.stat().st_size, "sha256": got, "checksum_file": src,
                "checksum_match": got == src, "members": name, "rows": len(rows),
                "columns": list(rows[0].keys()) if rows else []})
    return rec


def day_bounds_kst(day: str):
    t0 = datetime.strptime(day, "%Y%m%d").replace(tzinfo=timezone.utc)
    return int(t0.timestamp()), int((t0 + timedelta(days=1)).timestamp())


def db_span():
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        return con.execute("select min(ts_utc), max(ts_utc) from candles_1m").fetchone()
    finally:
        con.close()


def db_minutes(mk: str, day: str):
    """운영 수집기 DB의 하루치 1분봉(읽기 전용)."""
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "select ts_utc,open,high,low,close,volume,trade_price from candles_1m "
            "where market=? and ts_utc like ? order by ts_utc", (mk, day[:4] + "-" + day[4:6] + "-" + day[6:] + "%")
        ).fetchall()
    finally:
        con.close()
    return {r[0]: r for r in rows}


def stage_data(verbose=True) -> dict:
    t0 = time.monotonic()
    log: list[str] = []
    OUT.mkdir(parents=True, exist_ok=True)

    # ---- 1) 공식 제공처 조사 ----------------------------------------
    st, mkt = http_json(f"{API}/market/all?is_details=true")
    api_krw = sorted(x["market"] for x in mkt if x["market"].startswith("KRW-"))
    mkt_snapshot_sha = hashlib.sha256(
        json.dumps(mkt, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    log.append(f"market/all: {len(mkt)} markets ({len(api_krw)} KRW) sha={mkt_snapshot_sha[:12]}")

    # 제공 기간 실측(종목별 최초 일봉)
    def first_day(mk: str):
        to = None
        earliest = None
        reqs = 0
        for _ in range(60):
            u = f"{API}/candles/days?market={mk}&count=200" + (f"&to={to}" if to else "")
            try:
                st, b = http_json(u)
            except urllib.error.HTTPError as e:
                return {"market": mk, "status": e.code, "first": None, "requests": reqs}
            reqs += 1
            if not b:
                break
            earliest = b[-1].get("candle_date_time_kst")
            to = earliest
            if len(b) < 200:
                break
        return {"market": mk, "status": 200, "first_kst": earliest, "requests": reqs, "step": 200}

    periods = {}
    for mk in ("KRW-BTC", "KRW-BTT", "KRW-PIEVERSE"):
        periods[mk] = first_day(mk)

    # 1분 캔들 API 깊이(빈 응답이 나오는 지점 탐색 — 요청 소수)
    m1_depth = {}
    for probe in ("2017-10-01T00:00:00", "2017-10-24T00:00:00", "2018-01-01T00:00:00"):
        try:
            st, b = http_json(f"{API}/candles/minutes/1?market=KRW-BTC&count=2&to={probe}")
            m1_depth[probe] = {"status": st, "n": len(b),
                               "first": b[0].get("candle_date_time_kst") if b else None}
        except urllib.error.HTTPError as e:
            m1_depth[probe] = {"status": e.code, "n": 0, "first": None}
    log.append(f"m1 depth probes {m1_depth}")

    # 상장폐지·심볼변경 실측
    def probe_market(mk: str):
        out = {"market": mk}
        try:
            st, b = http_json(f"{API}/candles/days?market={mk}&count=1")
            out["api_status"] = st
            out["api_last"] = b[0].get("candle_date_time_kst") if b else None
        except urllib.error.HTTPError as e:
            out["api_status"] = e.code
        out["hist_file_status"] = http_code(
            f"{CRIX}/{mk}/daily/day/2026/{mk}_candle-day_20261110.zip")
        out["in_current_market_list"] = mk in api_krw
        return out

    delisted = [probe_market(m) for m in
                ("KRW-LUNA2", "KRW-SOLO", "KRW-NU", "KRW-TRON", "KRW-SOPH", "KRW-ZIL")]
    renames = [probe_market(m) for m in ("KRW-FCT", "KRW-FCT2", "KRW-MET", "KRW-MET2")]
    for r in renames:
        if r.get("in_current_market_list"):
            r["first"] = first_day(r["market"])
    log.append("delisted probes done")

    # ---- 2) 소규모 표본 실측 ----------------------------------------
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    db_mks = sorted(r[0] for r in con.execute("select distinct market from candles_1m"))
    con.close()
    span = db_span()
    samples = []
    for mk, unit, date, why in SAMPLE_PLAN:
        rec = ensure_sample(mk, unit, date, log)
        rec["why"] = why
        # 행 수 / 기대 분 수 / 누락률
        if unit == "1m":
            expect = 1440
            rec["expected"] = expect
            rec["missing"] = expect - rec["rows"]
            rec["missing_pct"] = r4(100.0 * (expect - rec["rows"]) / expect, 2)
            name, rows = read_candle_zip(Path(rec["file"]))
            acc = [float(r["acc_trade_price"]) for r in rows if r.get("acc_trade_price") not in (None, "")]
            rec["acc_trade_price_rows"] = len(acc)
            rec["acc_trade_price_null"] = rec["rows"] - len(acc)
            rec["acc_trade_price_sum"] = r4(sum(acc), 2)
            rec["acc_trade_volume_sum"] = r4(sum(float(r["acc_trade_volume"]) for r in rows), 6)
            rec["first_utc"] = rows[0]["date_time_utc"]
            rec["last_utc"] = rows[-1]["date_time_utc"]
            # acc_trade_price 의미 검증: 거래대금/거래량 = VWAP ≈ 종가
            vw = [(float(r["acc_trade_price"]) / float(r["acc_trade_volume"]), float(r["close"]))
                  for r in rows if float(r["acc_trade_volume"]) > 0]
            if vw:
                rel = [abs(a - b) / max(b, 1e-12) for a, b in vw]
                rec["vwap_vs_close_median_reldev"] = r4(float(np.median(rel)), 6)
                rec["vwap_vs_close_p95_reldev"] = r4(float(np.percentile(rel, 95)), 6)
            # 분 연속성: 가장 긴 공백
            ts = [datetime.strptime(r["date_time_utc"], "%Y-%m-%dT%H:%M:%S") for r in rows]
            gaps = [(ts[i + 1] - ts[i]).total_seconds() / 60.0 - 1 for i in range(len(ts) - 1)]
            rec["max_gap_min"] = int(max(gaps)) if gaps else 0
            rec["gap_blocks_ge_30m"] = int(sum(1 for g in gaps if g >= 30))
        else:
            rec["expected"] = 1
            rec["missing"] = 0
            name, rows = read_candle_zip(Path(rec["file"]))
            rec["acc_trade_price_sum"] = float(rows[0]["acc_trade_price"]) if rows else None
            rec["acc_trade_volume_sum"] = float(rows[0]["acc_trade_volume"]) if rows else None
            rec["first_utc"] = rows[0]["date_time_utc"] if rows else None
        # 운영 DB 대조(같은 UTC 날짜)
        if mk in db_mks and unit == "1m":
            name, rows = read_candle_zip(Path(rec["file"]))
            off = {r["date_time_utc"]: r for r in rows}
            d0 = f"{date[:4]}-{date[4:6]}-{date[6:]}"
            in_scope = span[0][:10] <= d0 <= span[1][:10]
            rec["db_in_scope"] = bool(in_scope)
            dbd = db_minutes(mk, date) if in_scope else {}
            rec["db_rows"] = len(dbd)
            rec["db_missing_vs_official"] = len(set(off) - set(dbd)) if in_scope else None
            rec["db_extra_vs_official"] = len(set(dbd) - set(off)) if in_scope else None
            dclose = dacc = 0.0
            ncmp = 0
            for k, r in off.items():
                d = dbd.get(k)
                if not d:
                    continue
                ncmp += 1
                dclose = max(dclose, abs(float(r["close"]) - float(d[4])))
                a = float(r["acc_trade_price"])
                if a > 0:
                    dacc = max(dacc, abs(a - float(d[6])) / a)
            rec["db_compare_rows"] = ncmp
            rec["db_max_close_absdiff"] = dclose
            rec["db_max_acc_trade_price_reldiff"] = dacc
            rec["db_has_acc_trade_price"] = True  # candles_1m.trade_price 컬럼 = candle_acc_trade_price
        samples.append(rec)
        log.append(f"sample {mk} {unit} {date}: rows={rec['rows']} missing={rec.get('missing')} "
                   f"sha_ok={rec['checksum_match']}")

    # 무거래일이 일봉에 어떻게 나타나는가(0 거래대금 일봉 존재 여부)
    zero_day = {}
    for mk in ("KRW-BTT", "KRW-PIEVERSE", "KRW-BTC"):
        try:
            st, b = http_json(f"{API}/candles/days?market={mk}&count=60")
            z = [x["candle_date_time_utc"][:10] for x in b if float(x["candle_acc_trade_price"]) <= 0]
            zero_day[mk] = {"days_checked": len(b), "zero_trade_days": z[:5], "n_zero": len(z)}
        except Exception as e:
            zero_day[mk] = {"error": str(e)[:100]}

    # 1분 합계 vs 일봉 acc_trade_price 교차검증(같은 날)
    cross = []
    for mk, d1m, dday in (("KRW-BTC", "20261120", "20261120"),):
        s1 = next((s for s in samples if s["market"] == mk and s["unit"] == "1m" and s["date"] == d1m), None)
        s2 = next((s for s in samples if s["market"] == mk and s["unit"] == "day" and s["date"] == dday), None)
        if s1 and s2:
            a, b = s1["acc_trade_price_sum"], s2["acc_trade_price_sum"]
            cross.append({"market": mk, "date": dday, "sum_1m": a, "day_candle": b,
                          "rel_diff": r4(abs(a - b) / max(abs(b), 1e-9), 10)})
            # API 일봉과도 대조
            try:
                st, b2 = http_json(f"{API}/candles/days?market={mk}&count=30")
                row = next((x for x in b2 if x["candle_date_time_utc"].startswith(
                    f"{dday[:4]}-{dday[4:6]}-{dday[6:]}")), None)
                if row:
                    cross[-1]["api_day_acc_trade_price"] = row["candle_acc_trade_price"]
                    cross[-1]["api_rel_diff"] = r4(
                        abs(a - row["candle_acc_trade_price"]) / max(row["candle_acc_trade_price"], 1e-9), 10)
            except Exception as e:
                cross[-1]["api_error"] = str(e)[:120]

    # ---- 3) 데이터셋 규모 추정(전체 다운로드 없이) -------------------
    #    파일 1개 = 1종목 1일 1단위 · 일 1파일
    sizes = [s["bytes"] for s in samples if s["unit"] == "1m"]
    avg_1m = statistics.mean(sizes) if sizes else None
    est = {
        "unit": "1m",
        "avg_sample_bytes": r4(avg_1m, 0),
        "note": "302종목 × 1일 1파일 구조 → 전 종목·전 기간 1분 데이터는 수십만 파일 규모"
                "(예: 302종목 × 365일 × 4.2년 ≈ 46만 파일). 표본 3종목만 검증함.",
        "est_files_4y": 302 * 365 * 4,
        "est_bytes_4y": r4((avg_1m or 0) * 302 * 365 * 4, 0),
    }

    # ---- 4) 구분 가능성 정리 ----------------------------------------
    btt = next((s for s in samples if s["market"] == "KRW-BTT" and s["unit"] == "1m"
                and s["date"] == "20261120"), {})
    pie = next((s for s in samples if s["market"] == "KRW-PIEVERSE" and s["unit"] == "1m"
                and s["date"] == "20260420"), {})
    classify = {
        "무거래": {
            "구분가능": True,
            "근거": f"공식 1분 캔들에 행 자체가 없음(BTT 2026-11-20: 1440분 중 {btt.get('rows')}행, "
                    f"누락 {btt.get('missing_pct')}%). Upbit 문서도 '체결 없으면 캔들 없음'을 명시.",
            "주의": "무거래와 수집실패는 **공식 파일과 대조해야** 구분된다(공식에 있고 DB에 없으면 수집실패).",
        },
        "수집실패": {
            "구분가능": True,
            "근거": "공식 파일에는 있으나 운영 DB에 없는 분 = 수집 실패. 표본에서 "
                    f"BTC {next((s.get('db_missing_vs_official') for s in samples if s['market']=='KRW-BTC' and s['unit']=='1m' and s['date']=='20261120'), None)}분, "
                    f"BTT {btt.get('db_missing_vs_official')}분.",
            "주의": "공식 데이터 자체의 서버 장애는 별도 공지 없이는 알 수 없다(파일 단위 재다운로드로 확인).",
        },
        "거래정지": {
            "구분가능": False,
            "근거": "정지 기간도 '체결 없음'과 같은 모양(행 없음/0 거래대금)이라 내부 데이터만으로는 구분 불가. "
                    "Upbit 공지·market_event 경고 플래그를 함께 봐야 한다.",
            "주의": "일봉 acc_trade_price=0 + 연속 무체결 + 직전가 유지가 단서이나 확정은 아님.",
        },
        "상장전": {
            "구분가능": True,
            "근거": f"PIEVERSE 일봉 최초 {periods.get('KRW-PIEVERSE', {}).get('first_kst')}, "
                    f"그 이전 날짜는 빈 응답(200, [])·파일 없음. 1분 파일도 상장일 첫 체결분부터 시작"
                    f"(2026-04-20 첫 행 {pie.get('first_utc')}).",
        },
        "상장폐지": {
            "구분가능": True,
            "근거": "현재 market/all 목록에서 사라지고 캔들 API 404 'Code not found' · Historical 파일 403. "
                    "즉 **과거 데이터도 함께 사라진다**(생존편향). 최근 실례: KRW-SOPH·KRW-ZIL(우리 DB에는 11-16까지 존재).",
        },
        "심볼변경": {
            "구분가능": False,
            "근거": "구 심볼(FCT·MET)은 404, 신 심볼(FCT2·MET2)은 변경 시점부터 이력이 시작돼 "
                    "**변경 전 이력은 공식 소스에서 사라진다**. 변경 사실 자체는 공지 없이는 알 수 없다.",
        },
    }

    survivorship = {
        "current_krw_markets": len(api_krw),
        "our_db_markets": len(db_mks),
        "in_db_not_in_api": sorted(set(db_mks) - set(api_krw)),
        "in_api_not_in_db": sorted(set(api_krw) - set(db_mks)),
        "delisted_probes": delisted,
        "rename_probes": renames,
        "note": "우리 DB에만 남은 종목(SOPH·ZIL)은 11-16 이후 API·파일 모두 접근 불가 → 공식 소스만으로 "
                "과거를 재구성하면 그 종목들의 마지막 구간이 통째로 빠진다(생존편향 실측).",
    }

    hash_scheme = {
        "unit_of_record": "1 파일 = (market, unit, UTC date) 1개 · ZIP 안 CSV 1개",
        "source_integrity": "각 ZIP 옆 .checksum(64자 sha256) — 표본 전건 일치 확인",
        "registry_fields": ["source_url", "market", "unit", "date_utc", "bytes", "sha256",
                            "source_checksum", "downloaded_at_kst", "parser_version", "schema_version"],
        "immutability": "일 단위 파일은 불변(재배포 시 Last-Modified만 갱신) → sha256 재검증으로 무결성 확인",
        "versioning": "다운로드 배치 단위 manifest.jsonl + 배치 sha256 · 스키마 변경 시 schema_version 증가",
        "schema": ["date_time_utc", "open", "high", "low", "close", "acc_trade_price", "acc_trade_volume"],
    }

    out = {
        "built_kst": now_kst(),
        "role": "항목4 — 업비트 공식 무료 장기 데이터 조사·소규모 표본 검증",
        "official_sources": [
            {"name": "Open API 캔들", "base": API + "/candles/{unit}",
             "units": ["seconds", "minutes/1,3,5,10,15,30,60,240", "days", "weeks", "months", "years"],
             "limit": "호출당 200개 · to 파라미터로 과거 페이지네이션 · 인증 불필요(시세)",
             "format": "JSON 배열", "fields": ["opening_price", "high_price", "low_price", "trade_price",
                                               "candle_acc_trade_price", "candle_acc_trade_volume", "timestamp"],
             "acc_trade_price": True},
            {"name": "Historical Market Data(공식 파일 배포)", "base": HIST + "candle/{market}/daily/{unit}/{year}",
             "units": ["1s", "1m", "3m", "5m", "10m", "15m", "30m", "60m", "240m", "day", "week"],
             "format": "ZIP(내부 CSV 1개, UTF-8) + .checksum(sha256)",
             "fields": hash_scheme["schema"], "acc_trade_price": True},
        ],
        "periods": {"api_day_first": periods, "m1_depth_probe": m1_depth,
                    "file_data_first_day": "2017-10-24(KRW-BTC 일봉 파일)",
                    "file_1m_years": "2017~2026 (KRW-BTC 기준)"},
        "samples": samples,
        "cross_check_acc_trade_price": cross,
        "zero_trade_day_probe": zero_day,
        "db_scope": {"min_utc": span[0], "max_utc": span[1],
                     "note": "운영 DB 수집 범위 밖 날짜는 '수집실패'가 아니라 범위 밖이다(구분 기록)."},
        "size_estimate": est,
        "classification": classify,
        "survivorship": survivorship,
        "hash_scheme": hash_scheme,
        "network_requests": {"note": "표본 파일 9개+checksum 9개, API 수십 회(페이지네이션·탐색). 대량 다운로드 0."},
        "elapsed_sec": r4(time.monotonic() - t0, 1),
        "log": log,
    }
    jsave(OUT / "data_probe.json", out)
    if verbose:
        print(json.dumps({k: out[k] for k in ("periods", "survivorship")}, ensure_ascii=False, indent=1)[:2500])
        for s in samples:
            print(f"{s['market']:14s} {s['unit']:4s} {s['date']} rows={s['rows']:5d} "
                  f"missing={s.get('missing_pct')} sha_ok={s['checksum_match']} "
                  f"db_missing={s.get('db_missing_vs_official')}")
    return out


# ══════════════════════════════════════════════════════════════════════
# 공용 로더 (WATCH 검증 · 51건 분해)
# ══════════════════════════════════════════════════════════════════════
def load_panel():
    ticks = np.load(P62 / "ticks.npy")
    mks = jload(P62 / "mks.json", [])
    F = np.load(P62 / "feat_ticks.npz")
    feats = {k: F[k] for k in F.files}
    gate = np.load(P62 / "gate.npy")
    p_watch = np.load(P62 / "p_watch.npy")
    sel = np.load(P62 / "watch_sel.npy")
    outs = {k: np.load(P62 / f"o_{k}.npy", mmap_mode="r") for k in
            ("net15", "net30", "net60", "net120", "mfe15", "mfe30", "mfe60", "mfe120",
             "mae15", "mae30", "mae60", "mae120", "epx15", "epx30", "epx60", "epx120",
             "xpx15", "xpx30", "xpx60", "xpx120")}
    C = np.load(P62 / "m_c.npy").astype(np.float64)
    V = np.load(P62 / "m_v.npy").astype(np.float64)
    H = np.load(P62 / "m_has.npy")
    meta = jload(P62 / "prep_meta.json", {})
    gmin = int(meta["minute_grid"]["gmin"])
    eps = (jload(P62 / "episodes.json", {}) or {}).get("items", [])
    return {"ticks": ticks, "mks": mks, "F": feats, "gate": gate, "p_watch": p_watch,
            "sel": sel, "outs": outs, "C": C, "V": V, "H": H, "gmin": gmin, "episodes": eps,
            "meta": meta}


def rolling_sum_at(arr: np.ndarray, ci: np.ndarray, win: int) -> np.ndarray:
    """arr: (302, nmin) — 각 틱 인덱스에서 win 분 누적(ci-win+1..ci)."""
    cs = np.zeros((arr.shape[0], arr.shape[1] + 1), dtype=np.float64)
    np.cumsum(arr, axis=1, out=cs[:, 1:])
    hi = ci + 1
    lo = np.maximum(ci - win + 1, 0)
    return cs[:, hi] - cs[:, lo]


def build_market_regime(P: dict) -> dict:
    ticks, C, V, H, gmin = P["ticks"], P["C"], P["V"], P["H"], P["gmin"]
    ci = ((ticks - gmin) // 60).astype(int)
    nmk, nmin = C.shape
    # 시장 지수: 동일가중 1분 로그수익률 평균의 누적
    lr = np.zeros_like(C)
    lr[:, 1:] = np.log(np.maximum(C[:, 1:], 1e-12) / np.maximum(C[:, :-1], 1e-12))
    lr = np.where(H, lr, 0.0)
    idx = np.cumsum(lr.mean(axis=0))
    m60 = idx[ci] - idx[ci - 60]
    m15 = idx[ci] - idx[ci - 15]
    m30 = idx[ci] - idx[ci - 30]
    # 변동성: 시장 지수 1분 변동(60분 이동평균 절대값)
    absr = np.abs(lr.mean(axis=0))
    cs = np.concatenate([[0.0], np.cumsum(absr)])
    v60 = (cs[ci + 1] - cs[np.maximum(ci - 59, 0)]) / 60.0
    # 종목별 60분 수익률·거래대금
    Cc, Cn = C[:, ci], C[:, ci - 60]
    Hc, Hn = H[:, ci], H[:, ci - 60]
    ok = Hc & Hn & (Cn > 0)
    r60 = np.where(ok, Cc / np.maximum(Cn, 1e-12) - 1.0, np.nan)
    tv60 = rolling_sum_at(C * V, ci, 60)
    active = np.isfinite(r60) & (tv60 > 0)
    br = np.nansum(active & (r60 >= 0.05), axis=0).astype(float)
    br[~np.isfinite(m60)] = np.nan
    n_act = active.sum(0)
    # 6국면 배타 분류(우선순위: 동반급등 → 고변동 → 저변동 → 상승 → 하락 → 횡보)
    v_hi = float(np.nanpercentile(v60, 80))
    v_lo = float(np.nanpercentile(v60, 20))
    label = np.empty(len(ticks), dtype=object)
    for i in range(len(ticks)):
        if br[i] >= 5:
            label[i] = "동반급등"
        elif v60[i] >= v_hi:
            label[i] = "고변동"
        elif v60[i] <= v_lo:
            label[i] = "저변동"
        elif m60[i] >= 0.003:
            label[i] = "상승"
        elif m60[i] <= -0.003:
            label[i] = "하락"
        else:
            label[i] = "횡보"
    # 보조: 추세×변동 3×2 격자
    vt = np.where(v60 >= v_hi, "고변동", np.where(v60 <= v_lo, "저변동", "중간"))
    tt = np.where(m60 >= 0.003, "상승", np.where(m60 <= -0.003, "하락", "횡보"))
    grid = np.array([f"{tt[i]}·{vt[i]}" for i in range(len(ticks))], dtype=object)
    return {"ci": ci, "m60": m60, "m15": m15, "m30": m30, "v60": v60, "r60": r60,
            "tv60": tv60, "br": br, "n_active": n_act, "label": label, "grid": grid,
            "thresholds": {"v_hi": v_hi, "v_lo": v_lo, "trend": 0.003, "breadth": 5}}


def build_derived(P: dict, R: dict) -> dict:
    """t 시점까지 확정된 봉만으로 계산하는 파생 특징(미래정보 0)."""
    ticks, C, V, H, gmin, F = P["ticks"], P["C"], P["V"], P["H"], P["gmin"], P["F"]
    ci = R["ci"]
    nmk = C.shape[0]
    tv5 = rolling_sum_at(C * V, ci, 5)
    tv15 = rolling_sum_at(C * V, ci, 15)
    tv30 = rolling_sum_at(C * V, ci, 30)
    tv60 = rolling_sum_at(C * V, ci, 60)
    tv120 = rolling_sum_at(C * V, ci, 120)

    def safe(a, b):
        return np.where(np.abs(b) > 1e-9, a / np.maximum(np.abs(b), 1e-9), np.nan)

    D = {
        "tv5": tv5, "tv15": tv15, "tv30": tv30, "tv60": tv60, "tv120": tv120,
        "accel15_60": safe(tv15, tv60 / 4.0) - 1.0,
        "accel30_60": safe(tv30, tv60 / 2.0) - 1.0,
        "conc60_120": safe(tv60, tv120),
        "tv_per_min": tv60 / 60.0,
    }
    # 지속성: 최근 60분을 5분 블록 12개로 나눠 블록 거래대금이 60분 평균 블록보다 큰 비율
    blk = []
    for k in range(12):
        blk.append(rolling_sum_at(C * V, ci - 5 * k, 5))
    blk = np.stack(blk)  # (12, 302, nT)
    mean_blk = tv60 / 12.0
    D["persist60"] = np.mean(blk >= mean_blk[None, :, :], axis=0).astype(float)
    # 자기 과거 대비 활성도: 5분 거래대금의 24시간 z-score(현재 제외)
    tv5_t = tv5  # (302, nT)
    win = 288
    mu = np.full_like(tv5_t, np.nan)
    sd = np.full_like(tv5_t, np.nan)
    for i in range(1, len(ticks)):
        lo = max(0, i - win)
        seg = tv5_t[:, lo:i]
        if seg.shape[1] >= 12:
            mu[:, i] = np.mean(seg, axis=1)
            sd[:, i] = np.std(seg, axis=1)
    D["tvz24"] = np.where(sd > 1e-9, (tv5_t - mu) / np.maximum(sd, 1e-9), np.nan)
    # 상대강도
    D["excess60"] = F["r60"] - R["m60"][None, :]
    D["excess15"] = F["r15"] - R["m15"][None, :]
    # 압축/확장
    D["rng_exp"] = safe(F["rng15"], F["rng60"])
    D["rng_exp30"] = safe(F["rng30"], F["rng60"])
    # 시장 동조: 60분 롤링 상관/베타(1분 로그수익률 vs 시장 1분 평균)
    lr = np.zeros_like(C)
    lr[:, 1:] = np.log(np.maximum(C[:, 1:], 1e-12) / np.maximum(C[:, :-1], 1e-12))
    lr = np.where(H, lr, 0.0)
    y = lr.mean(axis=0)
    sx = rolling_sum_at(lr, R["ci"], 60)
    sy = rolling_sum_at(np.repeat(y[None, :], 1, axis=0), R["ci"], 60)[0]
    sxx = rolling_sum_at(lr * lr, R["ci"], 60)
    syy = float(rolling_sum_at((y * y)[None, :], R["ci"], 60)[0][0]) if False else None
    syy = np.array([np.sum((y[max(0, ci[i] - 59):ci[i] + 1]) ** 2) for i in range(len(ci))])
    sxy = rolling_sum_at(lr * y[None, :], R["ci"], 60)
    n = 60.0
    cov = sxy / n - (sx / n) * (sy / n)[None, :]
    vx = sxx / n - (sx / n) ** 2
    vy = (syy / n) - (sy / n) ** 2
    D["beta60"] = np.where(vy[None, :] > 1e-14, cov / np.maximum(vy[None, :], 1e-14), np.nan)
    D["corr60"] = np.where((vx > 1e-14) & (vy[None, :] > 1e-14),
                           cov / np.sqrt(np.maximum(vx, 1e-14) * np.maximum(vy[None, :], 1e-14)), np.nan)
    D["resid60"] = F["r60"] - D["beta60"] * R["m60"][None, :]
    D["indep"] = ((F["r60"] > 0) & (R["m60"][None, :] <= 0)).astype(float)
    # 구조
    D["hl15"] = F["hl15"]
    D["hl30"] = F["hl30"]
    return D


FEATURE_GROUPS = {
    "G1_거래대금축적·지속성(15·30·60·120m)": ["tvx", "accel15_60", "accel30_60", "conc60_120", "persist60"],
    "G2_자기과거대비활성도": ["tvz24", "volx"],
    "G3_상대강도": ["rs_pct15", "rs_pct30", "rs_pct60", "excess60", "excess15"],
    "G4_횡보압축·변동성확대": ["comp", "rng_exp", "rng_exp30", "rng15"],
    "G5_저점고점구조·하락압력약화": ["hl15", "hl30", "disthi60", "disthi120", "supdist30",
                                    "ma_ratio", "ma20slope15", "brk30"],
    "G6_시장동조vs독립강세": ["corr60", "beta60", "resid60", "indep"],
}


def feat_matrix(P: dict, D: dict) -> dict:
    """특징 행렬(302×3841) 통합 — 이름 → 배열."""
    F = dict(P["F"])
    F.update({k: D[k] for k in D})
    return F


def auc_score(x: np.ndarray, y: np.ndarray) -> float | None:
    """Mann-Whitney AUC(NaN 제거)."""
    m = np.isfinite(x)
    x, y = x[m], y[m]
    if x.size < 20 or y.sum() < 5 or (len(y) - y.sum()) < 5:
        return None
    order = np.argsort(x, kind="mergesort")
    xs = x[order]
    ranks = np.empty(x.size, dtype=np.float64)
    ranks[order] = np.arange(1, x.size + 1)
    # 동순위 평균
    i = 0
    while i < xs.size:
        j = i
        while j + 1 < xs.size and xs[j + 1] == xs[i]:
            j += 1
        if j > i:
            ranks[order[i:j + 1]] = (i + 1 + j + 1) / 2.0
        i = j + 1
    n1 = float(y.sum())
    n0 = float(x.size - n1)
    a = (ranks[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0)
    return float(a)


def boot_mean_ci(x, days, n_boot=2000, seed=63):
    """일자 클러스터 부트스트랩 평균 95% CI(비유한값 제거)."""
    x = np.asarray(x, dtype=float)
    days = np.asarray(days)
    m = np.isfinite(x)
    x, days = x[m], days[m]
    if x.size == 0:
        return None, None
    uday = np.unique(days)
    if uday.size < 2:
        return None, None
    rng = np.random.default_rng(seed)
    idx_by_day = {d: np.where(days == d)[0] for d in uday}
    est = []
    for _ in range(n_boot):
        pick = rng.choice(uday, size=uday.size, replace=True)
        vals = np.concatenate([x[idx_by_day[d]] for d in pick])
        est.append(np.mean(vals))
    return float(np.percentile(est, 2.5)), float(np.percentile(est, 97.5))


# ══════════════════════════════════════════════════════════════════════
# 항목 5 · 9 — WATCH 선행 탐지력 · 국면별 검증
# ══════════════════════════════════════════════════════════════════════
def load_cost_arrays(mks):
    """62차와 동일한 57차 실측 비용(종목별) — 기본(light)=슬리피지+수수료, 보수(full)=+스프레드."""
    ct = jload(RES / ".p57_track_b" / "cost_table.json", {}) or {}
    per = ct.get("per_symbol") or {}
    pooled = ct.get("pooled") or {}
    FEE_RT_BPS = 10.0
    fb, lb = [], []
    for mk in mks:
        v = per.get(mk) or pooled
        sp = float(v.get("spread_bps", 40.3))
        bs = float(v.get("buy_slip_bps", 24.6))
        ss = float(v.get("sell_slip_bps", 25.0))
        fb.append((sp + bs + ss + FEE_RT_BPS) / 100.0)
        lb.append((bs + ss + FEE_RT_BPS) / 100.0)
    return np.array(fb), np.array(lb), sha256_file(RES / ".p57_track_b" / "cost_table.json")


LEAD_LO, LEAD_HI = 30, 120   # WATCH 라벨과 동일(62차)


def stage_watch(verbose=True) -> dict:
    t0 = time.monotonic()
    P = load_panel()
    R = build_market_regime(P)
    D = build_derived(P, R)
    FX = feat_matrix(P, D)
    ticks, mks, sel, gate, pw = P["ticks"], P["mks"], P["sel"], P["gate"], P["p_watch"]
    outs = P["outs"]
    nT = len(ticks)

    # 라벨(진단 전용): surge5 에피소드 시작 A ∈ [t+30, t+120]
    by_mk = defaultdict(list)
    for e in P["episodes"]:
        if e.get("surge5"):
            by_mk[e["mk"]].append(int(e["A"]))
    lead = np.full((len(mks), nT), np.nan)
    ev = np.zeros((len(mks), nT), dtype=bool)
    for si, mk in enumerate(mks):
        arr = by_mk.get(mk) or []
        if not arr:
            continue
        tt = ticks
        for A in arr:
            lo = A - LEAD_HI * 60
            hi = A - LEAD_LO * 60
            j0 = int(np.searchsorted(tt, lo, side="left"))
            j1 = int(np.searchsorted(tt, hi, side="right"))
            if j1 > j0:
                ev[si, j0:j1] = True
                lead[si, j0:j1] = (A - tt[j0:j1]) / 60.0
    # 결과 분류(+1~3%, 지속, 스파이크, 하락반전) — 진입 t+5, 창 60분/120분
    def a(k):
        return np.asarray(outs[k])

    net15, net30, net60, net120 = a("net15"), a("net30"), a("net60"), a("net120")
    mfe15, mfe30, mfe60, mfe120 = a("mfe15"), a("mfe30"), a("mfe60"), a("mfe120")
    mae30, mae60, mae120 = a("mae30"), a("mae60"), a("mae120")
    # 비용 적용(62차와 동일 정의) — o_net*는 **gross**이므로 여기서 차감한다
    cost_full_v, cost_light_v, cost_sha = load_cost_arrays(mks)
    CF = cost_full_v[:, None]
    CL = cost_light_v[:, None]
    gross30 = net30
    gross60 = net60
    net60 = gross60 - CF          # 보수
    net60_light = gross60 - CL    # 기본
    net30 = gross30 - CF
    net15 = net15 - CF
    hit5 = mfe120 >= 5.0
    cat = np.full((len(mks), nT), "", dtype=object)
    cat[(mfe60 >= 5.0)] = "사건5%"
    cat[(mfe60 >= 3.0) & (mfe60 < 5.0) & (gross30 > 0)] = "스파이크(3~5%·되돌림전)"
    cat[(mfe60 >= 3.0) & (mfe60 < 5.0) & (gross30 <= 0)] = "스파이크후반전(3~5%)"
    cat[(mfe60 >= 1.0) & (mfe60 < 3.0) & (gross60 >= 1.0)] = "지속추세(1~3%)"
    cat[(mfe60 >= 1.0) & (mfe60 < 3.0) & (gross60 < 1.0)] = "소폭상승후약화(1~3%)"
    cat[(mfe60 < 1.0) & (gross60 <= -1.0)] = "하락반전"
    cat[(mfe60 < 1.0) & (gross60 > -1.0)] = "무반응"
    valid = P["F"]["valid"]

    # 비교군: 같은 시각·게이트 통과·비선택 / 전체 유효(거래 있는 셀) 비선택
    universe = valid & np.isfinite(pw) & np.isfinite(a("epx30")) & (a("epx30") > 0) & (D["tv60"] > 0)
    ctrl_gate = gate & ~sel
    ctrl_all = universe & ~sel
    liq = FX["ltv60"]
    liq_bucket = np.full_like(liq, -1, dtype=np.int8)
    qs = np.nanpercentile(liq[universe], [20, 40, 60, 80])
    for si in range(len(mks)):
        liq_bucket[si] = np.digitize(np.nan_to_num(liq[si], nan=-1e9), qs)

    # 같은 시각·게이트 통과·같은 유동성 분위 대조군(선택 셀별 매칭 평균)
    def matched_control(sel_mask):
        """선택 셀마다 (같은 틱, 같은 ltv60 분위, 게이트 통과, 비선택) 평균을 구해 셀 단위로 평균."""
        rows_ev, rows_n60, rows_mfe, rows_mae, rows_liq = [], [], [], [], []
        ticks_used = []
        for j in np.where(sel_mask.any(axis=0))[0]:
            s_idx = np.where(sel_mask[:, j])[0]
            c_idx = np.where(ctrl_gate[:, j])[0]
            if s_idx.size == 0 or c_idx.size == 0:
                continue
            c_b = liq_bucket[c_idx, j]
            for si in s_idx:
                m = c_idx[c_b == liq_bucket[si, j]]
                if m.size == 0:
                    continue
                rows_ev.append(float(ev[m, j].mean()))
                rows_n60.append(float(np.nanmean(net60[m, j])))
                rows_mfe.append(float(np.nanmedian(mfe60[m, j])))
                rows_mae.append(float(np.nanmedian(mae60[m, j])))
                rows_liq.append(float(np.nanmedian(liq[m, j])))
                ticks_used.append(int(j))
        if not rows_ev:
            return {"n_matched_cells": 0}
        return {"n_matched_cells": len(rows_ev),
                "event_rate": r4(float(np.mean(rows_ev)), 4),
                "net60_mean": r4(float(np.nanmean(rows_n60)), 3),
                "mfe60_median": r4(float(np.nanmedian(rows_mfe)), 3),
                "mae60_median": r4(float(np.nanmedian(rows_mae)), 3),
                "liq_median": r4(float(np.nanmedian(rows_liq)), 0),
                "_ev_vec": rows_ev, "_n60_vec": rows_n60, "_ticks": ticks_used}

    regimes = ["상승", "하락", "횡보", "고변동", "저변동", "동반급등"]
    rows = {}
    for reg in regimes:
        ti = np.where(R["label"] == reg)[0]
        S = np.zeros((len(mks), nT), dtype=bool)
        S[:, ti] = True
        res = {"n_ticks": int(ti.size), "n_days": int(len(set(
            datetime.fromtimestamp(int(ticks[j]), KST).strftime("%Y-%m-%d") for j in ti))),
            "selected": {}, "control": {}, "lift": {}}
        for name, mask in (("selected", sel & S), ("control_gate", ctrl_gate & S), ("control_all", ctrl_all & S)):
            n = int(mask.sum())
            if n == 0:
                res[name] = {"n": 0}
                continue
            res[name] = {
                "n": n,
                "event_rate": r4(float((ev & mask).sum() / n), 4),
                "hit5_120_rate": r4(float((hit5 & mask).sum() / n), 4),
                "lead_median_min": r4(float(np.nanmedian(np.where(mask & np.isfinite(lead), lead, np.nan))), 1)
                if np.isfinite(lead[mask]).any() else None,
                "net30_mean": r4(float(np.nanmean(np.where(mask, net30, np.nan))), 3),
                "net60_mean": r4(float(np.nanmean(np.where(mask, net60, np.nan))), 3),
                "net60_median": r4(float(np.nanmedian(np.where(mask, net60, np.nan))), 3),
                "net60_light_mean": r4(float(np.nanmean(np.where(mask, net60_light, np.nan))), 3),
                "gross60_median": r4(float(np.nanmedian(np.where(mask, gross60, np.nan))), 3),
                "cost_full_mean": r4(float(np.nanmean(np.where(mask, CF, np.nan))), 3),
                "mfe60_median": r4(float(np.nanmedian(np.where(mask, mfe60, np.nan))), 3),
                "mae60_median": r4(float(np.nanmedian(np.where(mask, mae60, np.nan))), 3),
                "cat": {k: r4(float((cat[mask] == k).mean()), 4) for k in
                        ("사건5%", "스파이크(3~5%·되돌림전)", "스파이크후반전(3~5%)", "지속추세(1~3%)",
                         "소폭상승후약화(1~3%)", "하락반전", "무반응")},
            }
        # 선택 셀별 유동성·paired 매칭 대조
        sm = sel & S
        if sm.any():
            mc = matched_control(sm)
            if mc.get("n_matched_cells"):
                sel_ev = float(ev[sm].mean())
                sel_n60 = float(np.nanmean(net60[sm]))
                sel_liq = float(np.nanmedian(liq[sm]))
                d_ev = np.array(mc["_ev_vec"], float)
                # 선택 셀별 사건 여부와 매칭 대조 사건확률의 차이(일자 부트스트랩)
                sel_cells = [(si, jj) for si, jj in zip(*np.where(sm))]
                pairs_ev = []
                k = 0
                for jj in np.where(sm.any(axis=0))[0]:
                    s_idx = np.where(sm[:, jj])[0]
                    c_idx = np.where(ctrl_gate[:, jj])[0]
                    if c_idx.size == 0:
                        continue
                    c_b = liq_bucket[c_idx, jj]
                    for si in s_idx:
                        m = c_idx[c_b == liq_bucket[si, jj]]
                        if m.size == 0:
                            continue
                        pairs_ev.append((int(ticks[jj]), float(ev[si, jj]) - float(ev[m, jj].mean()),
                                         float(net60[si, jj]) - float(np.nanmean(net60[m, jj]))))
                res["control_matched"] = {k2: mc[k2] for k2 in
                                          ("n_matched_cells", "event_rate", "net60_mean",
                                           "mfe60_median", "mae60_median", "liq_median")}
                res["control_matched"]["liq_median_selected"] = r4(sel_liq, 0)
                if len(pairs_ev) >= 10:
                    pe = np.array([p[1] for p in pairs_ev])
                    pn = np.array([p[2] for p in pairs_ev])
                    days = np.array([datetime.fromtimestamp(p[0], KST).strftime("%Y-%m-%d") for p in pairs_ev])
                    lo_e, hi_e = boot_mean_ci(pe, days)
                    lo_n, hi_n = boot_mean_ci(pn, days)
                    res["control_matched"]["paired"] = {
                        "n_cells": int(pe.size),
                        "event_diff_mean": r4(float(np.nanmean(pe)), 4),
                        "event_diff_ci95": [r4(lo_e, 4), r4(hi_e, 4)],
                        "net60_diff_mean": r4(float(np.nanmean(pn)), 3),
                        "net60_diff_ci95": [r4(lo_n, 3), r4(hi_n, 3)],
                    }
                res["lift"]["event_rate_vs_matched"] = r4(sel_ev - mc["event_rate"], 4)
                res["lift"]["net60_diff_vs_matched"] = r4(sel_n60 - mc["net60_mean"], 3)
        if res["selected"].get("n") and res["control_gate"].get("n"):
            res["lift"] = {
                "event_rate_diff": r4(res["selected"]["event_rate"] - res["control_gate"]["event_rate"], 4),
                "event_rate_ratio": r4(res["selected"]["event_rate"] / max(res["control_gate"]["event_rate"], 1e-9), 2),
                "hit5_diff": r4(res["selected"]["hit5_120_rate"] - res["control_gate"]["hit5_120_rate"], 4),
                "net60_diff": r4(res["selected"]["net60_mean"] - res["control_gate"]["net60_mean"], 3),
            }
        # 같은 시각 내 대조(틱 단위 페어): 선택 종목 - 같은 틱 게이트 통과 비선택 평균
        pair = []
        for j in ti:
            s_idx = np.where(sel[:, j])[0]
            c_idx = np.where(ctrl_gate[:, j])[0]
            if s_idx.size == 0 or c_idx.size == 0:
                continue
            pair.append((float(ev[s_idx, j].mean() - ev[c_idx, j].mean()),
                         float(np.nanmean(net60[s_idx, j]) - np.nanmean(net60[c_idx, j]))))
        if pair:
            p = np.array(pair)
            res["within_tick"] = {"n_ticks": int(p.shape[0]),
                                  "event_diff_mean": r4(float(p[:, 0].mean()), 4),
                                  "event_diff_pos_share": r4(float((p[:, 0] > 0).mean()), 3),
                                  "net60_diff_mean": r4(float(np.nanmean(p[:, 1])), 3)}
        rows[reg] = res

    # 3×2 격자(보조)
    grid = {}
    for g in sorted(set(R["grid"])):
        ti = np.where(R["grid"] == g)[0]
        S = np.zeros((len(mks), nT), dtype=bool)
        S[:, ti] = True
        m_s, m_c = sel & S, ctrl_gate & S
        if m_s.sum() == 0 or m_c.sum() == 0:
            grid[g] = {"n_ticks": int(ti.size), "n_sel": int(m_s.sum()), "n_ctrl": int(m_c.sum())}
            continue
        grid[g] = {"n_ticks": int(ti.size), "n_sel": int(m_s.sum()), "n_ctrl": int(m_c.sum()),
                   "ev_sel": r4(float(ev[m_s].mean()), 4), "ev_ctrl": r4(float(ev[m_c].mean()), 4),
                   "net60_sel": r4(float(np.nanmean(net60[m_s])), 3),
                   "net60_ctrl": r4(float(np.nanmean(net60[m_c])), 3)}

    # 특징군 판별력: 게이트 통과 풀 안에서 (a) 사건 라벨 (b) WATCH 선택 (c) 보수비용 후 수익
    pool = gate & universe
    y_ev = ev[pool].astype(int)
    y_sel = sel[pool].astype(int)
    y_prof = (net60[pool] > 0).astype(int)
    y_prof2 = (net60[pool] > 1.0).astype(int)
    feat_auc = {}
    for gname, fnames in FEATURE_GROUPS.items():
        per = {}
        for f in fnames:
            arr = FX.get(f)
            if arr is None or not isinstance(arr, np.ndarray):
                continue
            v = np.asarray(arr[pool], dtype=float)
            per[f] = {"auc_event": r4(auc_score(v, y_ev), 4),
                      "auc_select": r4(auc_score(v, y_sel), 4),
                      "auc_profit_gt0": r4(auc_score(v, y_prof), 4),
                      "auc_profit_gt1": r4(auc_score(v, y_prof2), 4)}
        feat_auc[gname] = per
    # 국면별 특징군 AUC(사건)
    feat_auc_reg = {}
    for reg in regimes:
        ti = set(np.where(R["label"] == reg)[0].tolist())
        mask = np.zeros_like(pool)
        for j in np.where(pool.any(axis=0))[0]:
            if j in ti:
                mask[:, j] = pool[:, j]
        ye = ev[mask].astype(int)
        if ye.sum() < 5 or (ye.size - ye.sum()) < 20:
            feat_auc_reg[reg] = {"n": int(ye.size), "note": "표본 부족"}
            continue
        d = {"n": int(ye.size), "pos": int(ye.sum())}
        for gname, fnames in FEATURE_GROUPS.items():
            best = None
            for f in fnames:
                arr = FX.get(f)
                if arr is None:
                    continue
                v = np.asarray(arr[mask], dtype=float)
                au = auc_score(v, ye)
                if au is None:
                    continue
                s = max(au, 1 - au)
                if best is None or s > best[1]:
                    best = (f, r4(s, 4), r4(au, 4))
            d[gname] = best
        # 같은 국면에서 '보수비용 후 수익>0' 판별력(행동 가능성)
        yp = (net60[mask] > 0).astype(int)
        d["profit_gt0"] = {"n": int(yp.size), "pos": int(yp.sum())}
        for gname, fnames in FEATURE_GROUPS.items():
            best = None
            for f in fnames:
                arr = FX.get(f)
                if arr is None:
                    continue
                v = np.asarray(arr[mask], dtype=float)
                au = auc_score(v, yp)
                if au is None:
                    continue
                s = max(au, 1 - au)
                if best is None or s > best[1]:
                    best = (f, r4(s, 4), r4(au, 4))
            d["profit_gt0"][gname] = best
        feat_auc_reg[reg] = d

    # 선택 셀의 기회 질(사건 vs 함정 구분)
    opportunity = {}
    for reg in regimes:
        ti = np.where(R["label"] == reg)[0]
        S = np.zeros((len(mks), nT), dtype=bool)
        S[:, ti] = True
        m_s = sel & S
        if m_s.sum() == 0:
            continue
        fe, fa = mfe60[m_s], mae60[m_s]
        opportunity[reg] = {
            "n": int(m_s.sum()),
            "clean_run(mfe>=3 & mae>-1.5)": r4(float(np.mean((fe >= 3) & (fa > -1.5))), 3),
            "whipsaw(mfe>=3 & mae<=-3)": r4(float(np.mean((fe >= 3) & (fa <= -3))), 3),
            "bleed(mfe<1 & mae<=-2)": r4(float(np.mean((fe < 1) & (fa <= -2))), 3),
            "net60_gt0": r4(float(np.mean(net60[m_s] > 0)), 3),
            "net60_gt1": r4(float(np.mean(net60[m_s] > 1)), 3),
        }

    # 선행시간 vs 수익기회 분리: 선택 셀 중 사건 적중
    hit_cells = sel & ev
    lead_profit = {}
    if hit_cells.any():
        lv = lead[hit_cells]
        n30, n60 = net30[hit_cells], net60[hit_cells]
        fe60, fa60 = mfe60[hit_cells], mae60[hit_cells]
        lead_profit = {
            "n": int(hit_cells.sum()),
            "lead_min_p25_p50_p75": [r4(np.nanpercentile(lv, q), 1) for q in (25, 50, 75)],
            "mfe60_median": r4(float(np.nanmedian(fe60)), 3),
            "mae60_median": r4(float(np.nanmedian(fa60)), 3),
            "net60_mean": r4(float(np.nanmean(n60)), 3),
            "net60_median": r4(float(np.nanmedian(n60)), 3),
            "net60_pos_share": r4(float(np.nanmean(n60 > 0)), 3),
            "capture_median": r4(float(np.nanmedian(np.where(fe60 > 0, n60 / np.maximum(fe60, 1e-9), np.nan))), 3),
            "by_lead_bucket": {},
        }
        # 진입 후 실제 +5% 도달까지 걸린 시간(분) — 선행시간과 별개
        O_ = np.load(P62 / "m_o.npy", mmap_mode="r")
        Hh = np.load(P62 / "m_h.npy", mmap_mode="r")
        si_i, ti_i = np.where(hit_cells)
        tt_ = []
        pre5 = 0
        for si, j in zip(si_i, ti_i):
            em = int((ticks[j] + 300 - P["gmin"]) // 60)
            base = float(O_[si, em])
            if not (np.isfinite(base) and base > 0):
                continue
            hi = np.asarray(Hh[si, em:em + 120], dtype=float)
            idx = np.where(hi >= base * 1.05)[0]
            if idx.size:
                tt_.append(float(idx[0]))
            # 진입 시점 이전(=선행 구간)에 이미 +5%가 있었는지: A 이전 도달 존재
            if np.isfinite(lead[si, j]):
                A_min = int((ticks[j] + lead[si, j] * 60 - P["gmin"]) // 60)
                pre = np.asarray(Hh[si, em:max(A_min, em + 1)], dtype=float)
                if pre.size and pre.max() >= base * 1.05:
                    pre5 += 1
        if tt_:
            lead_profit["entry_to_5pct_min_p25_p50_p75"] = [r4(np.percentile(tt_, q), 1) for q in (25, 50, 75)]
            lead_profit["entry_to_5pct_n"] = len(tt_)
            lead_profit["crossed_5pct_before_A_share"] = r4(pre5 / len(tt_), 3)
        for lo, hi in ((30, 60), (60, 90), (90, 120)):
            m = (lv >= lo) & (lv < hi)
            if m.sum() >= 5:
                lead_profit["by_lead_bucket"][f"{lo}-{hi}m"] = {
                    "n": int(m.sum()),
                    "mfe60_median": r4(float(np.nanmedian(fe60[m])), 3),
                    "net60_median": r4(float(np.nanmedian(n60[m])), 3),
                    "net60_mean": r4(float(np.nanmean(n60[m])), 3),
                }
    # 선택 밀도/정밀도(참고): 블록별
    blocks = jload(P62 / "entry_spec.json", {}).get("blocks", [])
    by_block = {}
    for b in blocks:
        ti = np.where((ticks >= b["start"]) & (ticks < b["end"]))[0]
        if not ti.size:
            continue
        S = np.zeros((len(mks), nT), dtype=bool)
        S[:, ti] = True
        m_s, m_c = sel & S, ctrl_gate & S
        by_block[b["name"]] = {
            "n_ticks": int(ti.size), "n_sel": int(m_s.sum()), "n_ctrl": int(m_c.sum()),
            "ev_sel": r4(float(ev[m_s].mean()), 4) if m_s.any() else None,
            "ev_ctrl": r4(float(ev[m_c].mean()), 4) if m_c.any() else None,
            "net60_sel": r4(float(np.nanmean(net60[m_s])), 3) if m_s.any() else None,
            "net60_ctrl": r4(float(np.nanmean(net60[m_c])), 3) if m_c.any() else None,
        }

    out = {
        "built_kst": now_kst(),
        "role": "항목5·9 — WATCH 선행 탐지력 국면별 검증(11-09~11-22 = 개발/분석용, 독립 OOS 아님)",
        "data": {"span_kst": [kst(ticks[0]), kst(ticks[-1])], "n_ticks": nT, "n_markets": len(mks),
                 "watch_file_sha256": P["meta"].get("watch_frozen_sha256"),
                 "watch_note": "WATCH_P61_FROZEN 무변경 · 재학습·재튜닝 0(읽기 전용 재적용)"},
        "regime_def": {
            "index": "동일가중 1분 로그수익률 평균의 누적 → 60분 수익률",
            "vol": "시장 1분 수익률 절대값의 60분 평균",
            "thresholds": R["thresholds"],
            "priority": "동반급등(60분 +5% 종목 수 ≥5) → 고변동(v60 상위 20%) → 저변동(하위 20%) → 상승(≥+0.3%) → 하락(≤-0.3%) → 횡보",
            "counts": {k: int((R["label"] == k).sum()) for k in regimes},
        },
        "label_def": {
            "event": "surge5 에피소드 시작 A 가 t+30~t+120분(62차 WATCH 라벨과 동일)",
            "hit5_120": "진입(t+5) 후 120분 내 MFE ≥ +5%",
            "categories": "가격구조(gross 기준): 사건5%(mfe60≥5) / 스파이크(3~5%·gross30>0) / 스파이크후반전(3~5%·gross30≤0) / "
                          "지속추세(1~3%·gross60≥1) / 소폭상승후약화(1~3%·gross60<1) / 하락반전(mfe60<1·gross60≤-1) / 무반응",
        "cost": {"full": "스프레드+슬리피지+수수료10bp(보수)", "light": "슬리피지+수수료10bp(기본)",
                 "source_sha256": cost_sha,
                 "note": "o_net*는 gross이므로 이 스크립트에서 종목별 비용을 차감했다"},
        },
        "regimes": rows,
        "grid_trend_vol": grid,
        "feature_group_auc_pool": feat_auc,
        "feature_group_auc_by_regime": feat_auc_reg,
        "lead_vs_profit": lead_profit,
        "opportunity_quality": opportunity,
        "by_block": by_block,
        "elapsed_sec": r4(time.monotonic() - t0, 1),
    }
    jsave(OUT / "watch_regime.json", out)
    np.savez_compressed(OUT / "watch_label_sample.npz",
                        ticks=ticks, label=R["label"].astype(str), lead=lead, ev=ev)
    if verbose:
        for reg, r in rows.items():
            print(reg, {k: (v.get("n"), v.get("event_rate")) if isinstance(v, dict) else v
                        for k, v in r.items() if k in ("selected", "control_gate")})
    return out


# ══════════════════════════════════════════════════════════════════════
# 항목 6 — OOS 30분 51건 분해
# ══════════════════════════════════════════════════════════════════════
def stage_decomp(verbose=True) -> dict:
    t0 = time.monotonic()
    L = jload(P62 / "executed_ledger.json", [])
    oos = [r for r in L if r["block"] == "OOS" and r["h"] == 30]
    oos.sort(key=lambda r: (r["entry_at"], r["mk"]))
    nets = np.array([r["net_full_pct"] for r in oos], dtype=float)
    netsl = np.array([r["net_light_pct"] for r in oos], dtype=float)
    days = np.array([r["day"] for r in oos])

    def stat(sel_rows=None, idx=None):
        rws = sel_rows if sel_rows is not None else oos
        x = np.array([r["net_full_pct"] for r in rws], dtype=float)
        xl = np.array([r["net_light_pct"] for r in rws], dtype=float)
        d = np.array([r["day"] for r in rws])
        lo, hi = boot_mean_ci(x, d) if x.size > 2 else (None, None)
        return {"n": int(x.size), "mean": r4(float(np.mean(x)) if x.size else None, 4),
                "median": r4(float(np.median(x)) if x.size else None, 4),
                "mean_light": r4(float(np.mean(xl)) if x.size else None, 4),
                "sum": r4(float(np.sum(x)) if x.size else None, 3),
                "ci95": [r4(lo, 4), r4(hi, 4)] if lo is not None else [None, None],
                "win_rate": r4(float(np.mean(x > 0)) if x.size else None, 3)}

    scen = {"S0_전체": stat()}
    order = np.argsort(-nets)
    scen["S1_최고1건제외"] = stat([oos[i] for i in order[1:]])
    scen["S2_상위3건제외"] = stat([oos[i] for i in order[3:]])
    # 반복 종목
    cnt = Counter(r["mk"] for r in oos)
    scen["S3_PIEVERSE제외"] = stat([r for r in oos if r["mk"] != "KRW-PIEVERSE"])
    scen["S4_반복종목(2회이상)전부제외"] = stat([r for r in oos if cnt[r["mk"]] < 2])
    seen = {}
    keep = []
    for r in oos:
        if r["mk"] in seen:
            continue
        seen[r["mk"]] = True
        keep.append(r)
    scen["S5_종목별첫거래만"] = stat(keep)
    # 반복 상위 3종목 제외
    top_rep = [m for m, c in cnt.most_common(3)]
    scen["S6_최다반복3종목제외"] = stat([r for r in oos if r["mk"] not in top_rep])
    # 거래일 제외(leave-one-day-out)
    lod = {}
    for d in sorted(set(days)):
        sub = [r for r in oos if r["day"] != d]
        lod[d] = stat(sub)
    scen["S7_거래일제외"] = lod
    # 급등 에피소드 단위: 진입이 [A-120분, A+180분]에 들어가는 에피소드로 클러스터
    eps = (jload(P62 / "episodes.json", {}) or {}).get("items", [])
    by_mk = defaultdict(list)
    for e in eps:
        by_mk[e["mk"]].append((int(e["A"]), e))
    ep_of = {}
    for r in oos:
        cands = [(abs(int(r["entry_at"]) - A), e) for A, e in by_mk.get(r["mk"], [])
                 if A - 120 * 60 <= int(r["entry_at"]) <= A + 180 * 60]
        ep_of[r["pid"]] = min(cands, key=lambda x: x[0])[1] if cands else None
    seen_ep = set()
    keep_ep = []
    dup = 0
    for r in oos:
        e = ep_of.get(r["pid"])
        if e is None:
            keep_ep.append(r)
            continue
        key = (e["mk"], e["A"])
        if key in seen_ep:
            dup += 1
            continue
        seen_ep.add(key)
        keep_ep.append(r)
    scen["S8_에피소드단위중복제거"] = stat(keep_ep)
    scen["S8_info"] = {"dropped": dup, "n_episodes": len(seen_ep),
                       "unmatched_trades": int(sum(1 for r in oos if ep_of.get(r["pid"]) is None))}
    # 에피소드 클러스터 v2: 같은 종목 · 직전 진입과 180분 이내 = 같은 급등 국면
    keep2, dropped2 = [], 0
    last_by_mk = {}
    for r in oos:
        prev = last_by_mk.get(r["mk"])
        if prev is not None and int(r["entry_at"]) - prev <= 180 * 60:
            dropped2 += 1
            last_by_mk[r["mk"]] = int(r["entry_at"])
            continue
        keep2.append(r)
        last_by_mk[r["mk"]] = int(r["entry_at"])
    scen["S8b_에피소드클러스터(같은종목180분)"] = stat(keep2)
    scen["S8b_info"] = {"dropped": dropped2, "n": len(keep2)}
    # 집중도: 상위 3거래가 합계에서 차지하는 몫
    tot = float(nets.sum())
    top3 = float(np.sort(nets)[-3:].sum())
    scen["S10_집중도"] = {"total_net_sum_pct": r4(tot, 3),
                        "top3_sum_pct": r4(top3, 3),
                        "top3_share_of_total": r4(top3 / tot, 3) if abs(tot) > 1e-9 else None,
                        "ex_top3_sum_pct": r4(tot - top3, 3),
                        "n_positive": int((nets > 0).sum()), "n_negative": int((nets < 0).sum())}
    scen["S11_PIEVERSE_및_최고1건동시제외"] = stat(
        [r for i, r in enumerate(oos) if r["mk"] != "KRW-PIEVERSE" and i != int(order[0])])
    # 최고 수익 거래 정체
    best = oos[order[0]]
    worst = oos[order[-1]]
    scen["S9_극단거래"] = {
        "best": {k: best[k] for k in ("pid", "mk", "entry_at_kst", "net_full_pct", "net_light_pct",
                                      "mfe_pct", "mae_pct", "p_watch", "day")},
        "worst": {k: worst[k] for k in ("pid", "mk", "entry_at_kst", "net_full_pct", "net_light_pct",
                                        "mfe_pct", "mae_pct", "p_watch", "day")},
    }
    # 손익 분해: gross vs 비용, 기회 존재 여부
    gross = np.array([r["net_gross_pct"] for r in oos], dtype=float)
    cost = np.array([r["cost_full_pct"] for r in oos], dtype=float)
    mfe = np.array([r["mfe_pct"] for r in oos], dtype=float)
    mae = np.array([r["mae_pct"] for r in oos], dtype=float)
    win = nets > 0
    decomp = {
        "gross_mean": r4(float(gross.mean()), 3),
        "cost_mean": r4(float(cost.mean()), 3),
        "net_mean": r4(float(nets.mean()), 3),
        "gross_median": r4(float(np.median(gross)), 3),
        "cost_median": r4(float(np.median(cost)), 3),
        "opportunity_analysis": {
            "mfe_ge_1_pct_share": r4(float((mfe >= 1).mean()), 3),
            "mfe_ge_2_pct_share": r4(float((mfe >= 2).mean()), 3),
            "mfe_ge_3_pct_share": r4(float((mfe >= 3).mean()), 3),
            "lost_with_opportunity": r4(float(((mfe >= 1) & ~win).sum() / max((~win).sum(), 1)), 3),
            "note": "mfe≥1%였으나 순손실로 끝난 비율 = 청산 규칙이 기회를 못 살린 몫",
        },
        "by_day": {},
        "by_symbol_top": {},
    }
    for d in sorted(set(days)):
        m = days == d
        decomp["by_day"][d] = {"n": int(m.sum()), "mean": r4(float(nets[m].mean()), 3),
                               "median": r4(float(np.median(nets[m])), 3),
                               "sum": r4(float(nets[m].sum()), 3)}
    for mk, c in cnt.most_common(8):
        m = np.array([r["mk"] == mk for r in oos])
        decomp["by_symbol_top"][mk] = {"n": int(c), "mean": r4(float(nets[m].mean()), 3),
                                       "sum": r4(float(nets[m].sum()), 3)}

    # 성공 vs 실패 — 같은 시각(±10분) 비교
    feat_names = ["p_watch", "supdist30", "r5", "r15", "r30", "rs_pct15", "dr15", "tvx",
                  "tvx_ratio", "disthi60", "hl15", "hl30", "fill60", "dt_min"]
    def vec(rws, f):
        if f == "p_watch":
            return np.array([r["p_watch"] for r in rws], float)
        if f == "dt_min":
            return np.array([r["dt_min"] for r in rws], float)
        return np.array([r["g"].get(f, np.nan) for r in rws], float)

    succ = [r for r in oos if r["net_full_pct"] > 0]
    fail = [r for r in oos if r["net_full_pct"] <= 0]
    comp = {}
    for f in feat_names:
        vs, vf = vec(succ, f), vec(fail, f)
        comp[f] = {"succ_median": r4(float(np.nanmedian(vs)), 4),
                   "fail_median": r4(float(np.nanmedian(vf)), 4),
                   "diff": r4(float(np.nanmedian(vs) - np.nanmedian(vf)), 4),
                   "auc": r4(auc_score(np.concatenate([vs, vf]),
                                       np.r_[np.ones(len(vs)), np.zeros(len(vf))]), 4)}
    # ±10분 이내 성공·실패 페어
    pairs = []
    for i, a in enumerate(oos):
        for j, b in enumerate(oos):
            if i == j:
                continue
            if (a["net_full_pct"] > 0) != (b["net_full_pct"] > 0) and \
                    abs(a["entry_at"] - b["entry_at"]) <= 600:
                pairs.append((a, b))
    pair_diff = {}
    for f in feat_names:
        ds = []
        for a, b in pairs:
            s, fv = (a, b) if a["net_full_pct"] > 0 else (b, a)
            ds.append(vec([s], f)[0] - vec([fv], f)[0])
        if ds:
            ds = np.array(ds, float)
            pair_diff[f] = {"n_pairs": int(ds.size), "median_diff": r4(float(np.nanmedian(ds)), 4),
                            "share_succ_higher": r4(float(np.nanmean(ds > 0)), 3)}

    # 가설(차기 검증용) — 51건 재평가로 성과 주장 금지
    hypotheses = [
        {"id": "H1", "hypothesis": "진입 시점 p_watch(모형 확신)가 높은 거래가 성공률이 높다",
         "evidence": comp["p_watch"], "next_test": "62차 원장 밖(신규 날짜 전진 Shadow)에서 p_watch 5분위별 성공률"},
        {"id": "H2", "hypothesis": "상대강도(rs_pct15)가 높고 dr15(15분 상대 모멘텀)가 양수인 진입이 성공",
         "evidence": {"rs_pct15": comp["rs_pct15"], "dr15": comp["dr15"]},
         "next_test": "전진 Shadow에서 rs_pct15≥0.9 & dr15>0 하위표본 성과"},
        {"id": "H3", "hypothesis": "고점 근접(disthi60≥-0.5%)·지지 확인(supdist30>0) 상태가 실패를 줄인다",
         "evidence": {"disthi60": comp["disthi60"], "supdist30": comp["supdist30"]},
         "next_test": "게이트에 near·sup 이미 포함 — 실패군 내부 분산만 추가 검증"},
        {"id": "H4", "hypothesis": "거래대금 폭증 지속(tvx_ratio≥1)이 오히려 되돌림 위험",
         "evidence": {"tvx_ratio": comp["tvx_ratio"], "tvx": comp["tvx"]},
         "next_test": "tvx_ratio 분위별 30분 순수익 곡선(비단조 여부)"},
        {"id": "H5", "hypothesis": "대기시간(dt_min)이 길수록(늦은 진입) 성과가 나쁘다",
         "evidence": {"dt_min": comp["dt_min"]},
         "next_test": "dt_min 구간별 전진 표본 성과"},
    ]

    out = {
        "built_kst": now_kst(),
        "role": "항목6 — 62차 OOS 30분 executed 51건 분해(재평가 금지·가설 도출만)",
        "base": {"block": "OOS", "h": 30, "variant": "V0_p61_frozen", "n": len(oos),
                 "mean_full": r4(float(nets.mean()), 4), "median_full": r4(float(np.median(nets)), 4),
                 "mean_light": r4(float(netsl.mean()), 4),
                 "source": ".p62_causal/executed_ledger.json",
                 "source_sha256": sha256_file(P62 / "executed_ledger.json")},
        "scenarios": scen,
        "decomposition": decomp,
        "success_vs_fail": {"n_succ": len(succ), "n_fail": len(fail),
                            "univariate": comp, "paired_same_time": pair_diff,
                            "caveat": "같은 51건에서 뽑은 구별 특징은 가설일 뿐 — 이 표본 성과로 전략 성공을 주장하지 않는다."},
        "hypotheses_next_validation": hypotheses,
        "elapsed_sec": r4(time.monotonic() - t0, 1),
    }
    jsave(OUT / "decomp51.json", out)
    if verbose:
        for k, v in scen.items():
            if isinstance(v, dict) and "mean" in v:
                print(k, v["n"], v["mean"], v["median"], v["ci95"])
        print(json.dumps(scen.get("S7_거래일제외"), ensure_ascii=False)[:600])
    return out


# ══════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════
def stage_bundle(verbose=True) -> dict:
    """기계 판독용 요약(GPT 전달용)."""
    d = jload(OUT / "data_probe.json", {}) or {}
    w = jload(OUT / "watch_regime.json", {}) or {}
    x = jload(OUT / "decomp51.json", {}) or {}
    v = jload(RES / "test_results" / "verify_p63_track_b_20261122.json", {}) or {}
    bundle = {
        "report": "63차 트랙B (항목 4·5·6·9)",
        "built_kst": now_kst(),
        "brief": "GPT 제63차 통합 연구 지시서(#12294) 트랙B",
        "verification": {"pass": v.get("pass"), "total": v.get("total"),
                         "path": "research/test_results/verify_p63_track_b_20261122.json"},
        "part4_official_data": {
            "sources": [s["name"] for s in d.get("official_sources", [])],
            "period_api": d.get("periods", {}).get("api_day_first"),
            "period_files": {"first_day": d.get("periods", {}).get("file_data_first_day"),
                             "m1_years": d.get("periods", {}).get("file_1m_years")},
            "format": d.get("hash_scheme", {}).get("schema"),
            "samples": [{k: s.get(k) for k in ("market", "unit", "date", "bytes", "rows",
                                               "missing_pct", "acc_trade_price_null",
                                               "checksum_match", "db_missing_vs_official",
                                               "max_gap_min")} for s in d.get("samples", [])],
            "acc_trade_price_check": d.get("cross_check_acc_trade_price"),
            "classification": {k: v2.get("구분가능") for k, v2 in d.get("classification", {}).items()},
            "survivorship": {"db_not_in_api": d.get("survivorship", {}).get("in_db_not_in_api"),
                             "cases": d.get("survivorship", {}).get("delisted_probes")},
            "size_estimate": d.get("size_estimate"),
        },
        "part5_9_watch": {
            "note": "11-09~11-22 = 개발/분석용 · 독립 OOS 아님 · WATCH_P61_FROZEN 무변경 재적용",
            "regime_counts": w.get("regime_def", {}).get("counts"),
            "regimes": {reg: {
                "n_ticks": r.get("n_ticks"), "n_days": r.get("n_days"),
                "selected": {k: r.get("selected", {}).get(k) for k in
                             ("n", "event_rate", "hit5_120_rate", "net60_mean", "net60_light_mean",
                              "mfe60_median", "mae60_median", "cost_full_mean", "lead_median_min")},
                "control_gate": {k: r.get("control_gate", {}).get(k) for k in
                                 ("n", "event_rate", "hit5_120_rate", "net60_mean", "mfe60_median", "mae60_median")},
                "control_matched": {k: r.get("control_matched", {}).get(k) for k in
                                    ("n_matched_cells", "event_rate", "net60_mean", "mfe60_median",
                                     "mae60_median", "paired")},
                "categories": r.get("selected", {}).get("cat"),
            } for reg, r in (w.get("regimes") or {}).items()},
            "feature_group_auc": w.get("feature_group_auc_pool"),
            "feature_group_auc_by_regime": w.get("feature_group_auc_by_regime"),
            "lead_vs_profit": w.get("lead_vs_profit"),
            "opportunity_quality": w.get("opportunity_quality"),
            "by_block": w.get("by_block"),
        },
        "part6_decomp51": {
            "base": x.get("base"),
            "scenarios": {k: v2 for k, v2 in (x.get("scenarios") or {}).items()},
            "decomposition": x.get("decomposition"),
            "success_vs_fail": x.get("success_vs_fail"),
            "hypotheses_next_validation": x.get("hypotheses_next_validation"),
        },
        "guardrails": {"auto_order": 0, "rest_orders": 0, "new_schedules": 0,
                       "protected_modified": 0, "track_a_files_touched": 0},
        "files": {"research": "research/p63_track_b_research.py",
                  "verify": "research/verify_p63_track_b.py",
                  "data": "research/.p63_track_b/data_probe.json",
                  "watch": "research/.p63_track_b/watch_regime.json",
                  "decomp": "research/.p63_track_b/decomp51.json",
                  "samples": "research/.p63_track_b/upbit_sample/"},
    }
    p = RES / "evaluation_summaries" / f"gpt_63rd_track_b_{BRIEF_DATE}.json"
    jsave(p, bundle)
    if verbose:
        print(f"bundle → {p} ({p.stat().st_size}B)")
    return bundle


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all", choices=["data", "watch", "decomp", "bundle", "all"])
    a = ap.parse_args()
    if a.stage in ("data", "all"):
        print("── stage data")
        stage_data()
    if a.stage in ("watch", "all"):
        print("── stage watch")
        stage_watch()
    if a.stage in ("decomp", "all"):
        print("── stage decomp")
        stage_decomp()
    if a.stage in ("bundle", "all"):
        print("── stage bundle")
        stage_bundle()


if __name__ == "__main__":
    main()
