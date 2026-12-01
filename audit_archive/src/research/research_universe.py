#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/research_universe.py — 30차 P1-F: **컷오프 시점에 고정되는 150종목 연구 유니버스**.

왜 따로 만드나
  29차 e2e 는 시장별 50종목을 층화 표집했다. 30차 지시는 150종목으로 넓히되
  **유니버스 선정에 미래 기간 거래대금이나 상장 생존정보를 쓰지 말고 컷오프 시점에 고정**하라고 한다.
  그래서 이 모듈은 `cutoff_epoch` **이전 봉만** 읽어 순위를 만들고, 그 결과를 해시로 못박는다.

규칙 (미래 정보 0)
  · 후보 = 컷오프 이전 마지막 lookback 구간에 봉이 있는 종목(그 시점 상장·거래 중이었다는 사실만 사용).
  · 순위 = 그 구간 누적 거래대금(close×volume) 내림차순. 컷오프 이후 봉은 한 행도 읽지 않는다.
  · 가격 하한(업비트 10원·한국 1,000원·미국 $1) 미만 종목 제외 — 컷오프 시점 종가 기준.
  · 상위 n 종목을 그대로 쓴다(층화·랜덤 없음). 순위·해시·컷오프·소스 DB 지문을 함께 남긴다.
  · 같은 (market, cutoff, lookback, n, 가격하한) 입력이면 같은 유니버스·같은 해시가 나온다.

사용
  python3 research/research_universe.py --market KR --n 150            # 보고서 폴더에 저장
  python3 research/research_universe.py --market US --n 150 --print
  from research_universe import build_universe; u = build_universe("KR", 150)
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
KST = dt.timezone(dt.timedelta(hours=9))
UNIVERSE_VERSION = "research_universe/1.0.0"

MARKETS = {
    "UP": dict(label="업비트", db=SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
               sym_col="market", ts_text=True, price_floor=10.0, lookback_days=10),
    "KR": dict(label="한국주식", db=SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
               sym_col="symbol", ts_text=False, price_floor=1000.0, lookback_days=12),
    "US": dict(label="미국주식", db=SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
               sym_col="symbol", ts_text=False, price_floor=1.0, lookback_days=12),
}


def _ro(path) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=20)
    c.execute("pragma temp_store=MEMORY")
    c.execute("pragma query_only=1")
    return c


def _ts_expr(cfg) -> str:
    return "cast(strftime('%s', ts_utc) as integer)" if cfg["ts_text"] else "ts_utc"


def _fmt(cfg, epoch: int):
    if cfg["ts_text"]:
        return dt.datetime.fromtimestamp(int(epoch), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return int(epoch)


def db_identity(path: Path) -> dict:
    st = path.stat()
    return dict(file=path.name, size=int(st.st_size), mtime=int(st.st_mtime))


def last_complete_cutoff(market: str, conn: sqlite3.Connection | None = None) -> int:
    """마지막 **완결 세션**의 끝 시각(epoch). 세션 종료 뒤 봉이 없어도 그 세션은 완결로 본다.

    UP: 마지막 봉 + 60초(24시간 시장).
    KR: 마지막 봉의 KST 날짜 15:30 종료.
    US: 마지막 봉의 ET 날짜 16:00 종료(정규장). 프리/애프터 봉은 컷오프에 넣지 않는다.
    """
    cfg = MARKETS[market]
    own = conn is None
    conn = conn or _ro(cfg["db"])
    try:
        mx = conn.execute(f"select max({_ts_expr(cfg)}) from candles_1m").fetchone()[0]
    finally:
        if own:
            conn.close()
    mx = int(mx)
    if market == "UP":
        return (mx // 60) * 60 + 60
    if market == "KR":
        loc = dt.datetime.fromtimestamp(mx, KST)
        end = loc.replace(hour=15, minute=30, second=0, microsecond=0)
        return int(end.timestamp())
    # US: ET 날짜의 16:00
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("America/New_York")
    loc = dt.datetime.fromtimestamp(mx, tz)
    end = loc.replace(hour=16, minute=0, second=0, microsecond=0)
    return int(end.timestamp())


def session_open_epoch(market: str, day: str) -> int:
    """그 거래일의 **세션 시작** epoch(초). pre-DEV 컷오프를 세션 시작 직전으로 잡기 위한 기준."""
    d = dt.date.fromisoformat(str(day)[:10])
    if market == "UP":
        return int(dt.datetime.combine(d, dt.time(0, 0), KST).timestamp())
    if market == "KR":
        return int(dt.datetime.combine(d, dt.time(9, 0), KST).timestamp())
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("America/New_York")
    return int(dt.datetime.combine(d, dt.time(9, 30), tz).timestamp())


def pre_dev_cutoff(market: str, dev_start_day: str) -> int:
    """DEV 첫날 세션 시작 **60초 전** — 이 시점 이전 봉만으로 유니버스를 동결한다(미래 정보 0)."""
    return session_open_epoch(market, dev_start_day) - 60


def build_universe(market: str, n: int = 150, cutoff_epoch: int | None = None,
                   lookback_days: int | None = None, min_bars: int = 60,
                   cutoff_source: str | None = None) -> dict:
    """컷오프 시점에 고정되는 유니버스. 컷오프 이후 봉은 읽지 않는다.

    31차 P0-1 수정: `last_complete_cutoff()` 는 **세션 종료 경계**(예: US 16:00 ET → KST 06:00)를
    돌려주므로 JSON 생성 시각보다 미래일 수 있다("2026-11-21 06:00 KST"). 그 값은 라벨일 뿐이고
    실제로 읽은 봉의 최대 시각은 그보다 과거다. 그래서 ① 세션 라벨과 ② **실제 상한
    (`effective_cutoff`) = min(라벨, DB 최대 봉)** 을 분리 기록하고, SQL 상한도 ②를 쓴다 —
    미래 시각 라벨이 미래 봉을 끌어들이지 못하게 한다.
    """
    if market not in MARKETS:
        raise ValueError(market)
    cfg = MARKETS[market]
    conn = _ro(cfg["db"])
    try:
        label = int(cutoff_epoch if cutoff_epoch is not None else last_complete_cutoff(market, conn))
        db_max = int(conn.execute(f"select max({_ts_expr(cfg)}) from candles_1m").fetchone()[0])
        cutoff = min(label, db_max)
        if cutoff_source is None:
            cutoff_source = ("explicit" if cutoff == label and cutoff_epoch is not None
                             else "explicit_clamped" if cutoff_epoch is not None else "session_end_clamped")
        lb_days = int(lookback_days or cfg["lookback_days"])
        lo = cutoff - lb_days * 86400
        tsx = _ts_expr(cfg)
        # 컷오프 이전 봉만. 종목별 누적 거래대금·마지막 종가·봉수.
        q = (f"select {cfg['sym_col']} s, sum(close*volume) tv, count(*) nb, "
             f"max({tsx}) mx from candles_1m where {tsx} > ? and {tsx} <= ? group by s")
        rows = conn.execute(q, (int(lo), int(cutoff))).fetchall()
        if not rows:
            raise RuntimeError(f"{market}: 컷오프 이전 봉이 없습니다")
        # 컷오프 시점 종가(가격 하한 판정용) — 종목별 마지막 봉.
        # 종목이 4천 개 수준이라 상관 서브쿼리 한 번이 단순하고 빠르다.
        last_close = {}
        q2 = (f"select {cfg['sym_col']}, close from candles_1m where {tsx} = "
              f"(select max({tsx}) from candles_1m x where x.{cfg['sym_col']}=candles_1m.{cfg['sym_col']} "
              f"and x.{tsx} <= ?)")
        try:
            for s, cl in conn.execute(q2, (int(cutoff),)):
                last_close[s] = float(cl)
        except sqlite3.Error:
            last_close = {}
        used = conn.execute(f"select min({tsx}), max({tsx}) from candles_1m where {tsx} > ? and {tsx} <= ?",
                            (int(lo), int(cutoff))).fetchone()
    finally:
        conn.close()
    used_min, used_max = (int(used[0]) if used and used[0] is not None else None,
                          int(used[1]) if used and used[1] is not None else None)
    # P0-1 가드: 유니버스가 읽은 마지막 봉은 effective cutoff 를 넘을 수 없다.
    assert used_max is None or used_max <= cutoff, "universe read a bar after cutoff"

    pool = []
    excluded = dict(price=0, bars=0)
    for s, tv, nb, mx in rows:
        if int(nb) < min_bars:
            excluded["bars"] += 1
            continue
        cl = last_close.get(s)
        if cl is not None and cl < cfg["price_floor"]:
            excluded["price"] += 1
            continue
        pool.append((str(s), float(tv or 0.0), int(nb), int(mx)))
    pool.sort(key=lambda x: (-x[1], x[0]))
    picked = pool[:int(n)]
    symbols = [p[0] for p in picked]
    ranks = [dict(symbol=p[0], turnover=p[1], bars=p[2], last_bar=p[3]) for p in picked]
    payload = dict(market=market, cutoff=cutoff, lookback_days=lb_days, n=int(n),
                   price_floor=cfg["price_floor"], symbols=symbols)
    h = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
    return dict(
        universe_version=UNIVERSE_VERSION, market=market, label=cfg["label"],
        cutoff_epoch=cutoff,
        cutoff_kst=dt.datetime.fromtimestamp(cutoff, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        cutoff_label_epoch=label,
        cutoff_label_kst=dt.datetime.fromtimestamp(label, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        cutoff_source=cutoff_source,
        selection_window=dict(start_epoch=used_min, end_epoch=used_max,
                              start_kst=(dt.datetime.fromtimestamp(used_min, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if used_min else None),
                              end_kst=(dt.datetime.fromtimestamp(used_max, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if used_max else None)),
        lookback_days=lb_days, n_requested=int(n), n_picked=len(symbols),
        n_pool=len(pool), excluded=excluded, price_floor=cfg["price_floor"],
        method=("컷오프 이전 누적 거래대금(close×volume) 내림차순, 가격 하한 미만 제외, "
                "컷오프 이후 봉·미래 상장/생존정보 미사용"),
        source_id=cfg["db"].name, db_identity=db_identity(cfg["db"]),
        symbols=symbols, ranks=ranks, universe_hash=h,
        created_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
    )


DAILY_SOURCES = {
    # 1분봉 DB 가 구간 시작 전을 담고 있지 않을 때 쓰는 **일봉 대체 소스**(pre-DEV 동결용).
    "KR": dict(db=RES / "kr_alpha.db", table="daily", sym_col="symbol", join="code6"),
    "US": dict(db=RES / "history_data.db", table="daily", sym_col="symbol", join="same",
               market_filter="US"),
}


def build_universe_daily(market: str, dev_start_day: str, n: int = 150,
                         lookback_days: int | None = None, min_bars: int = 5) -> dict:
    """**일봉 소스**로 DEV 첫날 이전 거래대금만 보고 동결하는 유니버스(1분봉 DB 커버리지가 짧은 시장).

    KR 1분봉 DB 는 2026-11-10 09:00 부터라 pre-DEV 1분봉이 **0행**이다. 그래서 그 이전 구간을 가진
    일봉(`kr_alpha.db`·`history_data.db`)에서 DEV 이전 lookback 누적 거래대금으로 순위를 만든다.
    컷오프 이후(선택일 이후) 데이터는 쓰지 않으며, 결과 종목은 운용 1분봉 DB 에 실제로 있는 종목으로 제한한다.
    """
    cfg = MARKETS[market]
    src = DAILY_SOURCES[market]
    dev_day = str(dev_start_day)[:10]
    lb = int(lookback_days or cfg["lookback_days"])
    con = _ro(src["db"])
    try:
        q = (f"select {src['sym_col']} s, sum(close*volume) tv, count(*) nb, max(date) mx "
             f"from {src['table']} where date < ? and date >= date(?, ?) group by s")
        rows = con.execute(q, (dev_day, dev_day, "-%d day" % (lb * 2))).fetchall()
        last = {r[0]: float(r[1] or 0) for r in con.execute(
            f"select {src['sym_col']}, close from {src['table']} d where date = "
            f"(select max(date) from {src['table']} x where x.{src['sym_col']}=d.{src['sym_col']} and x.date < ?)",
            (dev_day,))}
    finally:
        con.close()
    con = _ro(cfg["db"])
    try:
        live = {str(r[0]) for r in con.execute(f"select distinct {cfg['sym_col']} from candles_1m")}
    finally:
        con.close()
    pool, excl = [], dict(price=0, bars=0, not_in_1m=0)
    for s, tv, nb, mx in rows:
        s = str(s)
        if src["join"] == "code6":
            cands = [x for x in live if x.split(".")[0] == s.split(".")[0]]
            if not cands:
                excl["not_in_1m"] += 1
                continue
            live_sym = sorted(cands)[0]
        else:
            if s not in live:
                excl["not_in_1m"] += 1
                continue
            live_sym = s
        if int(nb) < min_bars:
            excl["bars"] += 1
            continue
        cl = last.get(s)
        if cl is not None and float(cl) < float(cfg["price_floor"]):
            excl["price"] += 1
            continue
        pool.append((live_sym, float(tv or 0), int(nb), str(mx)))
    pool.sort(key=lambda x: (-x[1], x[0]))
    picked = pool[:int(n)]
    symbols = [p[0] for p in picked]
    cut = pre_dev_cutoff(market, dev_day)
    payload = dict(market=market, cutoff=cut, lookback_days=lb, n=int(n),
                   price_floor=cfg["price_floor"], symbols=symbols)
    h = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
    return dict(universe_version="research_universe_daily/1.0.0", market=market, label=cfg["label"],
                cutoff_epoch=cut, cutoff_kst=dt.datetime.fromtimestamp(cut, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                cutoff_label_epoch=cut, cutoff_label_kst=None, cutoff_source="pre_dev_frozen_daily",
                lookback_days=lb, n_requested=int(n), n_picked=len(symbols), n_pool=len(pool),
                excluded=excl, price_floor=cfg["price_floor"],
                selection_window=dict(start_epoch=None, end_epoch=None,
                                      basis="daily %s.%s" % (src["db"].name, src["table"]),
                                      dev_start_day=dev_day,
                                      max_date=(max((p[3] for p in picked), default=None))),
                method=("DEV 첫날 이전 일봉 누적 거래대금(close×volume) 내림차순, 가격 하한 미만 제외, "
                        "DEV 이후·생존정보 미사용"),
                source_id=src["db"].name, db_identity=db_identity(src["db"]),
                symbols=symbols, ranks=[dict(symbol=p[0], turnover=p[1], bars=p[2], last_bar=p[3]) for p in picked],
                universe_hash=h,
                created_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))


def save_universe(doc: dict, path: Path | None = None) -> Path:
    path = Path(path or (RES / "reports" / f"universe_{doc['market']}_{doc['n_requested']}_20261120.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    # 72차 P0-1: 임시파일 이름을 고정(`.tmp`)하면 같은 경로에 동시에 쓰는 writer(UP·KR rotate)가
    #   서로의 임시파일을 덮어써 반쪽 문서가 남을 수 있다. 프로세스별 고유 임시파일에 쓰고
    #   fsync 후 원자 교체한다. 저장 위치·문서 내용·선정 규칙은 그대로다.
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent),
                                    prefix="." + path.stem + ".", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()
    return path


def load_or_build(market: str, n: int = 150, path: Path | None = None,
                  cutoff_epoch: int | None = None, seed_from: Path | None = None) -> dict:
    """저장본이 있으면 재사용(같은 해시), 없으면 새로 만들어 저장한다.

    72차 P0-1: `seed_from` 은 **저장 위치만 옮길 때** 쓴다. 새 경로에 저장본이 없고 기존 캐시가
    이 함수의 재사용 규칙(같은 시장·컷오프 86400초 이내)을 그대로 만족하면 그 문서를 **내용 변경 없이**
    새 경로로 옮겨 담는다. 규칙을 못 만족하면(오래됨·손상) 옮기지 않고 정상 경로로 새로 만든다.
    """
    path = Path(path or (RES / "reports" / f"universe_{market}_{n}_20261120.json"))
    if seed_from is not None and not path.exists() and cutoff_epoch is None:
        try:
            seed = json.loads(Path(seed_from).read_text(encoding="utf-8"))
            cur = last_complete_cutoff(market)
            if (seed.get("market") == market and len(seed.get("symbols") or []) > 0
                    and abs(int(seed.get("cutoff_epoch") or 0) - int(cur)) < 86400):
                save_universe(seed, path)     # 같은 문서를 저장 위치만 옮긴다
        except Exception:
            pass
    if path.exists() and cutoff_epoch is None:
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
            if doc.get("market") == market and len(doc.get("symbols") or []) > 0:
                cur = last_complete_cutoff(market)
                # 컷오프 세션이 그대로면 고정 유니버스를 재사용한다(연구 중 유니버스 교체 금지).
                if abs(int(doc.get("cutoff_epoch") or 0) - int(cur)) < 86400:
                    return doc
        except Exception:
            pass
    doc = build_universe(market, n=n, cutoff_epoch=cutoff_epoch)
    save_universe(doc, path)
    return doc


def main(argv=None):
    ap = argparse.ArgumentParser(description="컷오프 고정 150종목 연구 유니버스")
    ap.add_argument("--market", required=True, choices=list(MARKETS))
    ap.add_argument("--n", type=int, default=150)
    ap.add_argument("--cutoff", type=int, default=None, help="컷오프 epoch(초). 생략 시 마지막 완결 세션")
    ap.add_argument("--lookback-days", type=int, default=None)
    ap.add_argument("--print", action="store_true")
    a = ap.parse_args(argv)
    doc = build_universe(a.market, n=a.n, cutoff_epoch=a.cutoff, lookback_days=a.lookback_days)
    p = save_universe(doc)
    if a.print:
        print(json.dumps({k: v for k, v in doc.items() if k != "ranks"}, ensure_ascii=False, indent=1))
    print("saved", p.name, "hash", doc["universe_hash"], "n", doc["n_picked"],
          "cutoff", doc["cutoff_kst"], "pool", doc["n_pool"], "excluded", doc["excluded"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
