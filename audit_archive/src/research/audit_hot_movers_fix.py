#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPS 13차 P1-6 — 업비트 `trade_price` 컬럼 오용(`hot_movers`)의 영향 범위 실측.

무엇을 재는가
  1) 수정 전 식(`trade_price*volume`)과 수정 후 식(`trade_price`)의 같은 시각 순위 차이
     - `turnover`(15분 거래대금) Top-30 집합 겹침·순위 상관
     - `range15`/`range60` 순위(동률 타이브레이크가 turnover15라서 순서가 바뀔 수 있음)
     - `hot_symbols()`가 만드는 실제 스캔 순서(우선순위 벡터)의 차이
  2) 한국·미국 DB(`has_trade_price=False`)는 두 식이 같은 SQL이므로 완전 동일함을 확인
  3) 호출 경로: `hot_movers`는 `hot_symbols`(스캔 **순서** 결정)에서만 쓰이고, 신호의
     유동성 게이트(`liquidity_value(..., 'trade_price')`)·전략 입력은 별도 계산임을 확인

읽기 전용(mode=ro). 산출: research/hot_movers_fix_20261119.json
사용: python3 research/audit_hot_movers_fix.py
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import forward_tracker as FT  # noqa: E402

WS = Path("<WORKSPACE>")
OUT = WS / "research" / "hot_movers_fix_20261119.json"
DB = {
    "UP": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", "UP_ZVOL_GATE"),
    "KR": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "KR_S3"),
    "US": (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "US_GEN16"),
}


def spearman(a, b):
    """두 순위 리스트(공통 원소)의 스피어만 상관(동순위는 평균 순위)."""
    common = [x for x in a if x in b]
    if len(common) < 3:
        return None
    ra = {s: i for i, s in enumerate(a)}
    rb = {s: i for i, s in enumerate(b)}
    d2 = sum((ra[s] - rb[s]) ** 2 for s in common)
    n = len(common)
    return round(1 - 6 * d2 / (n * (n * n - 1)), 4)


def top_set(lst, n=30):
    return [row[0] for row in lst[:n]]


def one_snapshot(label, dbpath, track, now_ep):
    cfg = FT.TRACKS[track]
    db = FT.CandleDB(dbpath, cfg)
    try:
        t0 = time.time()
        new = db.hot_movers(now_ep, max_sec=30)
        t_new = time.time() - t0
        t0 = time.time()
        old = db.hot_movers(now_ep, max_sec=30, legacy_trade_price_mult=True)
        t_old = time.time() - t0
        syms = set(db.symbols())
        # hot_symbols가 실제로 만드는 순서(보유·대기 없음, 핫파일 없음)
        st = FT.empty_state(track, FT.iso(now_ep - 86400))
        st["open"], st["pending"] = [], []

        class _DB:  # hot_symbols가 쓰는 두 메서드만 노출(순위 경로만 비교)
            def hot_movers(self, now_ep, **kw):
                if kw.pop("legacy_trade_price_mult", False):
                    return old
                return new

            def recent_fetched(self, limit=FT.HOT_FETCH_LIMIT):
                return []

        order_new = [s for s, _w in FT.hot_symbols(st, _DB(), cfg, now_ep, syms)]
        order_old = [s for s, _w in FT.hot_symbols(st, _DB(), cfg, now_ep, syms,
                                                  )]  # same DB wrapper (new) — see below
        # 옛 순위로 만든 우선순위 벡터는 별도 래퍼가 필요하다
        class _DBOld:
            def hot_movers(self, now_ep, **kw):
                return old

            def recent_fetched(self, limit=FT.HOT_FETCH_LIMIT):
                return []

        order_old = [s for s, _w in FT.hot_symbols(st, _DBOld(), cfg, now_ep, syms)]
        rec = {
            "label": label,
            "now": FT.iso(now_ep),
            "query_sec": {"fixed": round(t_new, 3), "legacy": round(t_old, 3)},
            "turnover_top30_overlap": len(set(top_set(new["turnover"])) & set(top_set(old["turnover"]))),
            "turnover_spearman": spearman(top_set(new["turnover"]), top_set(old["turnover"])),
            "turnover_top5_fixed": [[r[0], round(r[1], 1)] for r in new["turnover"][:5]],
            "turnover_top5_legacy": [[r[0], round(r[1], 1)] for r in old["turnover"][:5]],
            "range15_identical": new["range15"] == old["range15"],
            "range60_identical": new["range60"] == old["range60"],
            "range15_spearman": spearman([r[0] for r in new["range15"]],
                                         [r[0] for r in old["range15"]]),
            "range60_spearman": spearman([r[0] for r in new["range60"]],
                                         [r[0] for r in old["range60"]]),
            "scan_order_len": [len(order_new), len(order_old)],
            "scan_order_same": order_new == order_old,
            "scan_order_overlap": len(set(order_new) & set(order_old)),
            "scan_order_first10_fixed": order_new[:10],
            "scan_order_first10_legacy": order_old[:10],
            "only_in_fixed_order": [s for s in order_new if s not in set(order_old)][:10],
            "only_in_legacy_order": [s for s in order_old if s not in set(order_new)][:10],
        }
        return rec
    finally:
        db.close()


def main():
    doc = {"purpose": "P1-6 trade_price 컬럼 오용 수정 전후 영향(읽기 전용 실측)", "by_market": {}}
    for mkt, (path, track) in DB.items():
        if not path.exists():
            doc["by_market"][mkt] = {"error": "db missing: %s" % path}
            continue
        cfg = FT.TRACKS[track]
        db = FT.CandleDB(path, cfg)
        try:
            last = db.conn.execute("select max(ts_utc) from candles_1m").fetchone()[0]
            has_tp = cfg["has_trade_price"]
        finally:
            db.close()
        now_ep = last if isinstance(last, int) else FT.parse_utc(last)
        # 마지막 봉 시각을 '지금'으로 두고, 1시간 간격 6개 시점을 비교
        snaps = [one_snapshot("%s-%d" % (mkt, k), path, track, now_ep - k * 3600)
                 for k in range(6)]
        doc["by_market"][mkt] = {"has_trade_price": has_tp, "db": str(path),
                                 "last_bar": FT.iso(now_ep), "snapshots": snaps,
                                 "turnover_expr": ("trade_price" if has_tp else "close*volume")}
        print(mkt, "has_trade_price=%s" % has_tp,
              "overlap", [s["turnover_top30_overlap"] for s in snaps],
              "order_same", [s["scan_order_same"] for s in snaps], flush=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1))
    print("saved", OUT)


if __name__ == "__main__":
    main()
