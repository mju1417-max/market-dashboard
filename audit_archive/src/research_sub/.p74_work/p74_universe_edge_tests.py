#!/usr/bin/env python3
"""P74 P1 — 미국 유니버스 시점 정책 엣지케이스 단위시험 (읽기 전용).

운영 원본 `research/research_universe.py`는 수정하지 않고 importlib 로 읽어
`MARKETS[...]['db']`만 임시 합성 SQLite 로 바꿔 실행한다.

검사 항목
  A. 정규장 완결(15:59 ET 봉) → 라벨 = 그날 16:00 ET, 선택 상한 = 15:59 ET
  B. 프리마켓(04:35 ET) → 라벨 = 같은 날 16:00 ET(미래), 선택 상한 = 04:35 ET → 프리마켓이 순위에 포함
  C. 장중 부분 세션(10:00 ET) → 라벨 16:00 ET(미래 6시간)
  D. DST 경계(2026-03-09 EDT 시작 후 / 2026-11-02 EST 전환 후) 라벨 오프셋
  E. 휴일(2026-11-26 추수감사절, 봉 없음) → 직전 거래일 라벨 유지
  F. 조기폐장(2026-11-27 13:00 ET) → 라벨 16:00 ET(3시간 미래)
  G. KR 장중(11:44 KST) → 라벨 15:30 KST(3시간46분 미래)
  H. UP 24시간 시장 → 라벨 = 마지막 봉+60초(미래 아님)
  I. 정규장 전용 참조 구현과의 순위 차이(정책 영향 실측)

출력: research/.p74_work/p74_universe_edge_tests.json
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import tempfile
from datetime import datetime, timezone, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
OUT = WS / "research/.p74_work/p74_universe_edge_tests.json"


def load_module(source: Path):
    spec = importlib.util.spec_from_file_location("ru_p74_edge", str(source))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def et_epoch(y, m, d, hh, mm, ss=0) -> int:
    return int(datetime(y, m, d, hh, mm, ss, tzinfo=ET).timestamp())


def kst_epoch(y, m, d, hh, mm) -> int:
    return int(datetime(y, m, d, hh, mm, tzinfo=KST).timestamp())


def make_db(path: Path, rows, *, ts_text: bool, col: str = "symbol"):
    c = sqlite3.connect(path)
    c.execute(f"CREATE TABLE candles_1m({col} TEXT, ts_utc TEXT, close REAL, volume REAL,"
              f" PRIMARY KEY({col}, ts_utc))")
    if ts_text:
        conv = lambda e: datetime.fromtimestamp(e, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    else:
        conv = lambda e: int(e)
    c.executemany("INSERT INTO candles_1m VALUES (?,?,?,?)",
                  [(s, conv(t), cl, vol) for (s, t, cl, vol) in rows])
    c.commit()
    c.close()


def fmt(epoch, tz):
    return datetime.fromtimestamp(epoch, tz).isoformat()


def run_case(ru, market, rows, *, ts_text, n=2, min_bars=1, asof=None):
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "candles.db"
        make_db(db, rows, ts_text=ts_text, col=ru.MARKETS[market]["sym_col"])
        old = ru.MARKETS[market]["db"]
        ru.MARKETS[market]["db"] = db
        try:
            label = ru.last_complete_cutoff(market)
            doc = ru.build_universe(market, n=n, min_bars=min_bars)
        finally:
            ru.MARKETS[market]["db"] = old
    return label, doc


def main() -> int:
    src = WS / "research/research_universe.py"
    ru = load_module(src)
    results = []

    def check(name, cond, detail):
        results.append(dict(case=name, ok=bool(cond), detail=detail))

    # A. 정규장 완결
    rows = [("AAA", et_epoch(2026, 11, 20, 15, 59), 100.0, 1000.0),
            ("BBB", et_epoch(2026, 11, 23, 15, 59), 50.0, 10.0)]
    label, doc = run_case(ru, "US", rows, ts_text=False)
    check("A_regular_complete", doc["cutoff_label_epoch"] == et_epoch(2026, 11, 23, 16, 0)
          and doc["cutoff_epoch"] == et_epoch(2026, 11, 23, 15, 59),
          dict(label_et=fmt(doc["cutoff_label_epoch"], ET), cutoff_et=fmt(doc["cutoff_epoch"], ET),
               source=doc["cutoff_source"]))

    # B. 프리마켓 포함
    rows = [("AAPL", et_epoch(2026, 11, 20, 15, 59), 200.0, 100.0),
            ("ZZZ", et_epoch(2026, 11, 20, 15, 59), 100.0, 1.0),
            ("ZZZ", et_epoch(2026, 11, 23, 4, 35), 100.0, 10000.0)]
    label, doc = run_case(ru, "US", rows, ts_text=False, n=1)
    label_is_future = doc["cutoff_label_epoch"] > doc["cutoff_epoch"]
    check("B_premarket_included",
          doc["symbols"] == ["ZZZ"] and label_is_future,
          dict(selected=doc["symbols"], label_et=fmt(doc["cutoff_label_epoch"], ET),
               selection_end_et=fmt(doc["selection_window"]["end_epoch"], ET),
               label_minus_selection_s=doc["cutoff_label_epoch"] - doc["cutoff_epoch"]))

    # C. 장중 부분 세션
    rows = [("AAA", et_epoch(2026, 11, 23, 10, 0), 10.0, 1000.0),
            ("BBB", et_epoch(2026, 11, 21, 23, 59), 10.0, 1.0)]
    label, doc = run_case(ru, "US", rows, ts_text=False)
    check("C_intraday_partial",
          doc["cutoff_label_epoch"] - doc["cutoff_epoch"] == 6 * 3600,
          dict(label_et=fmt(doc["cutoff_label_epoch"], ET),
               selection_end_et=fmt(doc["selection_window"]["end_epoch"], ET),
               future_s=doc["cutoff_label_epoch"] - doc["cutoff_epoch"]))

    # D. DST 경계 (EDT: 2026-03-09, EST: 2026-11-02)
    out = {}
    for tag, (y, m, d) in {"edt": (2026, 3, 9), "est": (2026, 11, 2)}.items():
        rows = [("AAA", et_epoch(y, m, d, 15, 59), 10.0, 1000.0),
                ("BBB", et_epoch(y, m, d - 1, 15, 59) if d > 1 else et_epoch(y, m, 1, 15, 59), 10.0, 1.0)]
        label, doc = run_case(ru, "US", rows, ts_text=False)
        out[tag] = dict(label_et=fmt(doc["cutoff_label_epoch"], ET),
                        label_utc=datetime.fromtimestamp(doc["cutoff_label_epoch"], timezone.utc).isoformat(),
                        utc_offset_h=(datetime.fromtimestamp(doc["cutoff_label_epoch"], ET).utcoffset().total_seconds() / 3600),
                        cutoff_et=fmt(doc["cutoff_epoch"], ET),
                        delta_from_bar_s=doc["cutoff_label_epoch"] - doc["cutoff_epoch"])
    check("D_dst_offsets",
          out["edt"]["utc_offset_h"] == -4 and out["est"]["utc_offset_h"] == -5
          and out["edt"]["delta_from_bar_s"] == 60 and out["est"]["delta_from_bar_s"] == 60,
          out)

    # E. 휴일(11-26) — 봉 없음, 직전 거래일 11-25 15:59 봉만 존재
    rows = [("AAA", et_epoch(2026, 11, 25, 15, 59), 10.0, 1000.0)]
    label, doc = run_case(ru, "US", rows, ts_text=False)
    check("E_holiday_no_bar",
          datetime.fromtimestamp(doc["cutoff_label_epoch"], ET).date().isoformat() == "2026-11-25",
          dict(label_et=fmt(doc["cutoff_label_epoch"], ET),
               selection_end_et=fmt(doc["selection_window"]["end_epoch"], ET)))

    # F. 조기폐장(11-27 13:00 ET 마감) — 12:59 봉까지만 존재
    rows = [("AAA", et_epoch(2026, 11, 27, 12, 59), 10.0, 1000.0)]
    label, doc = run_case(ru, "US", rows, ts_text=False)
    check("F_early_close_label_16",
          doc["cutoff_label_epoch"] - doc["cutoff_epoch"] == 3 * 3600 + 60,
          dict(label_et=fmt(doc["cutoff_label_epoch"], ET),
               selection_end_et=fmt(doc["selection_window"]["end_epoch"], ET),
               future_s=doc["cutoff_label_epoch"] - doc["cutoff_epoch"],
               note="13:00 ET 조기폐장이어도 라벨은 16:00 ET"))

    # G. KR 장중
    rows = [("005930", kst_epoch(2026, 11, 23, 11, 44), 70000.0, 1000.0)]
    label, doc = run_case(ru, "KR", rows, ts_text=False)
    check("G_kr_intraday_label",
          fmt(doc["cutoff_label_epoch"], KST).startswith("2026-11-23T15:30")
          and doc["cutoff_label_epoch"] > doc["cutoff_epoch"] == kst_epoch(2026, 11, 23, 11, 44),
          dict(label_kst=fmt(doc["cutoff_label_epoch"], KST),
               selection_end_kst=fmt(doc["selection_window"]["end_epoch"], KST),
               future_s=doc["cutoff_label_epoch"] - doc["cutoff_epoch"]))

    # H. UP 24시간
    rows = [("KRW-BTC", datetime(2026, 11, 23, 10, 2, tzinfo=timezone.utc).timestamp(), 1.0, 1.0)]
    label, doc = run_case(ru, "UP", rows, ts_text=True)
    check("H_up_24h",
          doc["cutoff_label_epoch"] - doc["cutoff_epoch"] == 60,
          dict(label_kst=fmt(doc["cutoff_label_epoch"], KST),
               selection_end_kst=fmt(doc["selection_window"]["end_epoch"], KST)))

    # I. 정규장 전용 참조 구현과 순위 비교 (프리마켓 포함 vs 제외)
    base_rows = [("AAPL", et_epoch(2026, 11, 20, 15, 59), 200.0, 100.0),
                 ("ZZZ", et_epoch(2026, 11, 20, 15, 59), 100.0, 1.0),
                 ("ZZZ", et_epoch(2026, 11, 23, 4, 35), 100.0, 10000.0),
                 ("YYY", et_epoch(2026, 11, 23, 9, 45), 10.0, 50.0)]
    label, doc = run_case(ru, "US", base_rows, ts_text=False, n=3)
    # 참조: 09:30~16:00 ET 봉만 사용, 라벨 = 마지막 정규장 종료(Friday 16:00 ET)
    def is_regular(ts):
        loc = datetime.fromtimestamp(ts, ET)
        return (loc.hour, loc.minute) >= (9, 30) and (loc.hour, loc.minute) <= (16, 0) \
            and loc.weekday() < 5
    regular_cut = et_epoch(2026, 11, 20, 16, 0)
    turnover = {}
    for s, t, cl, vol in base_rows:
        if t <= regular_cut and is_regular(t):
            turnover[s] = turnover.get(s, 0) + cl * vol
    ref_rank = [s for s, _ in sorted(turnover.items(), key=lambda x: (-x[1], x[0]))][:3]
    check("I_policy_rank_diff",
          doc["symbols"] != ref_rank,
          dict(current_policy_ranking=doc["symbols"], regular_completed_ranking=ref_rank,
               regular_turnover_of_current_picks=dict((s, round(turnover.get(s, 0), 1)) for s in doc["symbols"]),
               method="정규장(09:30~16:00 ET)·마지막 완결 정규장(11-20 16:00 ET) 전용 참조"))

    failures = [r for r in results if not r["ok"]]
    doc = dict(
        generated_at=datetime.now(KST).isoformat(timespec="seconds"),
        source=str(src),
        source_sha256=__import__("hashlib").sha256(src.read_bytes()).hexdigest(),
        read_only=True,
        cases=results,
        n_cases=len(results),
        n_pass=len(results) - len(failures),
        verdict="PASS" if not failures else "FAIL",
        policy_note=("현재 코드는 라벨=마지막 봉의 ET 날짜 16:00, 실효 상한=min(라벨, DB 최대 봉). "
                     "프리/애프터 봉을 배제하는 필터가 없어 확장시간 봉이 거래대금 순위에 들어간다. "
                     "휴일은 직전 거래일 라벨로 남고, 조기폐장·장중·프리마켓은 모두 16:00 ET 미래 라벨을 만든다."),
    )
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: doc[k] for k in ("n_cases", "n_pass", "verdict")}, ensure_ascii=False))
    for r in results:
        print(("PASS " if r["ok"] else "FAIL ") + r["case"])
    print("saved", OUT)
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
