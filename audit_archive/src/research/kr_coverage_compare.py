#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/kr_coverage_compare.py — KR 감시 유니버스 커버리지 3단 비교 (91차 트랙B, 2026-11-27)

#19490 지시 3번: "KR은 개장 후 전일과 같은 경과 시각에 감시 유니버스 3,210개를 분모로,
 봉 보유·제때 수신·전략 평가 종목을 각각 집계해 주세요. 전일 봉 보유는 1,400/3,210(43.6%)입니다.
 순환 미방문·요청 실패·수신 지연 중 어디서 빠졌는지 확인해 주세요."

이 스크립트는 **읽기 전용**이다. 운영 kr_1m.db 를 `mode=ro` + `query_only=ON` 으로만 열고,
어떤 파일도 쓰지 않는다(결과는 stdout/JSON).

## 3단 정의 (분모 = fetch_log 고유 종목 수, 기본 3,210)

① 봉 보유(bars_held)      : 그날 09:00~컷오프 사이에 1분봉이 1개 이상 있는 종목.
② 제때 수신(on_time)      : ① 중 **봉 시각 대비 ON_TIME_SEC(기본 120초) 이내**에 처음 수신된 봉을
                           1개 이상 가진 종목. = 지연 없이 신호에 쓸 수 있었던 종목.
③ 전략 평가(evaluated)     : 두 갈래로 따로 낸다.
  ③a 장중 평가 가능(fresh) : ① 중 컷오프 시점 기준 마지막 봉이 FRESH_MIN(기본 5분) 이내인 종목.
                            = 지금 1분봉 기반 평가/신호 계산에 들어갈 수 있는 종목.
  ③b 장마감 재탐색 평가     : 그날 `🇰🇷-한국장-일간-재탐색` 이 실제로 평가한 종목 수
                            (surge 로그의 PUBLISHED round `completed_count`/`total_count`).
                            장 마감 후에만 값이 생긴다(장중에는 status="pending").

## 누락 단계 판정

각 단계의 분모 대비 비율과 **전일 같은 경과 시각** 대비 증감을 내고,
가장 크게 줄어든 단계를 `drop_stage` 로 표시한다. 그리고 ①에서 빠진 종목을
`fetch_log.last_fetched_at`(순환 방문 기록)으로 갈라 **순환 미방문**과 **요청 실패(status='error')**를
따로 센다. ①에 있으나 ②에서 빠진 종목은 **수신 지연**이다.

## 사용

    # 오늘 개장 후, 전일 같은 경과 시각과 비교 (기본: 지금 시각)
    python3 research/kr_coverage_compare.py

    # 특정 컷오프로 전일/전전일 비교
    python3 research/kr_coverage_compare.py --date 2026-11-26 --cut 15:45 --compare 2026-11-25

    # 장 시작 후 90분 시점으로 두 날 비교
    python3 research/kr_coverage_compare.py --date 2026-11-27 --cut 10:30 --compare 2026-11-26

    # JSON 만 (백데이터용)
    python3 research/kr_coverage_compare.py --date 2026-11-26 --cut 15:45 --json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
KR_STATE = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
KR_DB = KR_STATE / "kr_1m.db"
RESCAN_STATE = ROOT / "scheduled-actions" / "🇰🇷-한국장-일간-재탐색" / "state"
SESSION_OPEN = "09:00"
SESSION_CLOSE = "15:45"

ON_TIME_SEC = 120        # ② '제때' 기준: 봉 시각 + 120초 이내 최초 수신
FRESH_MIN = 5            # ③a '지금 평가 가능' 기준: 컷오프 - 마지막 봉 ≤ 5분


def kst_epoch(date_str: str, hhmm: str) -> int:
    return int(datetime.strptime(f"{date_str} {hhmm}", "%Y-%m-%d %H:%M")
               .replace(tzinfo=KST).timestamp())


def open_db(path: Path) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("PRAGMA query_only=ON")
    return c


def universe_size(con) -> tuple[int, int]:
    """(분모 = fetch_log 고유 종목, 최근 스냅샷 유니버스) — 둘 다 기록한다."""
    n_log = con.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
    n_snap = None
    try:
        hist = json.loads((KR_STATE / "market_history.json").read_text(encoding="utf-8"))
        n_snap = len(hist.get("prev_snapshot") or {})
    except Exception:
        pass
    return int(n_log), (int(n_snap) if n_snap else None)


def stage_counts(con, date_str: str, cut_hhmm: str, on_time_sec: int, fresh_min: int) -> dict:
    """한 날짜·컷오프의 3단 집계. 모든 판정은 컷오프 이전 봉만 본다."""
    a = kst_epoch(date_str, SESSION_OPEN)
    b = kst_epoch(date_str, cut_hhmm) + 60        # 컷오프 분까지 포함
    held, on_time, fresh = set(), set(), set()
    bars = 0
    last_bar = {}
    for sym, ts, ra in con.execute(
            "SELECT c.symbol, c.ts_utc, r.received_at FROM candles_1m c "
            "LEFT JOIN bar_receipts r ON r.symbol=c.symbol AND r.bar_ts=c.ts_utc "
            "WHERE c.ts_utc>=? AND c.ts_utc<?", (a, b)):
        held.add(sym)
        bars += 1
        if ts > last_bar.get(sym, 0):
            last_bar[sym] = ts
        if ra is not None and (ra - ts) <= on_time_sec:
            on_time.add(sym)
    for sym, ts in last_bar.items():
        if (b - 60) - ts <= fresh_min * 60:
            fresh.add(sym)
    return {"held": held, "on_time": on_time, "fresh": fresh,
            "bars": bars, "last_bar": last_bar}


def visit_split(con, date_str: str, held: set) -> dict:
    """① 에서 빠진 종목의 사유 분해 — 순환 미방문 / 요청 실패 / 방문했으나 봉 0.

    주의: `last_fetched_at` 은 종목별 **마지막 방문**만 남는다. 측정일이 DB 의 최신 봉 날짜와
    같은(=라이브 사용) 경우 이 분해는 정확하다. 과거 날짜를 재구성할 때는 그 뒤의 range=5d
    전량 백필이 그날 봉을 메울 수 있어 '미방문' 이 과대 집계될 수 있다(attribution_reliable 로 표시).
    """
    visited = set()
    err = set()
    quar = set()
    for sym, lf, st in con.execute(
            "SELECT symbol, last_fetched_at, status FROM fetch_log WHERE last_fetched_at LIKE ?",
            (f"{date_str}%",)):
        visited.add(sym)
        if st == "error":
            err.add(sym)
        elif st == "quarantined":      # 94차: 404 격리 — 요청 실패로 종료된 종목(재시도는 격리 규칙)
            quar.add(sym)
    missing = set(r[0] for r in con.execute("SELECT symbol FROM fetch_log")) - held
    unvisited = missing - visited                 # 그날 한 번도 요청 안 감 = 순환 미방문
    failed = missing & (err | quar)               # 마지막 시도가 실패·격리로 남음
    visited_no_bars = missing - unvisited - failed  # 방문했으나 봉 0(무거래·빈 응답)
    return {
        "visited_on_date": len(visited),
        "visited_error_on_date": len(err),
        "visited_quarantined_on_date": len(quar),
        "missing_total": len(missing),
        "missing_unvisited": len(unvisited),          # 순환 미방문(그날 한 번도 요청 안 감)
        "missing_error": len(failed),                 # 요청 실패·격리로 남은 종목
        "missing_quarantined": len(missing & quar),    # 그중 404 격리
        "missing_visited_no_bars": len(visited_no_bars),  # 방문 O, 봉 0
    }


def rescan_evaluated(date_str: str) -> dict:
    """그날 장마감 재탐색이 실제로 평가한 종목 수(surge 로그 PUBLISHED round)."""
    out = {"status": "pending", "evaluated": None, "universe": None, "log": None, "at": None}
    logs = sorted(glob.glob(str(RESCAN_STATE / "logs" / f"surge_{date_str.replace('-', '')}_*.log")))
    for path in reversed(logs):
        try:
            text = Path(path).read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        best = None
        for line in text.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                j = json.loads(line)
            except ValueError:
                continue
            if j.get("stage") in ("PUBLISHED", "VERIFIED") and j.get("total_count"):
                best = j
        if best:
            out.update({"status": "done",
                        "evaluated": best.get("completed_count"),
                        "universe": best.get("total_count"),
                        "log": os.path.basename(path),
                        "at": datetime.fromtimestamp(os.path.getmtime(path), KST).isoformat(timespec="seconds"),
                        "experiment_id": best.get("experiment_id")})
            return out
    # 로그가 없으면 progress.json 워터마크만 남긴다(평가 여부 미확인)
    try:
        pr = json.loads((RESCAN_STATE / "progress.json").read_text(encoding="utf-8"))
        out["progress_date"] = pr.get("date")
        out["watermark"] = (pr.get("watermark") or {}).get("last_date")
    except Exception:
        pass
    return out


def snapshot(con, date_str: str, cut_hhmm: str, denom: int, args) -> dict:
    st = stage_counts(con, date_str, cut_hhmm, args.on_time_sec, args.fresh_min)
    hold, ont, fr = st["held"], st["on_time"], st["fresh"]
    ev = rescan_evaluated(date_str)
    split = visit_split(con, date_str, hold)
    d = {
        "date": date_str, "cut": cut_hhmm,
        "elapsed_min": int((kst_epoch(date_str, cut_hhmm) - kst_epoch(date_str, SESSION_OPEN)) / 60),
        "denominator": denom,
        "stage1_bars_held": len(hold),
        "stage2_on_time": len(ont),
        "stage3a_fresh": len(fr),
        "stage3b_rescan_evaluated": ev["evaluated"],
        "shares": {
            "stage1_bars_held_pct": round(len(hold) / denom * 100, 1),
            "stage2_on_time_pct": round(len(ont) / denom * 100, 1),
            "stage3a_fresh_pct": round(len(fr) / denom * 100, 1),
        },
        "bars_in_window": st["bars"],
        "attribution": {
            **split,
            "delayed_but_held": len(hold) - len(ont),   # 봉은 있으나 제때 온 봉이 없는 종목
        },
        "rescan": ev,
    }
    if args.detail:
        d["symbols"] = {
            "on_time": sorted(s.split(".")[0] for s in ont)[:args.detail],
            "held_but_late": sorted(s.split(".")[0] for s in hold - ont)[:args.detail],
        }
    return d


def drop_stage(cur: dict, prev: dict | None) -> dict:
    """어느 단계에서 가장 크게 빠졌는지 — 단계별 증감과 판정."""
    keys = [("stage1_bars_held", "봉 보유"), ("stage2_on_time", "제때 수신"), ("stage3a_fresh", "장중 평가 가능")]
    out = {"steps": [], "drop_stage": None}
    worst = None
    for k, label in keys:
        c = cur.get(k) or 0
        p = (prev or {}).get(k)
        delta = (c - p) if isinstance(p, int) else None
        out["steps"].append({"key": k, "label": label, "value": c, "prev": p, "delta": delta})
        if isinstance(delta, int) and (worst is None or delta < worst[1]):
            worst = (label, delta)
    if worst:
        out["drop_stage"] = worst[0]
        out["drop_delta"] = worst[1]
        out["prev_counts"] = {k: (prev or {}).get(k) for k in ("stage1_bars_held", "stage2_on_time", "stage3a_fresh")}
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="KR 감시 유니버스 커버리지 3단 비교(읽기 전용)")
    ap.add_argument("--date", default=None, help="측정 날짜(YYYY-MM-DD, 기본 오늘 KST)")
    ap.add_argument("--cut", default=None, help="컷오프 HH:MM (기본 지금, 09:00~15:45 로 클램프)")
    ap.add_argument("--compare", default=None, help="비교 날짜(기본 직전 평일)")
    ap.add_argument("--on-time-sec", type=int, default=ON_TIME_SEC)
    ap.add_argument("--fresh-min", type=int, default=FRESH_MIN)
    ap.add_argument("--db", default=str(KR_DB))
    ap.add_argument("--json", action="store_true", help="JSON 본문만 출력")
    ap.add_argument("--detail", type=int, default=0, help="종목 코드 예시 N개 포함")
    args = ap.parse_args()

    now = datetime.now(KST)
    date = args.date or now.strftime("%Y-%m-%d")
    if args.cut:
        cut = args.cut
    else:
        cut = now.strftime("%H:%M")
        if date == now.strftime("%Y-%m-%d"):
            cut = min(max(cut, SESSION_OPEN), SESSION_CLOSE)
    if args.compare:
        prev_date = args.compare
    else:
        d = datetime.strptime(date, "%Y-%m-%d")
        d -= timedelta(days=1)
        while d.weekday() >= 5:          # 주말 건너뛰기(공휴일은 로그로 판단: 봉이 없으면 0)
            d -= timedelta(days=1)
        prev_date = d.strftime("%Y-%m-%d")

    con = open_db(Path(args.db))
    denom, n_snap = universe_size(con)
    cur = snapshot(con, date, cut, denom, args)
    prev = snapshot(con, prev_date, cut, denom, args)
    try:
        latest = con.execute("SELECT substr(MAX(ts_kst),1,10) FROM candles_1m").fetchone()[0]
    except Exception:
        latest = None
    con.close()

    cur["attribution_reliable"] = (latest == date)
    prev["attribution_reliable"] = (latest == prev_date)

    diff = drop_stage(cur, prev)
    out = {
        "kind": "kr_coverage_compare",
        "generated_at": now.isoformat(timespec="seconds"),
        "db": args.db,
        "definitions": {
            "denominator": "fetch_log 고유 종목 수(감시 유니버스)",
            "stage1_bars_held": "09:00~컷오프 사이 1분봉 1개 이상",
            "stage2_on_time": f"봉 시각+{args.on_time_sec}s 이내 최초 수신 봉 1개 이상",
            "stage3a_fresh": f"컷오프 기준 마지막 봉이 {args.fresh_min}분 이내",
            "stage3b_rescan_evaluated": "장마감 재탐색(surge) PUBLISHED round completed_count",
        },
        "universe": {"fetch_log": denom, "snapshot_last_run": n_snap},
        "latest_bar_date": latest,
        "current": cur,
        "previous": prev,
        "delta": diff,
        "notes": [],
    }
    if cur["stage1_bars_held"] == 0:
        out["notes"].append("측정일 봉이 0건이다 — 개장 전이거나 휴장일 수 있다(컷오프 확인).")
    if prev["stage1_bars_held"] == 0:
        out["notes"].append("비교일 봉이 0건이다 — 비교일이 휴장일 수 있다(--compare 로 지정).")
    if not cur["attribution_reliable"]:
        out["notes"].append("측정일이 DB 최신 봉 날짜가 아니다 — 이후 5d 전량 백필이 그날 봉을 메울 수 있어 "
                            "'순환 미방문' 집계는 당일 측정보다 과대할 수 있다.")
    if cur["stage2_on_time"] == 0:
        out["notes"].append("제때 수신 0건 — 야후 1분봉은 구조적으로 약 20분 지연이고, "
                            "제때 오는 봉은 네이버 실시간 보강분뿐이다.")

    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0

    cu, pr = out["current"], out["previous"]
    print(f"KR 커버리지 3단 비교 — {date} {cut} vs {prev_date} {cut} (분모 {denom})")
    print(f"{'단계':<22}{'오늘':>10}{'전일':>10}{'증감':>10}")
    for s in diff["steps"]:
        print(f"{s['label']:<22}{s['value']:>10}{str(s['prev']):>10}{str(s['delta']):>10}")
    print(f"{'장마감 재탐색 평가':<22}{str(cu['stage3b_rescan_evaluated']):>10}"
          f"{str(pr['stage3b_rescan_evaluated']):>10}{'':>10}")
    print(f"\n비율 — 봉 보유 {cu['shares']['stage1_bars_held_pct']}% · "
          f"제때 {cu['shares']['stage2_on_time_pct']}% · 장중 평가 가능 {cu['shares']['stage3a_fresh_pct']}%")
    if diff["drop_stage"]:
        print(f"가장 크게 빠진 단계: {diff['drop_stage']} ({diff['drop_delta']:+d})")
    a = cu["attribution"]
    print(f"① 탈락 사유 — 순환 미방문 {a['missing_unvisited']} · 요청 실패 {a['missing_error']} · "
          f"방문했으나 봉 0 {a['missing_visited_no_bars']} (총 탈락 {a['missing_total']}, "
          f"방문 {a['visited_on_date']}/실패 {a['visited_error_on_date']})")
    print(f"①→② 탈락 — 수신 지연 {a['delayed_but_held']}")
    for n in out["notes"]:
        print("· " + n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
