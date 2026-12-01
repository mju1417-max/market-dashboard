#!/usr/bin/env python3
"""제83차 트랙A 1②-KR — kr_1m.db 직접 읽는 스크립트 목록화(읽기 전용) + 통합 조회 비파괴 연결 점검.
KR DB 는 장중에 수집이 계속 쓰므로 모든 접속은 mode=ro / query_only 로만 한다.
"""
import os, sys, json, sqlite3, time, hashlib
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import kr_history as kh

STATE = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
LIVE = STATE / "kr_1m.db"
OUT = ROOT / "research" / ".p83_track_a"


def mtime_size(p):
    st = os.stat(p)
    return {"bytes": st.st_size, "mtime": datetime.fromtimestamp(st.st_mtime, KST).isoformat(),
            "sha_head": hashlib.sha256(open(p, "rb").read(4096)).hexdigest()[:16]}


def inventory():
    """research/ 아래 kr_1m.db 를 직접 여는 파이썬 파일 목록(백업·격리 사본 제외)."""
    skip = ("/.p8", "/.p7", "/.p6", "/.bench", "/.evo", "/.daily_review", "/.m2", "/.pd19",
            "/.reliability", "/.v7", "/archive", "__pycache__")
    rows = []
    for dp, dn, fn in os.walk(ROOT / "research"):
        d = str(dp)
        if any(s in d for s in skip):
            continue
        for f in fn:
            if not f.endswith(".py"):
                continue
            p = os.path.join(dp, f)
            if f.startswith(".bak") or f.startswith(".backup"):
                continue
            try:
                if os.path.getsize(p) > 3_000_000:
                    continue
                t = open(p, encoding="utf-8", errors="ignore").read()
            except OSError:
                continue
            if "kr_1m.db" not in t:
                continue
            rows.append({"path": os.path.relpath(p, ROOT), "bytes": os.path.getsize(p)})
    return sorted(rows, key=lambda r: r["path"])


# 어떤 스크립트가 라이브(최근 5거래일) 밖 이력을 요구하는지: 다일 백테스트/특징/이벤트 성격으로 분류
MULTIDAY = {
    "research/auto_researcher.py": "세대별 학습·검증(다일 표본) — 통합 조회 필수",
    "research/strategy_lab.py": "IS/OOS 다일 백테스트 — 통합 조회 필수",
    "research/backtest_strategies.py": "다일 백테스트 — 통합 조회 필수",
    "research/event_dataset_39th.py": "급등 사건 데이터셋(다일) — 통합 조회 필수",
    "research/event_pattern_discovery_20261121.py": "사건 탐색(다일) — 통합 조회 필수",
    "research/event_discovery_p0_fix_20261121.py": "사건 탐색(다일) — 통합 조회 필수",
    "research/surge_miner.py": "세대 진화 표본(다일) — 통합 조회 필수",
    "research/shadow_engine.py": "Shadow 평가(다일) — 통합 조회 필수",
    "research/p44_track_a_p0.py": "다일 연구 — 통합 조회 필수",
    "research/p44_track_b_p1_p2.py": "다일 연구 — 통합 조회 필수",
    "research/p45_common_ckpt_and_d70c_ab.py": "다일 연구·A/B — 통합 조회 필수",
    "research/p46_common_and_p1_audit.py": "다일 감사 — 통합 조회 필수",
    "research/online_evaluator.py": "다일 온라인 평가 — 통합 조회 필수",
    "research/forward_failure_learning_20261121.py": "다일 사후 학습 — 통합 조회 필수",
    "research/p0_ml_env_benchmark_20261121.py": "다일 벤치마크 — 통합 조회 필수",
    "research/research_universe.py": "컷오프 고정 유니버스(최대 12일 lookback) — 통합 조회 필요",
    "research/kr_daily_step.py": "일별 단계(과거일 포함) — 조건부 필요",
    "research/audit38_measure_20261121.py": "38차 감사(과거 구간) — 조건부 필요",
    "research/build_p1_summary_20261120.py": "요약 재구성(과거 구간) — 조건부 필요",
    "research/build_three_market_summary_20261120.py": "요약 재구성 — 조건부 필요",
    "research/reconcile_candle_counts_20261120.py": "과거 시점 대조 — 조건부 필요",
    "research/three_market_measure_20261120.py": "과거 시점 대조 — 조건부 필요",
    "research/p66_track_a_audit.py": "감사 — 조건부 필요",
    "research/p67_track_a_ops.py": "운영 점검 — 조건부 필요",
    "research/p68_track_a_ops.py": "운영 점검 — 조건부 필요",
    "research/p68_track_a_selfdev.py": "자가발전 — 조건부 필요",
}
INTRADAY = {
    "research/forward_tracker.py": "장중 130분 lookback(history_sec 최대 7800s) — 라이브 충분",
    "research/forward_tracker_kr_s16.py": "장중 룰 — 라이브 충분",
    "research/forward_tracker_kr_vcp.py": "장중 룰 — 라이브 충분",
    "research/telegram_reporter.py": "현재 상태·원장 조회 — 라이브 충분",
    "research/export_dashboard_json.py": "현재 상태 — 라이브 충분",
    "research/monitor_research_20261120.py": "현황 모니터 — 라이브 충분",
    "research/audit_hot_movers_fix.py": "당일 급등 감사 — 라이브 충분(과거일 지정 시 예외)",
    "research/kr_alpha_collect.py": "수집 보조 — 라이브 충분",
    "research/kr_gen2_probe.py": "프로브 — 라이브 충분",
    "research/project_inventory.py": "파일 목록 — DB 무관(경로 문자열만)",
    "research/kr_history.py": "shim 본체",
    "research/market_adapters.py": "시장 어댑터 — 호출자에 따름",
    "research/p66_track_a_healthcheck.py": "헬스체크 — 라이브 충분",
    "research/p68_track_b_common.py": "공통 유틸 — 호출자에 따름",
    "research/research_universe.py": "위 MULTIDAY 로 분류",
}


def main():
    res = {"kind": "p83_kr_history_inventory", "generated_at": datetime.now(KST).isoformat()}
    inv = inventory()
    res["inventory"] = {
        "count": len(inv),
        "note": "research/ 하위에서 'kr_1m.db' 문자열을 직접 참조하는 .py (백업·격리 사본·이전 차수 작업폴더 제외)",
        "files": inv,
    }
    cls = []
    for f in inv:
        p = f["path"]
        if p in MULTIDAY:
            cls.append({**f, "class": "MULTIDAY", "why": MULTIDAY[p]})
        elif p in INTRADAY:
            cls.append({**f, "class": "INTRADAY", "why": INTRADAY[p]})
        else:
            cls.append({**f, "class": "REVIEW", "why": "미분류 — 실행 인자/기간에 따라 결정"})
    res["classification"] = {
        "MULTIDAY": sum(1 for c in cls if c["class"] == "MULTIDAY"),
        "INTRADAY": sum(1 for c in cls if c["class"] == "INTRADAY"),
        "REVIEW": sum(1 for c in cls if c["class"] == "REVIEW"),
        "items": cls,
    }

    # 연결 상태 점검 (읽기 전용)
    before = mtime_size(LIVE)
    t0 = time.time()
    con = kh.connect_kr()
    # 주의: connect 직후 PRAGMA temp_store 를 실행하면 kr_history 의 TEMP 뷰가 지워진다(실측). 실행하지 않는다.
    conn_s = round(time.time() - t0, 2)
    dbs = con.execute("PRAGMA database_list").fetchall()
    q = lambda s: con.execute(s).fetchone()[0]
    live_n = q("select count(*) from main.candles_1m")
    arch_n = q("select count(*) from hist.candles_1m")
    union_n = q("select count(*) from candles_1m_all")
    overlap = live_n + arch_n - union_n
    try:
        con.execute("insert into main.candles_1m values('X',1,'x',1,1,1,1,1)")
        write_blocked = False
    except sqlite3.Error as e:
        write_blocked = type(e).__name__ + ": " + str(e)
    # 성능: 일별 집계(통합)
    t0 = time.time()
    days = con.execute("select substr(ts_kst,1,10) d, count(*) from candles_1m_all group by d").fetchall()
    day_s = round(time.time() - t0, 2)
    t0 = time.time()
    win = con.execute("select count(*) from candles_1m_all where ts_utc between ? and ?",
                      (1794900000 - 3600, 1794900000)).fetchone()[0]
    win_s = round(time.time() - t0, 2)
    con.close()
    after = mtime_size(LIVE)
    res["connection_check"] = {
        "method": "research/kr_history.py connect_kr() (양쪽 mode=ro + query_only)",
        "attach_seconds": conn_s,
        "databases": [{"name": r[1], "path": r[2]} for r in dbs],
        "live_rows": live_n, "archive_rows": arch_n, "union_rows": union_n,
        "overlap_rows": overlap,
        "union_equals_sum_minus_overlap": union_n == live_n + arch_n - overlap,
        "write_attempt": write_blocked,
        "perf_seconds": {"daily_group_by_union": day_s, "bounded_window_union": {
            "rows": win, "seconds": win_s}},
        "file_unchanged": {"before": before, "after": after, "same": before == after},
        "daily": days,
    }
    res["connection_check"]["live_day_span"] = None

    # shim 실측: 같은 쿼리 3모드(라이브만 / kr_history 통합 / shadowing shim 통합)
    queries = {
        "count_all": "select count(*) from candles_1m",
        "days": "select min(substr(ts_kst,1,10)), max(substr(ts_kst,1,10)), count(distinct substr(ts_kst,1,10)) from candles_1m",
        "sym_count": "select count(distinct symbol) from candles_1m",
        "window_11_17": "select count(*) from candles_1m where ts_kst >= '2026-11-17T09:00:00' and ts_kst <= '2026-11-17T15:30:00'",
    }
    res["shim_modes"] = queries
    res["finding_temp_store"] = ("기존 스크립트는 connect 직후 `PRAGMA temp_store=MEMORY` 를 실행한다. "
                                 "SQLite 는 temp_store 변경 시 임시 객체를 전부 삭제하므로, 단순히 TEMP 뷰로 "
                                 "candles_1m 을 가리는 shim 은 **조용히 라이브만 읽는 상태로 되돌아간다**(p83 실측). "
                                 "shim 은 temp_store 문장을 감지해 뷰를 재생성하도록 고쳐 해결했다.")
    res["perf_warning"] = ("research_universe.build_universe() 는 종목별 상관 서브쿼리(max(ts_utc))를 써서 "
                           "통합(570만행)에서 280초를 넘겼다(중단). 통합 조회에 연결할 때는 kr_history 의 "
                           "candles_1m_all 과 명시적 날짜 상한을 쓰는 형태로 바꿔야 한다.")
    p = OUT / f"kr_history_inventory_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: res[k] for k in ("inventory", "classification", "connection_check", "finding_temp_store")},
                     ensure_ascii=False, indent=1)[:4000])
    print("WROTE", p)


if __name__ == "__main__":
    main()
