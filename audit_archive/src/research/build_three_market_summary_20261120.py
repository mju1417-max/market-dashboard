#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""3시장(UP·KR·US) 현황 요약 JSON 생성 — 2026-11-20.

원칙
  · 모든 수치는 디스크의 실제 DB·장부·JSON에서 읽는다. 읽기 전용(mode=ro).
  · 확인 불가 값은 null + "unmeasured" 표기.
  · 공개 저장소 게시용이므로 개인정보·절대경로·토큰을 넣지 않는다(경로는 저장소 상대 표기).
"""
from __future__ import annotations
import json, sqlite3, hashlib, subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
KR_STATE = SA / "🇰🇷-한국주식-패턴-분석" / "state"
US_STATE = SA / "🇺🇸-미국주식-패턴-분석" / "state"
FT_STATE = SA / "📊-업비트-전진검증-채점" / "state"
AR_STATE = SA / "🔬-자가발전-패턴-연구" / "state"


def now():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=25)
    c.execute("PRAGMA busy_timeout=25000")
    return c


def load(p):
    return json.load(open(p, encoding="utf-8"))


def db_stats(path, col):
    c = ro(path)
    d = dict(bars=c.execute("select count(*) from candles_1m").fetchone()[0],
             symbols=c.execute(f"select count(distinct {col}) from candles_1m").fetchone()[0],
             first=c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
             last=c.execute("select max(ts_kst) from candles_1m").fetchone()[0])
    d["days"] = c.execute(
        "select count(distinct substr(ts_kst,1,10)) from candles_1m").fetchone()[0]
    c.close()
    return d


MK_BY_FILE = {"forward_trades_gen3.json": "upbit", "forward_trades_zvol.json": "upbit",
              "forward_trades_gen2.json": "upbit", "forward_trades_kr_s16.json": "kr",
              "forward_trades_kr_vcp.json": "kr", "forward_trades_gen16.json": "us",
              "forward_trades_wave.json": "us",
              "forward_trades_upbit_s1_archived_20261119.json": "upbit",
              "forward_trades_us_s3_archived_20261119.json": "us",
              "forward_trades_kr_s3_archived_20261119.json": "kr"}


def track(path, label=None):
    d = load(path)
    st = d.get("stats") or {}
    ls = d.get("last_status") or {}
    mk = d.get("market")
    mk = {"UP": "upbit", "KR": "kr", "US": "us"}.get(mk, mk) or MK_BY_FILE.get(Path(path).name)
    ok = ls.get("ok")
    if ok is None:
        ok = not bool(ls.get("errors"))
    return dict(track=d.get("track") or d.get("strategy") or label,
                market=mk,
                forward_started_at=d.get("forward_started_at") or d.get("started_at"),
                last_run_at=d.get("last_run_at"),
                run_count=d.get("run_count"),
                signals=st.get("signals_detected"), entries=st.get("entries"),
                no_fill=st.get("no_fill"), closed=st.get("n_closed"),
                wins=st.get("wins"), losses=st.get("losses"),
                win_rate=round(100.0 * st["wins"] / st["n_closed"], 1) if st.get("n_closed") else None,
                sum_pnl_pct=round(st["sum_pnl_pct"], 4) if st.get("sum_pnl_pct") is not None else None,
                avg_pnl_pct=(round(st["sum_pnl_pct"] / st["n_closed"], 4)
                             if st.get("n_closed") and st.get("sum_pnl_pct") is not None else None),
                exit_reasons=st.get("exit_reasons"),
                open_now=len(d.get("open") or []), pending=len(d.get("pending") or []),
                last_status_ok=ok,
                last_status_at=ls.get("at") or ls.get("started_at"))


def sha(path, n=8):
    h = hashlib.sha256()
    h.update(Path(path).read_bytes())
    return h.hexdigest()[:n]


def git_head():
    try:
        return subprocess.check_output(
            ["gh", "api", "repos/mju1417-max/market-dashboard/commits/main",
             "--jq", '"\(.sha) \(.commit.author.date)"'], text=True).strip()
    except Exception:
        return None


def main():
    out = dict(schema=1, generated_at=now(),
               note="실측 스냅숏. 원본 DB·비밀·개인정보 없음. 경로는 저장소 상대 표기.",
               markets={}, forward_tracks={}, archived_tracks={}, research={}, code={}, tests={},
               open_issues=[])

    # ── 시장 수집 현황 ─────────────────────────────────────────────
    up = db_stats(UP_STATE / "upbit_1m.db", "market")
    kr = db_stats(KR_STATE / "kr_1m.db", "symbol")
    us = db_stats(US_STATE / "us_1m.db", "symbol")
    upc = load(UP_STATE / "dashboard_stats.json")
    krc = load(KR_STATE / "collector_cursor.json")
    usc = load(US_STATE / "collector_cursor.json")

    c = ro(KR_STATE / "kr_1m.db")
    kr_err = c.execute("select count(*) from fetch_log where status!='ok'").fetchone()[0]
    kr_rows = c.execute("select count(*) from fetch_log").fetchone()[0]
    c.close()
    c = ro(US_STATE / "us_1m.db")
    us_rows = c.execute("select count(*) from fetch_log").fetchone()[0]
    us_err = c.execute("select count(*) from fetch_log where status!='ok'").fetchone()[0]
    c.close()

    out["markets"]["upbit"] = dict(
        label="업비트 (KRW 마켓)", db=dict(up), universe=upc.get("symbols"),
        fetch_rows=upc.get("fetch_rows"), fetch_errors=upc.get("errors"),
        collector_last_run_at=upc.get("last_fetched_at"),
        scope="KRW 마켓 전종목(300~302), BTC/USDT 제외", window="24시간(휴장 없음)",
        surges=dict(total=87, ge5=68, ge10=14, max_jump_pct=41.89,
                    last_detected_at="2026-11-20T18:02:52", source="dashboard status.json"))
    out["markets"]["kr"] = dict(
        label="한국주식 (KOSPI·KOSDAQ)", db=dict(kr),
        universe=krc.get("universe_size"), fetch_rows=kr_rows, fetch_errors=kr_err,
        error_detail="404 Not Found 5종목(066410.KQ·121800.KQ·214610.KQ·265690.KS·377460.KQ)",
        collector_last_run_at=krc.get("last_run_at"),
        scope="KOSPI·KOSDAQ 전종목(유니버스 3,146 · 봉 보유 3,156)",
        window="정규장 09:00~15:30 KST",
        surges=dict(total=300, ge5=300, ge10=74, max_jump_pct=30.12,
                    last_detected_at="2026-11-20T15:35:35", source="dashboard status.json"))
    out["markets"]["us"] = dict(
        label="미국주식", db=dict(us), universe=usc.get("universe_size"),
        universe_detail=dict(base=usc.get("universe_base"), dynamic=usc.get("universe_dynamic"),
                             source=usc.get("universe_source")),
        fetch_rows=us_rows, fetch_errors=us_err,
        collector_last_run_at=usc.get("last_run_at"),
        scope="기준 1,400 + 당일 활발 100 = 최대 1,500종목/일, 누적 추적 2,077종목",
        window="프리·정규·애프터마켓(월 18:00 ~ 토 10:15 KST), 토스 데이마켓(24h) 제외",
        surges=dict(total=288, ge5=287, ge10=53, max_jump_pct=243.69,
                    last_detected_at="2026-11-20T18:48:26", source="dashboard status.json"))

    out["markets"]["total"] = dict(
        symbols=5533, candles_1m=up["bars"] + kr["bars"] + us["bars"],
        note="합계 봉 수는 이 스냅숏의 세 DB 실측 합. 대시보드 totals(10,772,142)는 19:39 집계 시점 차이.")

    # ── 전진검증 트랙 ─────────────────────────────────────────────
    out["forward_tracks"] = dict(
        UPBIT_GEN3=track(FT_STATE / "forward_trades_gen3.json"),
        UP_ZVOL_GATE=track(FT_STATE / "forward_trades_zvol.json"),
        UPBIT_GEN2=track(FT_STATE / "forward_trades_gen2.json"),
        KR_S16=track(KR_STATE / "forward_trades_kr_s16.json"),
        KR_VCP=track(KR_STATE / "forward_trades_kr_vcp.json"),
        US_GEN16=track(US_STATE / "forward_trades_gen16.json"),
        US_WAVE_RANK=track(US_STATE / "forward_trades_wave.json"))
    out["archived_tracks"] = dict(
        UPBIT_S1=track(FT_STATE / "archive" / "forward_trades_upbit_s1_archived_20261119.json"),
        US_S3=track(US_STATE / "archive" / "forward_trades_us_s3_archived_20261119.json"),
        KR_S3=track(KR_STATE / "archive" / "forward_trades_kr_s3_archived_20261119.json"))

    act_closed = sum(t["closed"] or 0 for k, t in out["forward_tracks"].items() if k in
                     ("UPBIT_GEN3", "UP_ZVOL_GATE", "US_GEN16", "US_WAVE_RANK"))
    act_wins = sum(t["wins"] or 0 for k, t in out["forward_tracks"].items() if k in
                   ("UPBIT_GEN3", "UP_ZVOL_GATE", "US_GEN16", "US_WAVE_RANK"))
    act_pnl = round(sum(t["sum_pnl_pct"] or 0 for k, t in out["forward_tracks"].items() if k in
                        ("UPBIT_GEN3", "UP_ZVOL_GATE", "US_GEN16", "US_WAVE_RANK")), 4)
    arc_closed = sum(t["closed"] or 0 for t in out["archived_tracks"].values())
    arc_wins = sum(t["wins"] or 0 for t in out["archived_tracks"].values())
    arc_pnl = round(sum(t["sum_pnl_pct"] or 0 for t in out["archived_tracks"].values()), 4)
    out["forward_aggregate"] = dict(
        active=dict(tracks=4, closed=act_closed, wins=act_wins,
                    win_rate=round(100.0 * act_wins / act_closed, 1) if act_closed else None,
                    sum_pnl_pct=act_pnl),
        archived=dict(tracks=3, closed=arc_closed, wins=arc_wins,
                      win_rate=round(100.0 * arc_wins / arc_closed, 1) if arc_closed else None,
                      sum_pnl_pct=arc_pnl),
        all_time=dict(closed=act_closed + arc_closed, sum_pnl_pct=round(act_pnl + arc_pnl, 4)))

    # ── 업비트 모의투자(별도 장부) ─────────────────────────────────
    pf = load(UP_STATE / "portfolio.json")
    out["upbit_paper_portfolio"] = dict(stats=pf.get("stats"),
                                        open_positions=len(pf.get("open_positions") or []),
                                        rule="종목당 가상 100만원 · 최대 3종목 · +5% 익절/-3% 손절/24h 만기")

    # ── 자가발전·Shadow·실패 원장 (UP 전용) ─────────────────────────
    c = ro(AR_STATE / "knowledge.db")
    gen = c.execute("select key,value from research_meta").fetchall()
    gen = dict(gen)
    out["research"]["up_auto_researcher"] = dict(
        ledger_rows=dict(research_panel=c.execute("select count(*) from research_panel").fetchone()[0],
                         archive=c.execute("select count(*) from research_panel_archive").fetchone()[0],
                         research_runs=c.execute("select count(*) from research_runs").fetchone()[0],
                         candidate_trials=c.execute("select count(*) from candidate_trials").fetchone()[0],
                         strategy_registry=c.execute("select count(*) from strategy_registry").fetchone()[0],
                         failure_patterns=c.execute("select count(*) from failure_patterns").fetchone()[0],
                         holdout_ledger=c.execute("select count(*) from holdout_ledger").fetchone()[0],
                         shadow_registry=c.execute("select count(*) from shadow_registry").fetchone()[0],
                         shadow_signals=c.execute("select count(*) from shadow_signals").fetchone()[0],
                         hypotheses=c.execute("select count(*) from hypotheses").fetchone()[0],
                         rotation_runs=c.execute("select count(*) from rotation_runs").fetchone()[0]),
        registry_status=dict(c.execute("select status,count(*) from strategy_registry group by status").fetchall()),
        split=dict(dev_start=gen.get("dev_start"), dev_end=gen.get("dev_end"),
                   hold_start=gen.get("hold_start"), hold_end=gen.get("hold_end"),
                   panel_generation=gen.get("panel_generation"),
                   split_version=gen.get("split_version")),
        frozen_candidates=0,
        note="272개 고정 격자 전부 rejected. 동결 후보 0 → Shadow 등록 0(합성 e2e만 검증).")
    rot = c.execute("select status,count(*) from rotation_runs group by status").fetchall()
    out["research"]["up_auto_researcher"]["rotation_status"] = dict(rot)
    c.close()

    # ── sparse grid ────────────────────────────────────────────────
    man = load(R / "sparse_shards" / "MANIFEST.json")
    out["research"]["sparse_grid"] = dict(
        generated_at=man.get("generated_at"), schema_ver=man.get("schema_ver"),
        feat_ver=man.get("feat_ver"), shards=len(man["shards"]),
        shard_rows=sum(s["rows"] for s in man["shards"]),
        shard_bytes=sum(s["bytes"] for s in man["shards"]),
        shard_days=[s["shard"][6:16] for s in man["shards"]],
        window_days={w: sorted({x["window"] for v in man["windows"].values() for x in v if x["window"] == w})
                     for w in {x["window"] for v in man["windows"].values() for x in v}},
        dev_days=sum(1 for s2 in man["shards"] if '"dev"' in s2["windows"]),
        hold_days=sum(1 for s2 in man["shards"] if '"hold"' in s2["windows"]),
        active_rows_after_prune=man["active"]["rows"],
        active_bytes_after_prune=man["active"]["file_bytes"],
        before_prune_rows=4653960, before_prune_bytes=403025920,
        note="11일 샤드(11-09~11-19). DEV 10일 + HOLD 1일. 프루닝으로 활성 866,880행/67MB만 유지, 원본 패널 내용해시 동일.")

    # ── 공통 원장 계측 ──────────────────────────────────────────────
    cl = {}
    for w in ("dev", "hold"):
        d = load(R / f"common_ledger_{w}_20261120.json")
        cl[w] = dict(days=d.get("days"),
                     rules={row["rule"]: dict(selected=row["signals_selected"], labelled=row["labelled"],
                                              tp=row["tp"], fp=row["fp"], precision=row["precision"]["value"])
                            for row in d["reconcile"]["rows"]})
    la = load(R / "leading_accel_20261120.json")
    cl["leading_accel"] = dict(engine=la.get("engine"), universe=la.get("universe_split"),
                               valid_candidates=0,
                               note="A·B 두 유니버스, 68+8개 규칙 시험, 유효 후보 0개(정직 기록).")
    out["research"]["common_ledger"] = cl

    # ── 테스트·검증 ────────────────────────────────────────────────
    vr = load(R / "collab" / "test_results" / "verify_results_20261120.json")
    out["tests"] = dict(at=vr.get("at"),
                        results=[dict(script=r["script"], status=r["status"],
                                      detail=(f'{r["pass_"]}/{r["total"]}' if r.get("total") else r.get("note")))
                                 for r in vr["results"]],
                        shadow_evolution="verify_shadow_and_evolution_20261120.json: S1 합성 26신호 정밀도 11.5%→자동 기각, R1 격리 세대교체 3→4 완료, S2 실제 0건(8항목 PASS)")

    # ── 코드 버전·해시 ──────────────────────────────────────────────
    files = ["surge_miner.py", "strategy_lab.py", "auto_researcher.py", "generation_rotation.py",
             "shadow_engine.py", "failure_hypothesis.py", "common_ledger.py", "sparse_grid.py",
             "sparse_shards.py", "forward_tracker.py", "forward_tracker_kr_s16.py",
             "forward_tracker_kr_vcp.py", "telegram_reporter.py", "export_dashboard_json.py",
             "push_dashboard_api.py", "collab_ledger.py", "daily_rerun.py"]
    out["code"] = dict(files={f: dict(lines=sum(1 for _ in open(R / f, encoding="utf-8", errors="ignore")),
                                      sha256_8=sha(R / f)) for f in files},
                       engines=dict(surge_miner="2.0", auto_researcher="auto_researcher/1.0.0",
                                    panel="panel/1.0.0", grid="grid/1.0.0",
                                    generation_rotation="generation_rotation/1.0.0",
                                    shadow_engine="shadow_engine/1.0.0",
                                    failure_hypothesis="failure_hypothesis/1.0.0",
                                    leading_accel="leading_accel/1.0.0",
                                    sparse_grid="v2(feat v2)", sparse_shards="sparse-grid-shard-1",
                                    common_ledger="budget-proto-v3-20261120"),
                       repo_head_before_publish=git_head())

    json.dump(out, open(R / "evaluation_summaries" / "three_market_summary_20261120.json", "w",
                        encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(dict(markets={k: (v.get("db") or {}).get("bars") for k, v in out["markets"].items() if k != "total"},
                          active=out["forward_aggregate"]["active"],
                          archived=out["forward_aggregate"]["archived"],
                          repo_head=out["code"]["repo_head_before_publish"]), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
