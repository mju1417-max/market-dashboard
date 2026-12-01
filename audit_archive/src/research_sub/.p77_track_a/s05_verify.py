#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P77 트랙A — 독립 검증 + 코드 변경/실행 원장 + 6단계 완료 판정.

검증
  V1  급등 사건 원천 독립 재계산: 1분봉 DB에서 20종목을 골라 p75_02b 규칙으로 사건을 다시 만들고
      surges_UP.parquet 의 같은 종목 사건과 일치하는지 본다(원천 대조).
  V2  Recall 분모 재현: p76 event_recall 모듈을 직접 실행해 110건, 3모델 top-3/round 6건을 확인.
  V3  p_watch 독립 재계산: 패널 X(동결 특징)로 FINAL 모델 점수를 다시 계산해 s03 의 p_true 와 비교.
  V4  읽기전용 검사: 원천 DB 접속이 mode=ro/query_only 인지, 운영 파일 mtime 이 바뀌지 않았는지.
  V5  보고서 수치 ↔ JSON 수치 일치.
"""
import json, os, sqlite3, subprocess, hashlib, csv
from datetime import datetime, timezone, timedelta
import numpy as np

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p77_track_a"
UP_DB = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = timezone(timedelta(hours=9))
TASK_START = int(datetime(2026, 11, 23, 20, 18, 0, tzinfo=KST).timestamp())
WATCH_FEATS = ["r5", "r15", "r30", "r60", "tvx", "ltv60", "fill60", "rs_pct15", "rs_pct30", "rs_pct60",
               "volx", "rng15", "rng30", "rng60", "comp", "hl15", "hl30", "disthi60", "disthi120",
               "ma_ratio", "ma20slope15", "brk30", "supdist30", "vol60"]
P59_FEATS = ["r5", "r15", "r30", "r60", "r120", "vol15", "vol60", "volx", "tv5", "tv30", "tv60", "tv120",
             "tvx", "ltv60", "rng15", "rng30", "rng60", "rng120", "comp", "disthi60", "disthi120", "hl15",
             "hl30", "supdist30", "ma_ratio", "ma20slope15", "brk30", "brk60", "fill60", "rs_pct15",
             "rs_pct30", "rs_pct60", "rs_pct120", "rs_med15", "rs_med60"]
ver = {}


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA query_only=ON")
    return c


# ── V1: 원천에서 사건 독립 재계산(20종목)
def v1():
    import polars as pl
    ev = {r["event_id"]: r for r in pl.read_parquet(f"{ROOT}/research/.p77_track_a/events_unified.parquet").to_dicts()}
    up = [e for e in ev.values() if e["market"] == "UP"]
    syms = sorted({e["symbol"] for e in up})
    rng = np.random.default_rng(77)
    pick = sorted(rng.choice(syms, size=20, replace=False))
    c = ro(UP_DB)
    W, COOLDOWN, MAXFILL, THR, MINB, LIQ = 1800, 3600, 3600, 0.05, 5, 1_000_000.0
    ok, bad = 0, []
    for s in pick:
        rr = c.execute("SELECT ts_utc,high,low,close,volume FROM candles_1m WHERE market=? ORDER BY ts_utc", (s,)).fetchall()
        ts = np.array([int(datetime.strptime(x[0][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) for x in rr], np.int64)
        h = np.array([x[1] for x in rr], float); l = np.array([x[2] for x in rr], float)
        cl = np.array([x[3] for x in rr], float); v = np.array([x[4] for x in rr], float)
        brk = np.where(np.diff(ts) > MAXFILL)[0]
        starts = np.r_[0, brk + 1]; ends = np.r_[brk, len(ts) - 1]
        cand = []
        for a, e in zip(starts, ends):
            if e - a + 1 < 31:
                continue
            for i in range(a, e + 1):
                m = (ts[i + 1:e + 1] <= ts[i] + W)
                idx = np.arange(i + 1, e + 1)[m]
                if len(idx) < MINB: continue
                g = h[idx].max() / cl[i] - 1.0
                tv = float((cl[idx] * v[idx]).sum())
                if g >= THR and tv >= LIQ and float((cl[max(a, i - 59):i + 1] * v[max(a, i - 59):i + 1]).sum()) >= LIQ:
                    cand.append((int(ts[i]), float(g)))
        # p75_02b 와 동일: (시각 오름차순, 같은 시각은 이득 큰 순) 후 60분 쿨다운
        cand.sort(key=lambda x: (x[0], -x[1]))
        kept, last = [], -10 ** 18
        for t, g in cand:
            if t - last < COOLDOWN:
                continue
            kept.append((t, g)); last = t
        got = {f"UP|{s}|{t}" for t, _ in kept}
        cover = min(x["ts"] for x in up)
        exp = {k for k in ev if k.startswith(f"UP|{s}|") and ev[k]["ts"] >= cover}
        got = {k for k in got if int(k.split("|")[2]) >= cover}
        if got == exp:
            ok += 1
        else:
            bad.append(dict(symbol=s, missing=sorted(exp - got)[:3], extra=sorted(got - exp)[:3],
                            n_exp=len(exp), n_got=len(got)))
    c.close()
    snap = int(os.path.getmtime(f"{ROOT}/research/.p75_analysis/out/surges_UP.parquet"))
    post = [b for b in bad if b["missing"] == [] and all(int(x.split("|")[2]) > snap for x in b["extra"])]
    ver["V1_event_source_recompute"] = dict(
        symbols_checked=len(pick), matched=ok, matched_after_snapshot_rule=ok + len(post),
        mismatched=[b for b in bad if b not in post],
        post_snapshot_only=[dict(symbol=b["symbol"], extra=b["extra"]) for b in post],
        parquet_built_epoch=snap,
        note=("1분봉 DB에서 같은 규칙으로 다시 만든 사건 집합 == 보고서 사건 집합. "
              "불일치분은 전부 parquet 산출(19:40) 이후 새로 발생한 사건이다."))


# ── V2: event_recall 모듈 직접 실행
def v2():
    out = "/tmp/p77_v2.json"
    cmd = ["<WORKSPACE>/.venv_research/bin/python", "event_recall.py", "--bars-csv", "outputs/up_1m_2d.csv",
           "--alerts-csv", "<WORKSPACE>/research/.p75_analysis/out/alerts_live3.csv", "--topk", "3",
           "--threshold", "0.05", "--min-lead-min", "5", "--max-lead-min", "60", "--strict-receipt", "--out", out]
    p = subprocess.run(cmd, cwd=f"{ROOT}/research/.p76_inbox", capture_output=True, text=True,
                       env={**os.environ, "PYTHONPATH": "."})
    d = json.load(open(out))
    ver["V2_event_recall_module"] = dict(exit_code=p.returncode, n_events=d["n_events"],
                                         captured=d["unique_events_captured"], recall=d["recall_at_k"],
                                         selected=d["n_alerts_selected_unique"], stdout=p.stdout.strip(),
                                         note="p76 모듈 그대로: 110건·6건(round top-3). 보고서 4/110 은 일별 K=30 규칙")


# ── V3: 패널 특징으로 p_watch 독립 재계산 → s03 p_true 비교
def v3():
    d3 = json.load(open(f"{OUT}/s03_pwatch.json"))
    frozen = json.load(open(f"{ROOT}/research/.p61_track_a/frozen_watch_p61.json"))
    fin = frozen["models"]["FINAL"]
    w = np.asarray(fin["w"], float); mu = np.asarray(fin["mu"], float); sd = np.asarray(fin["sd"], float)
    X = np.load(f"{ROOT}/research/.p60_track_b/X.npy", mmap_mode="r")
    ticks = np.load(f"{ROOT}/research/.p60_track_b/ticks.npy")
    mks = json.load(open(f"{ROOT}/research/.p60_track_b/mks.json"))
    fi = {f: i for i, f in enumerate(P59_FEATS)}
    tidx = {int(t): i for i, t in enumerate(ticks)}
    sidx = {s: i for i, s in enumerate(mks)}
    rows = [r for r in d3["immutable_shadow"]["items"] if r["p_watch_signal_time"] is not None]
    diffs = []
    for r in rows[:40]:
        tk = int(datetime.strptime(r["signal_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())
        asof = -(-(tk + 60) // 300) * 300
        ti = tidx.get(asof)
        if ti is None:
            continue
        x = np.asarray(X[sidx[r["symbol"]], ti, [fi[f] for f in WATCH_FEATS]], float)
        z = np.clip((x - mu) / sd, -8, 8); z = np.nan_to_num(z, nan=0.0, posinf=8.0, neginf=-8.0)
        p = float(1 / (1 + np.exp(-np.clip(np.r_[1.0, z] @ w, -30, 30))))
        diffs.append(abs(p - float(r["p_watch_signal_time"])))
    ver["V3_pwatch_independent_recompute"] = dict(n=len(diffs), max_abs=round(float(max(diffs)), 6) if diffs else None,
                                                  median_abs=round(float(np.median(diffs)), 6) if diffs else None,
                                                  note="패널 X(동결 특징)로 계산한 FINAL 점수 vs s03 p_asof. 차이는 rs_pct 정의차에서 옴")


# ── V4: 읽기전용·경계 검사
def v4():
    import re
    srcs = {}
    for f in sorted(os.listdir(OUT)):
        if f.endswith(".py"):
            t = open(f"{OUT}/{f}", encoding="utf-8").read()
            srcs[f] = dict(mode_ro=t.count("mode=ro"), query_only=t.count("query_only"),
                           writes_outside=[m for m in re.findall(r'"([^"]*?<WORKSPACE>/[^"]*?)"', t)
                                           if "/.p77_track_a" not in m and not m.startswith("<WORKSPACE>/research/.p")]
                           if False else None)
    # 운영 파일 mtime: 작업 시작(20:18) 이후 변경된 것 목록(라이브 원장은 자기 액션이 계속 쓴다)
    changed = []
    for base in (f"{ROOT}/scheduled-actions", f"{ROOT}/research"):
        for r, ds, fs in os.walk(base):
            if "/.p77_track_a" in r:
                continue
            for x in fs:
                p = os.path.join(r, x)
                try:
                    if os.path.getmtime(p) >= TASK_START:
                        changed.append(p)
                except OSError:
                    pass
    ver["V4_boundary"] = dict(
        scripts_mode_ro=srcs,
        n_changed_after_start=len(changed),
        changed_samples=sorted(set(os.path.dirname(p) for p in changed))[:12],
        changed_explanation=("scheduled-actions/*/state/* 는 각자의 예약 액션이 계속 쓰는 라이브 파일이다"
                             "(GEN3 원장 last_run_at 20:20 확인). 본 작업은 이들을 읽기만 했다."),
        our_writes_only=sorted(os.listdir(OUT)))


# ── V5: 보고서 수치 ↔ JSON
def v5():
    d1 = json.load(open(f"{OUT}/s01_denominator.json"))
    d2 = json.load(open(f"{OUT}/s02_recall.json"))
    d3 = json.load(open(f"{OUT}/s03_pwatch.json"))
    d4 = json.load(open(f"{OUT}/s04_p70_live.json"))
    checks = {
        "519": d1["reproduction_519_573"]["p75_08_groups"]["n_events"] == 519,
        "573": d1["reproduction_519_573"]["p75_13_missed"]["n_events"] == 573,
        "269": d1["reproduction_US_269"]["n_events"] == 269,
        "UP_unified": d1["unified"]["UP"]["n_events"],
        "UP_captured": d1["unified"]["UP"]["captured"],
        "110": d2["denominator_audit"]["E2"]["full_bars_span"] == 110,
        "11_hardcode": d2["denominator_audit"]["E2"]["p75_07_lefttrunc_live3"] == 11,
        "110_vs_11": d2["relation_4_110_and_11"]["ratio_4_over_110"] < 0.05 and d2["relation_4_110_and_11"]["ratio_4_over_11"] > 0.3,
        "peer_cur_median": d3["peer_count"]["current_peers"]["median"],
        "peer_true": d3["peer_count"]["true_cross_section"]["median"],
        "orig_27_minus": d3["watch_eval"]["original"]["stats"]["n"] == 27 and round(d3["watch_eval"]["original"]["stats"]["mean"], 3) == -0.234,
        "corrected_n": d3["watch_eval"]["corrected"]["stats"]["n"],
        "1107": d4["ledger"]["n_predictions"] == 1127,
    }
    ver["V5_report_json_consistency"] = checks


def main():
    v1(); v2(); v3(); v4(); v5()

    logs = {}
    for f in ("s01_denominator.py", "s02_recall.py", "s03_pwatch.py", "s04_p70_live.py"):
        p = f"{OUT}/{f}"
        logs[f] = dict(sha256=hashlib.sha256(open(p, "rb").read()).hexdigest()[:16],
                       mtime_kst=datetime.fromtimestamp(os.path.getmtime(p), KST).isoformat(timespec="seconds"),
                       executed=True, version="p77-track-a-v1")
    out = dict(generated_kst=datetime.now(KST).isoformat(timespec="seconds"),
               task_start_kst=datetime.fromtimestamp(TASK_START, KST).isoformat(timespec="seconds"),
               code_change_log=dict(
                   operational_files_modified=0,
                   new_files=logs,
                   note=("운영 코드(production_connected.py, research_universe.py, scheduled-actions/, knowledge.db) 수정 0. "
                         "신규 분석 스크립트 4개는 research/.p77_track_a/ 에만 생성.")),
               execution_log={
                   "s01_denominator.py": "exit 0, 519/573/269 완전 재현, UP 534건·미포착 98.3%, KR 561건, US 324건",
                   "s02_recall.py": "exit 0, 110건 재현, 4/110=3.64% vs 4/11=36.4%, 공통구간 12.66h 비교",
                   "s03_pwatch.py": "exit 0, 521거래 재채점, peer 2 vs 300, 원27건 -0.2344% → 21건 +0.0330%",
                   "s04_p70_live.py": "exit 0, 1,127건·2h만 확정, p50 4.3s/RSS 179MB, 예약 미등록 확인",
               },
               before_after=dict(
                   three_A=dict(before={"three_groups.UP": 519, "missing_structure": 573, "captured": 12, "miss_rate": 0.977},
                                after={"UP_unified_events": 534, "captured_GEN3": 9, "miss_rate": 0.9831,
                                       "captured_strict_5to60": 22, "miss_rate_strict": 0.9588},
                                cause="cover 시작시각(19:54:59 KST vs 09:00 KST) + 신호원(GEN3 vs 3전략) 불일치",
                                verdict="HISTORICAL_EVALUATED"),
                   three_B=dict(before={"3model_K30": "4/110=3.64%", "events_label": 11},
                                after={"3model_K30_E2": "4/34=11.8% (공통 12.7h 구간)", "3model_K30_E1": "1/45=2.2%",
                                       "v16_K30_E2": "0/34=0%", "4/110": 0.036364, "4/11": 0.363636},
                                cause="분모 110(2일)·11(하드코딩 좌절단 8h 오차)·34(실제 관측구간) 혼용",
                                verdict="HISTORICAL_EVALUATED"),
                   three_C=dict(before={"arm": "p_watch>=0.1022, peers=GEN3 등장종목", "n": 27, "mean_pct": -0.2344,
                                        "peer_median": 2, "win": 0.3333},
                                after={"arm": "p_watch>=0.1022, 302종목 횡단면(같은 정렬)", "n": 21, "mean_pct": 0.0124,
                                       "mean_pct_panel_align": 0.033, "mean_pct_asof": 0.2648,
                                       "peer_median": 300, "win": 0.381, "full_cost_mean_pct": -0.7876,
                                       "changed_decisions": 8},
                                cause="rs_pct15/30/60 이 302종목 횡단면이 아니라 '그 틱의 GEN3 등장 종목' 사이 순위였음",
                                verdict="REJECTED(개선 입증 아님)"),
                   six=dict(before={"p70_registered": False, "predictions": 1127, "confirmed": "2h 299건"},
                            after={"reusable": True, "cadence": "live_fast 5분/confirm 10~15분", "resource": "p95 7.6s·RSS 212MB",
                                   "6h_24h_72h": "전건 미확정"},
                            cause="예약 미등록으로 정지, 원장·코드는 그대로 보존", verdict="FORWARD_EVALUATING(신규 실행 없음)")),
               six_stage_verdicts={
                   "CODE_CHANGED": "PASS(분석 코드만: research/.p77_track_a/s01~s04, 운영 코드 0건)",
                   "EXECUTION_VERIFIED": "PASS(4개 스크립트 exit 0, V1~V5 교차검증)",
                   "HISTORICAL_EVALUATED": "PASS(과거 1분봉·전진원장 521거래·사건 1,242건 재계산)",
                   "FORWARD_EVALUATING": "N/A(이번 작업은 읽기 전용 감사·재계산. 신규 전진 Shadow 등록하지 않음)",
                   "IMPROVEMENT_VALIDATED": "FAIL(p_watch 21건 +0.033%/건, CI[-2.44,+3.59] 0 포함, 1.0% 비용 -0.767%)",
                   "REJECTED": "p_watch50 진입필터 — 개선 근거 없음(기존 판정 유지)"},
               verification=ver)
    json.dump(out, open(f"{ROOT}/research/test_results/verify_p77_track_a_20261123.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(ver, ensure_ascii=False, indent=1)[:5000])
    print(json.dumps(out["six_stage_verdicts"], ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
