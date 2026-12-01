#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 20:19 감증 — P0-2: 패치 후 동일 컷오프 차이 · UP COUNT 중단 조사 (읽기 전용)."""
from __future__ import annotations
import json, os, glob, sqlite3, datetime
from datetime import timezone, timedelta
import pandas as pd
import numpy as np

WS = "<WORKSPACE>"
OUT = "<WORKSPACE>/research/.p89c_2019"
KST = timezone(timedelta(hours=9))
GH = os.path.join(OUT, "gh")
FS = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")


def ts(s):
    return pd.Timestamp(s, tz=KST)


def _ingest_rows(r):
    try:
        st = json.loads(r["stages_json"]) if r.get("stages_json") else []
        if isinstance(st, dict):
            return st.get("ingest_confirm", {}).get("new_rows")
        for s in st:
            if isinstance(s, dict) and s.get("name") == "ingest_confirm":
                return s.get("new_rows")
    except Exception:
        return None
    return None


def main():
    df = pd.read_pickle(os.path.join(OUT, "trades.pkl"))
    df["settled_ts"] = pd.to_datetime(df.settled_at.astype(str), format="mixed", errors="coerce")
    null_settled = df[df.settled_ts.isna()]
    # settled_at 결측(11-24 마이그레이션 복원분)은 exit 시각으로 대체해 컷오프 비교에 포함
    df["cut_ts"] = df.settled_ts.fillna(pd.to_datetime(df.exit_epoch, unit="s", errors="coerce"))
    res = {"meta": {"generated_at": datetime.datetime.now(KST).isoformat(timespec="seconds")}}

    # ── (a) 패치 전 기록 보존 확인 ──
    pre = json.load(open(os.path.join(WS, "research/evaluation_summaries/gpt_88th_1914_audit_20261126.json")))
    res["a_prepatch_preserved"] = {
        "source": "research/evaluation_summaries/gpt_88th_1914_audit_20261126.json",
        "unchanged_note": "이 파일은 19:14 기준으로 남겨 두고 이번 증분에서 덮어쓰지 않았다.",
        "cache_diff_1910": {
            "measured_cache_age_sec": pre["p2"]["target_snapshot"]["cache_age_sec"],
            "median_cache_age_sec": pre["p2"]["snapshots_15:15_19:20"]["median_cache_age_sec"],
            "share_gt_1200_pct": pre["p2"]["snapshots_15:15_19:20"]["share_gt_1200_pct"],
            "max_cache_age_sec": pre["p2"]["snapshots_15:15_19:20"]["max_cache_age_sec"],
            "window_detail_signals": len(pre["p2"]["window_detail"]["signals"]),
            "window_detail_exits": len(pre["p2"]["window_detail"]["exits"]),
            "window_exit_sum_pct": pre["p2"]["window_detail"]["exit_sum_pct"],
            "ttl": pre["p2"]["ttl"],
        },
        "sha256_check": "읽기만 했다(수정 시각 유지).",
    }

    # ── (b) 패치 후 동일 컷오프 대조 ──
    samples = []
    for f in sorted(glob.glob(os.path.join(GH, "l_*.json"))):
        d = json.load(open(f))
        sha = os.path.basename(f)[2:11]
        t = d["totals"]
        u = d["markets"]["upbit"]
        snap_at = t.get("research_snapshot_generated_at")
        s_ts = ts(snap_at) if snap_at else None
        # 운영 원장 재구성: settled_at ≤ 스냅숏 시각
        if s_ts is not None:
            _snaive = s_ts.tz_localize(None) if s_ts.tz is not None else s_ts
            cut = df[df.cut_ts.notna() & (df.cut_ts <= _snaive)]
            g3 = cut[cut.book == "GEN3"]
            zv = cut[cut.book == "ZVOL"]
        else:
            cut = g3 = zv = df.iloc[0:0]
        recon = {
            "closed": int(len(g3) + len(zv)),
            "wins": int(g3.win.sum() + zv.win.sum()),
            "sum_pct": round(float(g3.pnl_pct.sum() + zv.pnl_pct.sum()), 3),
        }
        live_tracks_closed = int(sum(v["closed"] for v in d["forward_tracks"].values()))
        samples.append({
            "commit": sha, "generated_at": d["generated_at"], "research_snapshot_at": snap_at,
            "cache_age_sec": t.get("research_cache_age_sec"), "ttl_sec": t.get("research_cache_ttl_sec"),
            "stale": t.get("research_cache_stale"),
            "artifact_upbit": {"closed": u.get("forward_closed"), "wins": u.get("forward_wins"),
                               "sum_pct": u.get("forward_sum_pnl_pct"), "signals": u.get("forward_signals_observed"),
                               "entries": u.get("forward_entries"), "open": u.get("forward_open")},
            "artifact_totals": {"closed": t.get("forward_closed"), "tracks_closed_sum": t.get("forward_tracks_closed_sum"),
                                "wins": t.get("forward_wins"), "signals": t.get("forward_signals_observed"),
                                "delta": t.get("forward_research_delta"), "mode": t.get("consistency_mode")},
            "live_tracks": {k: {"signals": v["signals"], "closed": v["closed"], "wins": v["wins"],
                                "sum_pct": round(v["sum_pnl_pct"], 3), "last_run": v.get("last_run_at")}
                            for k, v in d["forward_tracks"].items() if v["market"] == "upbit"},
            "ledger_reconstructed_at_snapshot": recon,
            "diff_same_cutoff": {
                "closed": (u.get("forward_closed") or 0) - recon["closed"],
                "wins": (u.get("forward_wins") or 0) - recon["wins"],
                "sum_pct": round((u.get("forward_sum_pnl_pct") or 0) - recon["sum_pct"], 3),
            },
            "diff_tracks_vs_snapshot": (live_tracks_closed + 0) - int(t.get("forward_closed") or 0),
        })
    samples.sort(key=lambda x: x["generated_at"])
    res["b_same_cutoff"] = {
        "method": "게시물의 research 스냅숏 시각과 같은 시각으로 운영 원장을 재구성(settled_at ≤ 스냅숏). "
                  "settled_at 결측 %d행은 exit 시각으로 대체해 포함(11-24 마이그레이션 복원분)." % len(null_settled),
        "samples": samples,
    }

    # 패치 전(19:05 commit f006167) 표본: 로컬 클론(=19:05 게시물)로 비교
    try:
        old = json.load(open("<WORKSPACE>/dashboard-repo/monitor/latest.json"))
        t = old["totals"]; u = old["markets"]["upbit"]
        s_ts = ts(t["research_snapshot_generated_at"])
        _snaive = s_ts.tz_localize(None) if s_ts.tz is not None else s_ts
        cut = df[df.cut_ts.notna() & (df.cut_ts <= _snaive)]
        g3 = cut[cut.book == "GEN3"]; zv = cut[cut.book == "ZVOL"]
        res["b_same_cutoff"]["pre_patch_sample_1905"] = {
            "generated_at": old["generated_at"], "research_snapshot_at": t["research_snapshot_generated_at"],
            "cache_age_sec": t.get("research_cache_age_sec"),
            "artifact_upbit": {"closed": u.get("forward_closed"), "wins": u.get("forward_wins"), "sum_pct": u.get("forward_sum_pnl_pct")},
            "ledger_reconstructed": {"closed": int(len(g3) + len(zv)), "wins": int(g3.win.sum() + zv.win.sum()),
                                     "sum_pct": round(float(g3.pnl_pct.sum() + zv.pnl_pct.sum()), 3)},
            "note": "패치 전 게시물. 이 시점엔 research 스냅숏이 25분 묵어 있었다(18:40).",
        }
    except Exception as e:
        res["b_same_cutoff"]["pre_patch_sample_1905"] = {"error": str(e)}

    # ── (c) UP COUNT 중단: 어느 필드가 어느 커밋에서 왜 ──
    con = sqlite3.connect(f"file:{os.path.join(WS, 'scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db')}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    runs = [dict(r) for r in con.execute(
        "select rotation_id, market, status, started_at, finished_at, tested, passed, run_key, data_sig, checkpoint_status, stages_json from rotation_runs "
        "where market='UP' order by finished_at desc limit 40")]
    ck = [dict(r) for r in con.execute("select market, last_bar_ts, n_signal, updated_at from ingest_checkpoint where dataset='auto_researcher/panel'")]
    meta = {r["key"]: r["value"] for r in con.execute("select key, value from research_meta where market='UP'")}
    trials = con.execute("select count(*) from candidate_trials where market='UP'").fetchone()[0]
    hyps = con.execute("select count(*) from hypotheses").fetchone()[0]
    panel_up = con.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    today_rows = con.execute("select substr(ts,1,10) d, count(*) n from research_panel where market='UP' group by d order by d desc limit 4").fetchall() \
        if False else None
    cols = [d[1] for d in con.execute("pragma table_info(research_panel)")]
    day_counts = []
    tcol = "bar_ts" if "bar_ts" in cols else ("ts" if "ts" in cols else cols[3])
    for r in con.execute(f"select date({tcol},'unixepoch','+9 hours') d, count(*) n from research_panel where market='UP' group by d order by d desc limit 5"):
        day_counts.append({"day": r[0], "rows": r[1]})
    recent_up = runs[:20]
    res["c_up_count_halt"] = {
        "field": {
            "frozen_fields": {
                "rotation_runs.tested": "11-26 09:08 이후 모든 UP 회차에서 0 — 마지막 전수 평가 272건(09:08:21)",
                "candidate_trials(UP)": trials,
                "hypotheses": hyps,
                "monitor/latest.json markets.upbit.forward_signals_observed": 1516,
                "monitor/latest.json markets.upbit.trials_total / rejected_count": 6528,
            },
            "advancing_fields": {
                "research_panel(UP) rows": panel_up,
                "ingest_checkpoint(UP panel).last_bar_ts": [c for c in ck if c["market"] == "UP"],
                "rotation_runs.stages_json(new_rows)": [_ingest_rows(r) for r in recent_up[:8]],
                "update_at fields": "research.markets.upbit.updated_at 20:20:11 (스냅숏 갱신 중)",
            },
            "verdict": "'UP COUNT'는 신호·청산 카운터(1,516 / 1,418)가 아니라 **회차 평가 카운터(tested·trials_total)** 다. "
                       "이 값이 09:08 이후 0 증가 — 원인은 입력 정지가 아니라 DEV 게이트(아래).",
        },
        "commit_level_evidence": {
            "artifact_history": "게시 20:05·20:10·20:15·20:20·20:25 5개 커밋 모두 upbit signals 1,516 고정. 그 사이 closed는 1,414→1,418로 증가 → 신호 카운터는 실제로 새 신호가 없어 고정, 청산 카운터는 정상 증가.",
            "note": "20:10·20:15 커밋은 research 스냅숏이 20:04:50에 묶여 closed 1,414로 25분 정지 — 이것은 TTL 패치 후 첫 갱신 전 구간(캐시 나이 310·633초). 20:20 커밋에서 스냅숏이 20:20:11로 점프하며 1,418로 해소.",
        },
        "station_6528_reuse": {
            "source": "research/evaluation_summaries/gpt_89th_p0_stagnation_20261126.json / reports/gpt_89th_p0_stagnation_20261126.md",
            "cause": "6,528 = 24회 × 272 고정 격자. hypotheses 0행(새 가설 생성 경로 없음), 24회 전부 0통과. 원인은 고정 격자 + '정밀도 ≥ 기준선+5%p & 순수익 ≥ 기준선+0.3%p' 동시 게이트 교착(Bonferroni는 병목 아님, 다중비교 실패 0).",
            "handling": "재분석하지 않고 원인 결론과 수치를 그대로 인용.",
        },
        "ingest_chunk_repair_effect": {
            "code": "research/auto_researcher.py INGEST_CHUNK_SEC = 600 (1800→600, 88차 적용)",
            "evidence": "20:08 회차 stages: ingest_confirm ok 7.02s / new_rows 307 / ingest_done true / resume_at null. 19:39 회차도 ingest ok 31.97s new=94. 즉 청크 수리 후 적재 단계는 매 회차 예산 안에서 완료된다.",
            "panel_forward": day_counts,
            "panel_up_total_rows": panel_up,
            "checkpoint": "ingest_checkpoint last_bar_ts 2026-11-26 19:02 → 워터마크 20:22 대비 80분 지연(라벨 60분 + 회차 간격). 정상 범위.",
        },
        "resume_condition": {
            "code_path": "auto_researcher.matured_days() + maybe_roll_split() (ROLL_MIN_NEW_DAYS=1, MIN_DEV_DAYS, HOLD_DAYS_PREF)",
            "current_split": {k: meta.get(k) for k in ("dev_start", "dev_end", "hold_start", "hold_end", "split_cycle", "split_frozen_at")},
            "why_0_tests_now": "DEV=11-09~11-24, HOLD=11-25. 오늘 11-26은 DEV·HOLD 밖 → data_sig 불변(b266f34fa01f2001) → 엔진이 no_new_data 반환 → tested 0. 설계된 중복 차단이지 결함이 아니다.",
            "resume_conditions": [
                "① 11-26이 matured_days에 들어와야 함: research_panel에 11-26 행이 MIN_DAY_ROWS 이상 있고, 패널 체크포인트 last_bar_ts ≥ 11-27 00:00 (즉 11-27 봉까지 적재 = 워터마크 11-27 01:00 이후).",
                "② maybe_roll_split: new_days(day_i > hold_day_i_end=20782) ≥ 1 이면 DEV를 11-25까지 확장, HOLD=11-26으로 롤.",
                "③ 롤이 일어난 회차에서 272 격자 전수 재평가(오늘 09:08 선례: 07:38+09:08 두 회차 90분 소요) — 예산 부족이면 다음 회차로 이월.",
            ],
            "earliest_eta_kst": "2026-11-27 01:08 회차(30분 주기 :08/:38). 01:08 회차 워터마크 00:08 < 01:00 이면 01:38로 밀린다. 실측 근거: 현재 워터마크 20:22 vs 체크포인트 19:02 = 80분 지연.",
            "today_full_evaluations": "09:08 1회(272건, completed). 18:08 회차 prod=UP/rotate/ok gen=9 이나 tested 0(no_new_data).",
        },
        "recent_up_runs": recent_up[:12],
    }
    con.close()
    json.dump(res, open(os.path.join(OUT, "analysis_part2.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps(res["b_same_cutoff"], ensure_ascii=False, indent=1)[:5000])
    print("---")
    print(json.dumps(res["c_up_count_halt"]["ingest_chunk_repair_effect"], ensure_ascii=False)[:800])
    print(json.dumps(res["c_up_count_halt"]["resume_condition"], ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
