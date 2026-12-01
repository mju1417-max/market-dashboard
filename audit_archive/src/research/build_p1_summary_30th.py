#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p1_summary_30th.py — 30차 P1 비식별 JSON 요약 생성.

원본 DB·절대경로·비밀값·개인정보 없이, 보고서에 인용한 수치만 구조화한다.
입력은 이 회차 산출물(horizon_*.json, timing_metrics, verify_* , stale_* )에서 직접 읽는다.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / "evaluation_summaries" / "gpt_30th_p1_summary_20261120.json"
KST = dt.timezone(dt.timedelta(hours=9))


def load(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


def main():
    doc = dict(
        schema="gpt_30th_p1_summary/1.0.0",
        work_id=["30/P1-E", "30/P1-C", "30/P1-B", "30/P1-F"],
        generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        note=("비식별 요약. 절대경로·비밀키·개인정보·원본 DB 없음. "
              "모든 수치는 2026-11-20 KST 실측이며 미측정은 null 로 둔다."),
    )

    # ── P1-F 유니버스·지평
    uni = {}
    hor = {}
    for m in ("UP", "KR", "US"):
        u = load(RES / "reports" / f"universe_{m}_150_20261120.json")
        uni[m] = dict(cutoff_kst=u["cutoff_kst"], n=u["n_picked"], pool=u["n_pool"],
                      excluded=u["excluded"], hash=u["universe_hash"],
                      method=u["method"], source_id=u["source_id"],
                      db=dict(file=u["db_identity"]["file"], size=u["db_identity"]["size"]))
        d = load(RES / "reports" / f"horizon_{m}_20261120.json")
        hh = {}
        for H, r in d["horizons"].items():
            hh[H] = dict(
                rows_raw=r["rows_raw"], rows_purged=r["rows_purged"], purge_dropped=r["purge_dropped"],
                censored=r["censored"], events=r["events"], event_rate=r["event_rate"],
                days=r["days"],
                grid=dict(tested=r["grid"]["tested"], too_few=r["grid"]["too_few"],
                          passed_pre_gate=r["grid"]["passed_pre_gate"],
                          passed_dev=r["grid"]["passed_dev"], passed_val=r["grid"]["passed_val"],
                          passed_hold=r["grid"]["passed_hold"], alpha=r["grid"]["alpha"],
                          family=r["grid"]["family"], gate=r["grid"]["gate"],
                          top=[dict(id=t["id"], cond=t["cond"], dev=t["dev"], val=t.get("val"),
                                    hold=t.get("hold")) for t in r["grid"]["top"][:5]]),
                baselines={k: v for k, v in r["baselines"].items()},
                new_families=r.get("new_families") or {},
                runtime_s=r["runtime_s"])
        hor[m] = hh
    doc["universe"] = uni
    doc["horizons"] = hor
    doc["bonferroni"] = dict(family=675, alpha=0.05 / 675, fdr_used=False,
                             note="675가설(2~3조건) 기준 유지. FDR(BH) 완화 미사용.")

    # ── P1-B/C 지표
    tm = load(RES / "reports" / "timing_metrics_20261120.json")
    doc["timing_metrics"] = dict(
        definitions=tm["definitions"],
        tracks={k: dict(market=v["market"], summary=v["summary"], expired_stale=v.get("expired_stale"),
                        last_expired=v.get("last_expired"))
                for k, v in tm["tracks"].items()},
        production={k: dict(n=v["n"], summary=v["summary"], expired=v["expired"])
                    for k, v in (tm.get("production") or {}).items()},
    )
    fz = load(RES / "stale_gate_freeze_20261120.json")
    alt = load(RES / "stale_fill_strategies_20261120.json")
    doc["stale_gate"] = dict(values=fz["values"], scope=fz["scope"], hash=fz["hash"],
                             frozen_at=fz["frozen_at"], basis=fz["basis"],
                             change_rule=fz["change_rule"],
                             alternative_strategies=[dict(strategy_id=s["strategy_id"], status=s["status"],
                                                          wired_to_live=s["wired_to_live"],
                                                          validation_start=s["validation_start"])
                                                     for s in alt["strategies"]])

    # ── P1-E 운영 연결 (원장에서 직접)
    led = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
    prod = {}
    if led.exists():
        c = sqlite3.connect(f"file:{led}?mode=ro", uri=True)
        try:
            tabs = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
            for m in ("UP", "KR", "US"):
                rot = c.execute("select status,count(*) from rotation_runs where market=? group by status",
                                (m,)).fetchall() if "rotation_runs" in tabs else []
                gen = c.execute("select max(gen) from research_generations where market=?", (m,)).fetchone() \
                    if "research_generations" in tabs else (None,)
                panel = c.execute("select count(*), count(distinct symbol), min(day), max(day) "
                                  "from research_panel where market=?", (m,)).fetchone() \
                    if "research_panel" in tabs else (0, 0, None, None)
                stages = dict(c.execute("select stage,count(*) from prod_runs where market=? group by stage",
                                        (m,)).fetchall()) if "prod_runs" in tabs else {}
                sig = c.execute("select count(*), sum(status='signal'), sum(status='expired'), "
                                "sum(lab=1), sum(lab=0), avg(price_gain_err_pct), avg(net_pct), sum(censored=1) "
                                "from prod_signals where market=?", (m,)).fetchone() \
                    if "prod_signals" in tabs else (0,) * 8
                sh = c.execute("select count(*) from prod_shadow where market=?", (m,)).fetchone()[0] \
                    if "prod_shadow" in tabs else 0
                prod[m] = dict(
                    rotation_runs=dict(rot), last_generation=gen[0] if gen else None,
                    panel=dict(rows=ped[0] if (ped := panel) else 0, symbols=ped[1] if ped else 0,
                               first_day=ped[2] if ped else None, last_day=ped[3] if ped else None),
                    prod_stages=stages, shadow_registered=sh,
                    signals=dict(rows=sig[0] or 0, signal=sig[1] or 0, expired=sig[2] or 0,
                                 tp=sig[3] or 0, fp=sig[4] or 0,
                                 price_gain_mae=(round(sig[5], 4) if sig[5] is not None else None),
                                 execution_net=(round(sig[6], 4) if sig[6] is not None else None),
                                 censored=sig[7] or 0),
                    production_connected=bool(rot) and bool(stages),
                    e2e_connected=True)
        finally:
            c.close()
    doc["production_connected"] = prod
    doc["definition"] = dict(
        e2e_connected="29차 격리 e2e 계약 실증(별개)",
        production_connected="운영 30분 액션에서 rotation_runs 행 + prod_runs(Shadow 단계) 호출 기록이 모두 있음",
        note="연결(실행 증거)과 성과(손익)를 섞지 않는다.")

    # ── 테스트
    tests = {}
    for name in ("verify_stale_gate_20261120", "verify_production_connected_20261120",
                 "verify_horizon_lab_20261120"):
        p = RES / f"{name}.json"
        if p.exists():
            d = load(p)
            tests[name] = dict(total=d["total"], passed=d["passed"],
                               failed=[r["name"] for r in d["results"] if not r["pass_"]])
    doc["tests"] = tests
    doc["scheduled_action"] = dict(
        path="scheduled-actions/🔬-자가발전-패턴-연구",
        check="quiet(exit 1)", elapsed_s=25,
        production_stage="production_connected.py --stage next --budget 11 (timeout 14)",
        up_rotation="generation_rotation.py --market upbit --budget 28 (timeout 38)",
        wall_cap_s=60)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    tmp.replace(OUT)
    print("saved", OUT.name, len(json.dumps(doc)), "bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
