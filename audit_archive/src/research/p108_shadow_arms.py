#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 동결 5공식(A~E) **비거래 Shadow 병렬 관측** — 기존 `🔬 자가발전 패턴 연구` 회차 안에서만 돈다.

- 새 예약 액션·슬롯을 만들지 않는다. `check.sh` 가 P108 엔진 다음에 이 파일을 1회 호출한다.
- `live_enabled=false` — 실주문·추천·예산집행 경로가 없다. 표본 원장을 읽어 관측만 기록한다.
- 동결 시각(`FREEZE_TS`) 이후 표본만 **독립 미래(forward)** 로 센다. 그 이전 표본은
  `reference` 로 따로 세어 "동결 시점 수치의 재현"만 확인한다(최종 판정에 쓰지 않는다).
- 승격 6건·보류 3건은 실전 후보에서 제외(`excluded_live_candidate`)하고 비교 기준으로만 남긴다.

사용
  python3 research/p108_shadow_arms.py --state "<action>/state" --budget 3
  python3 research/p108_shadow_arms.py --state ... --status      # 현재 요약만 출력
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
RES = WS / "research"
sys.path.insert(0, str(RES))
import p108_engine as E                                  # noqa: E402

KST = timezone(timedelta(hours=9))
FREEZE_AT = "2026-12-02 20:45:00"
FREEZE_TS = int(datetime.strptime(FREEZE_AT, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())
FREEZE_DAY = 20789
VERSION = "p108_shadow_arms/1.0.0"

BASE_C = [
    {"feature": "ret_from_open", "op": ">=", "thr": 0.05970149114727974},
    {"feature": "range_pos", "op": ">=", "thr": 0.2857142984867096},
]

ARMS = {
    "A": dict(name="눌림+거래량", conds=[
        {"feature": "ret_from_open", "op": "<=", "thr": -0.10843373835086823},
        {"feature": "vol_ratio", "op": ">=", "thr": 0.9260066151618958}]),
    "B": dict(name="눌림+얇은 매도잔량", conds=[
        {"feature": "log_ask_depth", "op": "<=", "thr": 17.495963710302536},
        {"feature": "ret_from_open", "op": "<=", "thr": -0.10843373835086823}]),
    "C": dict(name="승격 1호식+매수호가 불균형", conds=BASE_C + [
        {"feature": "depth_imb", "op": ">=", "thr": 0.16370402647223514}]),
    "D": dict(name="승격 1호식+스프레드", conds=BASE_C + [
        {"feature": "spread_bp", "op": ">=", "thr": 28.1}]),
    "E": dict(name="승격 1호식+체결 우위", conds=BASE_C + [
        {"feature": "bar5_imb", "op": ">=", "thr": 1.0868}]),
}

EXCLUDED = {
    "promoted": {
        "2ef5aa11c253d9de": "최신 표본 순수익 음수(11-30~12-02 -0.13~-0.90) · 비교 기준",
        "64a2ab7545a97709": "최신 표본 -0.37~-0.50 · hold_pending_oos",
        "9119ab759e0e8038": "최신 표본 -0.63~-0.90",
        "801e71ac4e5f8b37": "최신 표본 -0.46~-0.60",
        "697beb36a7248202": "최신 표본 -0.91 · hold_pending_oos",
        "4cabb26e9991a9fe": "최신 표본 -0.94 · hold_pending_oos",
    },
    "hold": {
        "64a2ab7545a97709": "DEV 음수 · OOS 개선이 비용 기준 차이",
        "697beb36a7248202": "DEV 음수 · OOS 개선이 비용 기준 차이",
        "4cabb26e9991a9fe": "DEV 음수 · OOS 개선이 비용 기준 차이",
    },
    "rule": "실전 후보에서 제외. 전진 Shadow 판정 대상도 아니다. 실패 학습·비교 기준으로만 보존.",
}


def spec_hash(arm):
    body = dict(arm=arm, conds=ARMS[arm]["conds"], tp=5.0, hold_min=120, stop=None,
                cost="stored", entry="first 1m bar open after receipt ≤180s", version=VERSION)
    return hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]


def db_open(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(path), timeout=20)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("""CREATE TABLE IF NOT EXISTS p108_shadow_obs(
        arm TEXT, spec_hash TEXT, symbol TEXT, bar_ts INTEGER, day_i INTEGER,
        cohort TEXT, net REAL, gross REAL, cost REAL, hit INTEGER, entry_ts INTEGER,
        seen_at TEXT, PRIMARY KEY(arm, symbol, bar_ts))""")
    c.execute("CREATE INDEX IF NOT EXISTS ix_shadow_cohort ON p108_shadow_obs(cohort, day_i)")
    c.commit()
    return c


def _epi(day, ts, sym, net):
    if len(net) < 3:
        return dict(n=0, mean=None, ci_lo=None)
    ep = E._episode_stats(np.asarray(day, dtype=np.int64), np.asarray(ts, dtype=np.int64),
                          np.asarray(sym, dtype=np.int64), np.asarray(net, dtype=float))
    return dict(n=ep["n"], mean=ep["mean"], ci_lo=ep["ci_lo"])


def summarize(c):
    out = {}
    for arm in ARMS:
        a = {}
        for cohort in ("reference", "forward"):
            rows = c.execute("select day_i, bar_ts, symbol, net, gross, hit, cost from p108_shadow_obs"
                             " where arm=? and cohort=? order by bar_ts", (arm, cohort)).fetchall()
            if not rows:
                a[cohort] = dict(n=0, status="no_samples")
                continue
            d = pd.DataFrame(rows, columns=["day_i", "bar_ts", "symbol", "net", "gross", "hit", "cost"])
            net = d.net.values.astype(float)
            symc = np.unique(d.symbol.values, return_inverse=True)[1]
            ep = _epi(d.day_i.values, d.bar_ts.values, symc, net)
            daily = d.groupby("day_i").net.sum()
            eq = daily.cumsum().values
            peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
            a[cohort] = dict(
                n=int(len(d)), days=int(d.day_i.nunique()), mean=round(float(net.mean()), 4),
                median=round(float(np.median(net)), 4), win=round(float((net > 0).mean()), 4),
                prec=round(float(d.hit.mean()), 4), mean_cost=round(float(d.cost.mean()), 4),
                daily={str(int(k)): round(float(v), 3) for k, v in daily.items()},
                daily_total=round(float(daily.sum()), 3),
                daily_mdd=round(float((eq - peak).min()), 3),
                ep_n=ep["n"], ep_mean=ep["mean"], ep_ci_lo=ep["ci_lo"],
                worst3=[round(float(x), 2) for x in np.sort(net)[:3]],
                last_seen=str(d.bar_ts.max()))
        a["spec_hash"] = spec_hash(arm)
        a["conds"] = ARMS[arm]["conds"]
        a["name"] = ARMS[arm]["name"]
        f = a.get("forward") or {}
        a["maturity"] = ("미성숙" if (f.get("n", 0) < 20 or f.get("days", 0) < 3) else "관측 중")
        out[arm] = a
    return out


def update(state: Path, budget=3.0, quiet=False):
    t0 = time.time()
    edb = state / "p108_engine.db"
    if not edb.exists():
        return dict(ok=False, error="no_engine_db")
    c = db_open(state / "p108_shadow_arms.db")
    # 동결 이후 표본 + (첫 실행이면) 참조 구간을 읽는다. day_i 인덱스를 타므로 12-02 전체(수천 행)만 스캔.
    src = sqlite3.connect(f"file:{edb}?mode=ro", uri=True, timeout=20)
    try:
        rows = pd.read_sql_query(
            "select symbol, bar_ts, day_i, entry_ts, f13, f7, f10, m0, m2, m3, m10,"
            " cost_pct, x5_gross, lab5_120 from p108_samples"
            " where day_i >= ? and x5_gross is not null", src, params=(20784,))
    except Exception:
        rows = pd.read_sql_query(
            "select * from p108_samples where day_i >= ? and x5_gross is not null", src, params=(FREEZE_DAY,))
    finally:
        src.close()
    if rows.empty:
        c.close()
        return dict(ok=True, armed=0, note="no_rows")
    # 피처 컬럼(f13…)을 이름으로 바꾼다 — 조건 정의가 피처 이름을 쓴다.
    rows = rows.rename(columns={v: k for k, v in E.FCOL.items() if v in rows.columns})
    rows["cohort"] = np.where(rows.bar_ts.values >= FREEZE_TS, "forward", "reference")
    now = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")
    added = {k: 0 for k in ARMS}
    for arm, d in ARMS.items():
        m = np.ones(len(rows), dtype=bool)
        for cd in d["conds"]:
            v = rows[cd["feature"]].values.astype(float)
            m &= np.isfinite(v)
            m &= (v >= cd["thr"]) if cd["op"] == ">=" else (v <= cd["thr"])
        sub = rows[m]
        if sub.empty:
            continue
        payload = [(arm, spec_hash(arm), r.symbol, int(r.bar_ts), int(r.day_i), r.cohort,
                    round(float(r.x5_gross) - float(r.cost_pct), 4), round(float(r.x5_gross), 4),
                    round(float(r.cost_pct), 4), 1 if float(r.x5_gross) >= 5 else 0,
                    (int(r.entry_ts) if np.isfinite(r.entry_ts) else None), now)
                   for r in sub.itertuples()]
        before = c.total_changes
        c.executemany("insert or replace into p108_shadow_obs values(?,?,?,?,?,?,?,?,?,?,?,?)", payload)
        added[arm] = c.total_changes - before
        c.commit()
        if time.time() - t0 > budget:
            break
    sm = summarize(c)
    c.close()
    fwd = sum((sm[a]["forward"] or {}).get("n", 0) for a in ARMS)
    ref = sum((sm[a]["reference"] or {}).get("n", 0) for a in ARMS)
    out = dict(ok=True, schema=VERSION, at=now, live_enabled=False, freeze_at=FREEZE_AT, freeze_ts=FREEZE_TS,
               state=str(state), arms=sm, forward_rows=fwd, reference_rows=ref, upserted=added,
               excluded_live_candidate=EXCLUDED,
               feature_agenda="state/p108_feature_agenda.json",
               rule="비거래 관측 전용. 실주문·추천·예산집행 없음. 판정은 forward 코호트만.",
               sec=round(time.time() - t0, 2))
    try:
        (state / "p108_shadow_arms.json").write_text(json.dumps(out, ensure_ascii=False, indent=1),
                                                    encoding="utf-8")
    except Exception as exc:
        out["write_error"] = f"{type(exc).__name__}: {exc}"
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--budget", type=float, default=3.0)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--status", action="store_true")
    a = ap.parse_args(argv)
    st = Path(a.state)
    if a.status:
        j = st / "p108_shadow_arms.json"
        print(j.read_text(encoding="utf-8") if j.exists() else "{}")
        return 0
    r = update(st, budget=a.budget, quiet=a.quiet)
    # check.sh 가 마지막 줄을 JSON 으로 읽는다(엔진과 같은 규약).
    line = json.dumps(dict(ok=bool(r.get("ok")), status="ok" if r.get("ok") else "err",
                           fwd=int(r.get("forward_rows") or 0),
                           ref=int(r.get("reference_rows") or 0), sec=r.get("sec")),
                      ensure_ascii=False)
    print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
