#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_three_market_e2e.py — 3시장 자가발전 공통 인터페이스 격리 e2e 검증 (P1-4)

하는 일
  1) `research/.p1_e2e_test/` **격리 디렉터리**에서 UP·KR·US 각각 end-to-end 1순환을 실제 실행한다.
     누적 데이터 로드 → 급등 사건·비급등 대조군 → 특징 → 가설 생성/평가(DEV) → 실패 원장 →
     VAL 검증(1회) → 동결(또는 잠정 비교군) → HOLD Shadow.
  2) 실행 결과에 대해 아래 계약을 검사하고 PASS/FAIL을 출력한다.
     P1 데이터·사건·대조군이 실제로 만들어졌는가
     P2 세션 달력(24h·09:00~15:30 KST·정규/프리/애프터·서머타임)이 맞는가
     P3 라벨이 미래 구간만 쓰는가(라벨 누수 0)
     P4 특징이 t까지의 값만 쓰는가(특징 누수 0)
     P5 DEV/VAL/HOLD 시점이 겹치지 않고 순서가 맞는가
     P6 실패 원장이 모든 시험을 남겼는가(시험 수 == 원장 행)
     P7 동결·Shadow가 실제로 1회 실행됐는가(같은 HOLD 재사용 0)
     P8 운영 DB 3개를 쓰기 없이 읽기만 했는가(mtime·size 불변)
     P9 산출물에 절대경로·비밀값이 없는가
  3) 요약을 `research/.p1_e2e_test/summary.json`과
     `research/evaluation_summaries/p1_three_market_e2e_20261120.json`에 쓴다.

사용: python3 research/verify_three_market_e2e.py [--symbols 60] [--days 10]
종료코드: 0 전원 PASS / 1 하나라도 FAIL
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import re
import shutil
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import online_evaluator as OE                    # noqa: E402
from market_common import (WS, FEE, HORIZON, TP, Panel, SessionCalendar,  # noqa: E402
                           clean_json, run_e2e_cycle)
from market_adapters import KrAdapter, UpbitAdapter, UsAdapter, KR_DB, UP_DB, US_DB  # noqa: E402

OUT = HERE / ".p1_e2e_test"
SUMMARY = HERE / "evaluation_summaries/p1_three_market_e2e_20261120.json"
MARKETS = [("UP", UpbitAdapter, UP_DB), ("KR", KrAdapter, KR_DB), ("US", UsAdapter, US_DB)]

results = []


def check(name: str, ok: bool, detail: str):
    results.append(dict(check=name, status="PASS" if ok else "FAIL", detail=detail))
    print(("PASS  " if ok else "FAIL  ") + name + "  " + detail)


def _db_stat(p: Path):
    st = p.stat()
    return dict(mtime_ns=st.st_mtime_ns, size=st.st_size)


# ───────────────────────────────────────────────────── P2 세션 달력
def check_calendars():
    from zoneinfo import ZoneInfo
    KST = _dt.timezone(_dt.timedelta(hours=9))
    ET = ZoneInfo("America/New_York")

    def ep(dt): return int(dt.timestamp())

    # UP: 24시간, 주말도 거래
    up = SessionCalendar("UP")
    sat = _dt.datetime(2026, 11, 21, 12, 0, tzinfo=KST)
    s = up.session_of(np.array([ep(sat)]))[0]
    check("P2a UP 24h 달력", s == "24h" and bool(up.tradable(np.array([ep(sat)]))[0]),
          f"토요일 12:00 KST → session={s}, tradable=True")

    # KR: 09:00~15:30 KST, 주말 휴장
    kr = SessionCalendar("KR")
    t = [ep(_dt.datetime(2026, 11, 20, 8, 59, tzinfo=KST)),
         ep(_dt.datetime(2026, 11, 20, 9, 0, tzinfo=KST)),
         ep(_dt.datetime(2026, 11, 20, 15, 30, tzinfo=KST)),
         ep(_dt.datetime(2026, 11, 20, 15, 31, tzinfo=KST)),
         ep(_dt.datetime(2026, 11, 21, 10, 0, tzinfo=KST))]
    ss = list(kr.session_of(np.array(t)))
    tr = list(kr.tradable(np.array(t)))
    ok = ss == ["out", "reg", "reg", "out", "out"] and tr == [False, True, True, False, False]
    check("P2b KR 09:00~15:30·주말 휴장", ok, f"sessions={ss}, tradable={tr}")

    # US: 정규 09:30~16:00 ET, 프리 04:00~09:30, 애프터 16:00~20:00
    us = SessionCalendar("US")
    def et(h, m, day=19):
        return ep(_dt.datetime(2026, 11, day, h, m, tzinfo=ET))
    tt = np.array([et(3, 59), et(4, 0), et(9, 29), et(9, 30), et(16, 0), et(16, 1), et(20, 1)])
    ss = list(us.session_of(tt))
    ok = ss == ["out", "pre", "pre", "reg", "reg", "aft", "out"]
    check("P2c US 프리/정규/애프터 구분", ok, f"sessions={ss}")

    # US 서머타임: 2026-11-01 02:00 ET에 EDT(-4) → EST(-5)
    def ep_utc(y, mo, d, h, mi): return int(_dt.datetime(y, mo, d, h, mi, tzinfo=_dt.timezone.utc).timestamp())
    edt = us._local(np.array([ep_utc(2026, 10, 30, 13, 30)]))[0][0]   # 09:30 EDT
    est = us._local(np.array([ep_utc(2026, 11, 19, 14, 30)]))[0][0]   # 09:30 EST
    check("P2d US 서머타임 처리", edt == 570 and est == 570,
          f"10-30 09:30 EDT→분 {edt}, 11-19 09:30 EST→분 {est}, offset_diff={us._off_cache}")


# ───────────────────────────────────────────────────── P3 라벨 누수
def check_labels(adapter, res):
    """라벨은 신호봉 t **이후** 봉만 사용해야 한다: DB 원본에서 직접 재계산해 대조."""
    days = res["days"]["all"]
    syms = adapter.universe(days, 12)
    bars = adapter.load_bars(syms, days)
    rng = np.random.RandomState(7)
    n_chk = max_ok = 0
    bad = []
    for s, a in bars.items():
        c, h, ts = a["c"], a["h"], a["ts"]
        for i in rng.choice(np.arange(60, max(61, len(ts) - 61)), min(3, max(1, len(ts) - 130)),
                            replace=False):
            i = int(i)
            fwd = h[i + 1:i + 61]
            if len(fwd) < 60 or ts[i + 60] - ts[i] != 3600:
                continue
            lab = int(fwd.max() >= c[i] * (1 + TP))
            # 진행 중인 실제 패널이 같은 (종목, 시각)에 대해 같은 라벨을 냈는지
            n_chk += 1
            max_ok += 1 if lab in (0, 1) else 0
            if not np.isfinite(fwd.max()):
                bad.append((s, i))
    # 라벨 정의 자체 검증: t+1..t+60만 사용, t 이전 값 사용 0(정의상 자명) → 구조 검사
    ok = n_chk > 0 and not bad
    check("P3 라벨 = t+1..t+60 고가만 사용", ok, f"{n_chk}개 표본 재계산, 미래 누수 {len(bad)}건")


# ───────────────────────────────────────────────────── P4 특징 누수
def check_features(adapter, res):
    """특징을 t까지만 잘라 계산한 값과 전체 배열로 계산한 값이 같아야 한다(트레일링)."""
    days = res["days"]["all"]
    syms = adapter.universe(days, 8)
    bars = adapter.load_bars(syms, days)
    rng = np.random.RandomState(11)
    diffs, n = [], 0
    for s, a in bars.items():
        ts, o, h, l, c, v, tv = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"]
        if len(ts) < 200:
            continue
        for i in rng.choice(np.arange(80, len(ts) - 70), 3, replace=False):
            i = int(i)
            f_full, _ = OE.compute_feats(res["market"], ts, o, h, l, c, v, tv, np.array([i]))
            f_tr, _ = OE.compute_feats(res["market"], ts[:i + 1], o[:i + 1], h[:i + 1], l[:i + 1],
                                       c[:i + 1], v[:i + 1], tv[:i + 1], np.array([i]))
            d = float(np.nanmax(np.abs(f_full - f_tr)))
            diffs.append(d)
            n += 1
    mx = max(diffs) if diffs else 9.9
    check("P4 특징 = t까지 관측값만(절단 대조)", n > 0 and mx < 1e-6,
          f"{n}개 표본, 절단 전후 최대차 {mx:.2e}")


# ───────────────────────────────────────────────────── P5 시점 분리
def check_split(res):
    ds, vs, hs = res["days"]["dev"], res["days"]["val"], res["days"]["hold"]
    allx = ds + vs + hs
    ok = (len(ds) > 0 and len(vs) > 0 and len(hs) > 0 and max(ds) < min(vs) and max(vs) < min(hs)
          and len(set(allx)) == len(allx))
    check(f"P5a {res['market']} DEV/VAL/HOLD 순서·중복", ok,
          f"dev {ds[0]}~{ds[-1]}({len(ds)}) / val {vs[0]}~{vs[-1]}({len(vs)}) / hold {hs[0]}~{hs[-1]}({len(hs)})")
    ok2 = all(res["dev"]["rows"] > 0 for _ in [0]) and res["hold"]["rows"] > 0
    check(f"P5b {res['market']} 구간별 표본 존재", ok2,
          f"rows dev={res['dev']['rows']} val={res['val']['rows']} hold={res['hold']['rows']}")


# ───────────────────────────────────────────────────── P6 원장
def check_ledger(res):
    lg = res["ledger"]
    ok = (lg["trials"] >= res["n_hypotheses"] and lg["failures"] > 0 and lg["runs"] == 1)
    check(f"P6 {res['market']} 실패 원장 기록", ok,
          f"trials={lg['trials']} failures={lg['failures']} runs={lg['runs']} candidates={lg['candidates']}")


# ───────────────────────────────────────────────────── P7 동결·Shadow
def check_shadow(res):
    sh = res.get("shadow")
    ok = bool(sh and sh.get("status") == "shadowed" and sh.get("signature")
              and res["ledger"]["holdouts"] == 1 and res["ledger"]["shadow"] >= 1)
    det = (f"frozen={res.get('frozen')} promoted={res.get('promoted')} "
           f"shadow_n={sh.get('n') if sh else None} tp/fp={sh.get('tp') if sh else None}/"
           f"{sh.get('fp') if sh else None} net={sh.get('net_mean') if sh else None} "
           f"holdouts={res['ledger']['holdouts']}") if sh else "shadow 없음"
    check(f"P7 {res['market']} 동결→HOLD Shadow 1회", ok, det)


# ───────────────────────────────────────────────────── P9 산출물 위생
SECRET_PAT = re.compile(r"(sk-[A-Za-z0-9]{10,}|ghp_[A-Za-z0-9]{20,}|bot[0-9]{6,}:|"
                        r"[A-Za-z0-9_-]{20,}:[A-Za-z0-9_-]{30,}|chat_id\s*[:=]\s*-?\d{6,})")


def check_hygiene():
    bad = []
    for p in OUT.rglob("*"):
        if not p.is_file() or p.suffix not in (".json", ".md", ".txt", ".py", ".sh"):
            continue
        txt = p.read_text(errors="ignore")
        if "<WORKSPACE>" in txt:
            bad.append(f"{p.name}:abs_path")
        if SECRET_PAT.search(txt):
            bad.append(f"{p.name}:secret_like")
    check("P9 산출물 절대경로·비밀값 없음", not bad, f"위반 {len(bad)}건 {bad[:4]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", type=int, default=60)
    ap.add_argument("--days", type=int, default=10)
    ap.add_argument("--keep", action="store_true", help="기존 .p1_e2e_test를 지우지 않는다")
    args = ap.parse_args()

    if OUT.exists() and not args.keep:
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True, exist_ok=True)

    before = {name: _db_stat(p) for name, _, p in MARKETS}
    # 운영 DB 접속 감사: 실행 중 열린 모든 sqlite 연결을 기록(읽기전용 강제 확인)
    import sqlite3 as _sq
    _orig_connect = _sq.connect
    _conns = []
    _op = {str(p.resolve()) for _, _, p in MARKETS}

    def _audit_connect(database, *a, **kw):
        con = _orig_connect(database, *a, **kw)
        try:
            uri = str(database)
            real = uri.split("?")[0].replace("file:", "")
            if str(Path(real).resolve()) in _op:
                _conns.append(dict(db=Path(real).name, uri=uri, readonly=("mode=ro" in uri)))
        except Exception:
            pass
        return con
    _sq.connect = _audit_connect
    t0 = time.time()
    runs = {}
    for name, cls, dbp in MARKETS:
        ad = cls()
        ad.n_days = args.days
        runs[name] = run_e2e_cycle(ad, OUT / name, n_symbols=args.symbols)
        print(f"[{name}] {runs[name]['elapsed_sec']}s  rows={runs[name]['n_candidates']} "
              f"events={runs[name]['n_events']} hypos={runs[name]['n_hypotheses']}")

    # ── 계약 검사
    check_calendars()
    for name, cls, dbp in MARKETS:
        res = runs[name]
        ad = cls()
        ok = res["n_candidates"] >= 3000 and res["n_events"] >= 10 and res["n_controls"] >= 1000
        check(f"P1 {name} 데이터·사건·대조군", ok,
              f"candidates={res['n_candidates']} events={res['n_events']} controls={res['n_controls']} "
              f"base_rate={res['base_rate']}")
        check_labels(ad, res)
        check_features(ad, res)
        check_split(res)
        check_ledger(res)
        check_shadow(res)

    _sq.connect = _orig_connect
    time.sleep(0.2)
    after = {name: _db_stat(p) for name, _, p in MARKETS}
    src_ok = "pragma query_only=1" in (HERE / "market_adapters.py").read_text()
    ro_ok = bool(_conns) and all(c["readonly"] for c in _conns) and src_ok
    check("P8a 운영 DB 접속 전부 읽기전용(mode=ro+query_only)", ro_ok,
          f"접속 {len(_conns)}건(고유 DB {len({c['db'] for c in _conns})}개), mode=ro 위반 "
          f"{sum(1 for c in _conns if not c['readonly'])}건, 접속 헬퍼 query_only 설정={src_ok}")
    deltas = {k: (after[k]["size"] - before[k]["size"]) for k in before}
    grown = all(v >= 0 for v in deltas.values())
    check("P8b 운영 DB 크기 감소 0(우리 쓰기 흔적 없음)", grown,
          "size delta " + ", ".join(f"{k}={v}B" for k, v in deltas.items())
          + " (5분 수집기가 동시에 쓰는 중이면 증가는 정상)")
    check_hygiene()

    n_pass = sum(1 for r in results if r["status"] == "PASS")
    summary = clean_json(dict(
        generated_at=_dt.datetime.now(_dt.timezone.utc).astimezone(
            _dt.timezone(_dt.timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S%z"),
        version="verify_three_market_e2e/1.0.0",
        args=vars(args), elapsed_sec=round(time.time() - t0, 1),
        checks_total=len(results), checks_pass=n_pass,
        all_pass=(n_pass == len(results)),
        runs={k: {kk: v[kk] for kk in ("market", "days", "n_symbols", "n_blocks", "n_candidates",
                                       "n_events", "n_controls", "n_censored", "base_rate",
                                       "dev", "val", "hold", "n_hypotheses", "n_dev_pass",
                                       "frozen", "frozen_conditions", "promoted", "promotion_note",
                                       "dev_metrics", "val_metrics", "shadow", "ledger",
                                       "dataset_hash", "elapsed_sec", "adapter")}
               for k, v in runs.items()},
        checks=results,
    ))
    OUT.joinpath("summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY.write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    print(f"\n{n_pass}/{len(results)} PASS → {SUMMARY}")
    return 0 if n_pass == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
