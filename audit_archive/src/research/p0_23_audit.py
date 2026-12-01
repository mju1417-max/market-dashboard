#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p0_23_audit.py — GPT 제23차 1~2순위(예산 정합·공통 사건 비교·429 계측) 실측 러너.

`research/common_ledger.py` 를 유일한 계산기로 쓰고, 아래 산출물을 만든다.
  budget_audit_20261120.json        P0-1  예산 단위 재계산(종목별 vs 시장 전체) + 라이브 트랙 실제 예산
  common_events_20261120.json      P0-2  A-1 공통 사건 / A-2 sparse 추가 사건
  same_time_20261120.json          P0-3  A-4 동일 시각 특징·신호 대조 + x_zvol 55분 지연 결함 검증
  precapture_detail_20261120.json  P0-3  85 vs 80 사건 ID 해명 + 105쌍 분해 + 6지표
  additional_capture_20261120.json P0-3  m6 기존 전략이 놓친 사건의 추가 포착률

사용:
  python3 research/p0_23_audit.py budgets [--no-liquidity]
  python3 research/p0_23_audit.py common
  python3 research/p0_23_audit.py sametime
  python3 research/p0_23_audit.py precapture
  python3 research/p0_23_audit.py addcap
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import numpy as np                                    # noqa: E402
import common_ledger as CL                            # noqa: E402

KST = timezone(timedelta(hours=9))


def _dump(name, doc):
    p = R / name
    p.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", p)


# ─────────────────────────────────────────────── P0-1 예산 감사
def live_track_budgets() -> dict:
    """전진(라이브) 트랙이 실제로 쓰는 예산 — 설정 + 장부에 찍힌 하루 건수."""
    import forward_tracker as FT
    rows = {}
    for name, cfg in FT.TRACKS.items():
        rows[name] = dict(db=cfg.get("db"), session=cfg.get("session"),
                          max_per_day=cfg.get("max_per_day"),
                          cooldown_sec=FT.COOLDOWN_SEC,
                          ledger=f"{cfg.get('ledger_market')}/{cfg.get('ledger_rule')}",
                          cap_unit=("track(시장·전략 전체 합계)" if cfg.get("max_per_day") else "상한 없음"),
                          day_key="ET 날짜" if cfg.get("session") == "us" else "KST 날짜")
    per_day = {}
    for p in sorted(glob.glob(str(WS / "scheduled-actions" / "*" / "state" / "forward_trades*.json"))):
        try:
            d = json.load(open(p, encoding="utf-8"))
        except Exception:
            continue
        c = {}
        n = 0
        for b in ("closed", "open", "pending"):
            for t in d.get(b) or []:
                ep = t.get("signal_bar_epoch")
                if ep:
                    k = datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d")
                    c[k] = c.get(k, 0) + 1
                    n += 1
        if n:
            per_day[d.get("track") or Path(p).name] = dict(
                file=str(Path(p).relative_to(WS)), signals=n, per_kst_day=dict(sorted(c.items())),
                max_per_day_observed=max(c.values()), day_signals=dict(d.get("day_signals") or {}))
    return dict(config=rows, observed=per_day,
                cooldown_sec=FT.COOLDOWN_SEC,
                note=("라이브 트랙의 일일 상한은 **트랙(=시장·전략) 하나의 전 종목 합계**다"
                      "(state['day_signals'][날짜] 카운터, forward_tracker._scan_symbol). "
                      "UP_ZVOL_GATE 는 장부에 10/10로 찍혀 상한이 실제로 걸린다. "
                      "UPBIT_GEN2/3·S1 은 max_per_day=None 이라 상한이 없다(11-20 GEN3 160건)."))


def run_budgets(with_liquidity=True, window="dev"):
    doc = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               window=window, with_liquidity=with_liquidity,
               live=live_track_budgets(), matrix=CL.budget_matrix(window, with_liquidity))
    _dump(f"budget_audit_{window}{'' if with_liquidity else '_noliq'}_20261120.json", doc)
    return doc


# ─────────────────────────────────────────────── P0-3 85 vs 80 + 6지표
def run_precapture(window="dev"):
    cont, _ = CL.load("continuous", window)
    A = set(cont.keys())
    sp, _ = CL.load("sparse", window, only=A)
    sp_all, _ = CL.load("sparse", window)
    lags = CL.live_lags("UP")
    out = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), window=window,
               live_lags=lags, detail={})
    for tag, data in (("A_continuous", cont), ("A_sparse", sp), ("C_sparse", sp_all)):
        ev, ev_raw = CL.events(data)
        mv = CL.event_moves(ev, window)
        for rule in ("ACCEL", "ZVOL2.5"):
            v = CL.evaluate(data, rule, CL._days(window), 302, ev, ev_raw,
                            moves=mv, lags=lags, detail=True)
            recs = v.pop("event_records")
            cap = [r for r in recs if r["signals"]]
            same_min = [r for r in cap if r["lead_min"] == 0]
            pairs_by_lead = {}
            for r in cap:
                pairs_by_lead[r["lead_min"]] = pairs_by_lead.get(r["lead_min"], 0) + r["signals"]
            out["detail"][f"{tag}:{rule}"] = dict(
                events=v["events"]["dedup"], captured=v["events"]["captured"],
                first_capture=v["events"]["first_capture"],
                capture_same_minute=v["events"]["capture_same_minute"],
                pairs=v["events"]["pairs"], duplicate_matches=v["events"]["duplicate_matches"],
                same_minute_events=[dict(market=r["market"], kst=r["kst"], move_pct=r["move_pct"])
                                    for r in same_min],
                pairs_by_lead_min=dict(sorted(pairs_by_lead.items())),
                pairs_lead_ge1=sum(n for k, n in pairs_by_lead.items() if k >= 1),
                pairs_lead_ge2=sum(n for k, n in pairs_by_lead.items() if k >= 2),
                metrics6=v["metrics6"], precision=v["precision"], signals=v["signals_selected"])
        del mv
    _dump(f"precapture_detail_{window}_20261120.json", out)
    return out


# ─────────────────────────────────────────────── m6 추가 포착률
def run_addcap(window="dev"):
    cont, _ = CL.load("continuous", window)
    A = set(cont.keys())
    sp, _ = CL.load("sparse", window, only=A)
    out = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), window=window, cases={})
    for unit in ("symbol", "market"):
        for lf in (None, (1e9, 10.0)):
            tag = f"{unit}|liq={'on' if lf else 'off'}"
            out["cases"][f"sparse_ACCEL_over_continuous_ACCEL|{tag}"] = CL.additional_capture(
                cont, "ACCEL", sp, "ACCEL", budget_unit=unit,
                min_tv60=(lf[0] if lf else None), min_price=(lf[1] if lf else None))
            out["cases"][f"sparse_ZVOL_over_continuous_ZVOL|{tag}"] = CL.additional_capture(
                cont, "ZVOL2.5", sp, "ZVOL2.5", budget_unit=unit,
                min_tv60=(lf[0] if lf else None), min_price=(lf[1] if lf else None))
        out["cases"][f"ZVOL_over_ACCEL|sparse|{unit}"] = CL.additional_capture(
            sp, "ACCEL", sp, "ZVOL2.5", budget_unit=unit)
        out["cases"][f"ZVOL_over_ACCEL|continuous|{unit}"] = CL.additional_capture(
            cont, "ACCEL", cont, "ZVOL2.5", budget_unit=unit)
    out["note"] = ("사건 분mo = 새 전략의 고유 사건(두 방법이 같은 라벨을 쓴다). "
                   "liq=on 은 60분 거래대금 10억·가격 10원 조건을 양쪽에 동일 적용.")
    _dump(f"additional_capture_{window}_20261120.json", out)
    return out


def run_common(window="dev"):
    lags = CL.live_lags("UP")
    doc = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               a1a2=CL.common_event_compare(window, "ACCEL", lags=lags),
               a1a2_zvol=CL.common_event_compare(window, "ZVOL2.5", lags=lags))
    _dump(f"common_events_{window}_20261120.json", doc)
    return doc


def run_sametime(window="dev"):
    doc = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               accel=CL.same_time_compare(window, "ACCEL"),
               zvol=CL.same_time_compare(window, "ZVOL2.5"),
               zvol_defect=CL.zvol_definition_check(window))
    _dump(f"same_time_{window}_20261120.json", doc)
    return doc


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["budgets", "common", "sametime", "precapture", "addcap"])
    ap.add_argument("--window", default="dev", choices=["dev", "hold"])
    ap.add_argument("--no-liquidity", action="store_true")
    a = ap.parse_args(argv)
    if a.what == "budgets":
        run_budgets(not a.no_liquidity, a.window)
    elif a.what == "common":
        run_common(a.window)
    elif a.what == "sametime":
        run_sametime(a.window)
    elif a.what == "precapture":
        run_precapture(a.window)
    else:
        run_addcap(a.window)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
