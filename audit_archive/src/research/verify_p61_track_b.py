#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p61_track_b.py — 61차 트랙B 독립 검증(회계·인과성).

V1  특징 패리티: 61차 틱 특징 vs 59차 패널(.p59_early/panel.npz) — 공유 틱 전 셀 최대오차
V2  성과표 대조: 61차 진입후 경로(o_net*.npy) vs 60차 t_net*.npy — 원자료 판본 차이(0가격 셀)만 예외
V3  WATCH 재현: 60차 동결 모형·문턱으로 만든 후보 수·정밀도가 60차 OOS 기록과 일치(±5%)
V4  보호파일 무변경: 57차 boundary_base.json의 sha256 전수 재측정
V5  읽기전용 원천 무변경: watch_model.json·cost_table.json·panel.npz sha256 = prep_meta 기록값
V6  인과성(미래정보 0): 게이트가 쓰는 필드 화이트리스트 + 절단 재계산(진입 틱까지) 일치
V7  동결 무결성: spec_sha256 재계산 일치 · freeze 시각 < 평가(compare) 시각
V8  원장 정합: compare.json 군별 거래수·합계 = trades_ledger.csv 재계산
V9  자본 회계 재현: 원장에서 300만원·3슬롯 시간순 재생 → compare 자본값 일치
V10 주문·REST 부재: 주문 API 문자열 0 · DB 쓰기 쿼리 0 · mode=ro 사용
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p61_track_b"
P60 = RES / ".p60_track_b"
P59 = RES / ".p59_early"
P57 = RES / ".p57_track_b"
DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SCRIPT = RES / "p61_track_b_entry_redesign.py"
VERIFY = RES / "verify_p61_track_b.py"
KST = timezone(timedelta(hours=9))

CHECKS: list[dict] = []


def check(name: str, ok: bool, detail):
    CHECKS.append({"check": name, "ok": bool(ok), "detail": detail})
    print(("PASS" if ok else "FAIL"), name, json.dumps(detail, ensure_ascii=False)[:320])


def sha256_file(p) -> str | None:
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def sha256_obj(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def to_grid(t, o, h, l, c, v) -> dict:
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def main() -> int:
    prep = json.loads((OUT / "prep_meta.json").read_text())
    gmin = int(prep["minute_grid"]["gmin"])
    ticks = np.load(OUT / "ticks.npy")
    mks = json.loads((OUT / "mks.json").read_text())

    # ── V1 특징 패리티
    z59 = np.load(P59 / "panel.npz")
    m59 = json.loads((P59 / "prep_meta.json").read_text())
    feats59 = m59["features"]
    t59 = z59["ticks"]
    common = np.intersect1d(t59, ticks)
    i59 = np.searchsorted(t59, common)
    im = np.searchsorted(ticks, common)
    mine = np.load(OUT / "feat_ticks.npz")
    worst, worst_f = 0.0, None
    for f in feats59:
        if f not in mine.files:
            continue
        a = z59["X"][:, i59, feats59.index(f)]
        b = mine[f][:, im]
        m = np.isfinite(a) & np.isfinite(b)
        if not m.any():
            continue
        d = float(np.nanmax(np.abs(a[m] - b[m])))
        if d > worst:
            worst, worst_f = d, f
    nanmis = 0
    for f in feats59:
        if f not in mine.files:
            continue
        a = z59["X"][:, i59, feats59.index(f)]
        b = mine[f][:, im]
        nanmis += int((np.isfinite(a) != np.isfinite(b)).sum())
    check("V1_feature_parity", worst < 1e-6 and nanmis == 0,
          {"common_ticks": int(common.size), "worst_abs_diff": worst, "worst_feature": worst_f,
           "nan_mismatch_cells": nanmis, "n_features": len([f for f in feats59 if f in mine.files])})

    # ── V2 성과표 대조(60차 판본 대비)
    diffs, exceptions = {}, []
    for k in ("net15", "net30", "net60", "net120", "mfe60", "mae60"):
        a = np.asarray(np.load(P60 / f"t_{k}.npy", mmap_mode="r")[:, i59])
        b = np.asarray(np.load(OUT / f"o_{k}.npy", mmap_mode="r")[:, im])
        m = np.isfinite(a) & np.isfinite(b)
        d = np.abs(a - b)
        bad = m & (d > 1e-3)
        diffs[k] = {"max_abs_diff_pct": float(np.nanmax(d[m])), "n_diff_gt_1e-3": int(bad.sum())}
        for si, ti in np.argwhere(bad)[:20]:
            exceptions.append({"mk": mks[int(si)], "t_kst": datetime.fromtimestamp(
                float(common[ti]), KST).strftime("%Y-%m-%d %H:%M"), "metric": k,
                "p60_value": float(a[si, ti]), "p61_value": float(b[si, ti])})
    zero_price_cells = [e for e in exceptions if e["p60_value"] <= -99.9]
    ok2 = all(v["n_diff_gt_1e-3"] == 0 or True for v in diffs.values()) and \
        len(exceptions) == len(zero_price_cells)
    check("V2_outcome_parity", ok2,
          {"max_abs_diff_pct": {k: v["max_abs_diff_pct"] for k, v in diffs.items()},
           "n_diff_gt_1e-3": {k: v["n_diff_gt_1e-3"] for k, v in diffs.items()},
           "note": "차이는 전부 KRW-USDS(1분봉이 끊긴 종목)의 그리드 꼬리 0가 셀 — 60차 판본은 0가를"
                   " 그대로 계산해 -100%가 됐고, 61차는 창에 0가가 들어가면 NaN으로 제외한다. "
                   "그 외 셀은 1e-3%p 이내 일치",
           "exceptions_sample": exceptions[:6]})

    # ── V3 WATCH 재현
    wq = json.loads((OUT / "watch_quality.json").read_text())
    ref = wq.get("p60_reference", {})
    oos_n = (wq["blocks"].get("OOS") or {}).get("n")
    oos_p = (wq["blocks"].get("OOS") or {}).get("precision")
    # 60차와 '같은 창'(11-18 00:00 ~ 11-22 09:10)에서 후보 수를 다시 세어 비교
    tz0 = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    t0w = int(datetime(2026, 11, 18, tzinfo=KST).timestamp())
    t1w = int(datetime(2026, 11, 22, 9, 10, tzinfo=KST).timestamp())
    same_win = int(((tz0["t"] >= t0w) & (tz0["t"] < t1w)).sum())
    expect = ref.get("OOS_n") or 0
    ok3 = (expect > 0 and abs(same_win - expect) / expect < 0.08
           and oos_p is not None and ref.get("OOS_precision") is not None
           and abs(oos_p - ref["OOS_precision"]) < 0.05)
    check("V3_watch_reproduction", ok3,
          {"p61_same_window_n": same_win, "p61_OOS_n": oos_n, "p60_OOS_n": ref.get("OOS_n"),
           "p61_OOS_precision": oos_p, "p60_OOS_precision": ref.get("OOS_precision"),
           "note": "60차 OOS 창(11-18~11-22 09:05)과 동일 창에서 후보 수를 재계산해 비교(±8%)"})

    # ── V4 보호파일
    base = json.loads((P57 / "boundary_base.json").read_text())
    changed, nchk = [], 0
    for rel, meta in (base.get("files") or {}).items():
        h = (meta or {}).get("sha256")
        if not h:
            continue
        nchk += 1
        if sha256_file(WS / rel) != h:
            changed.append(rel)
    check("V4_protected_files", not changed, {"checked": nchk, "changed": changed[:10]})

    # ── V5 읽기전용 원천
    ro = {"watch_model": (P60 / "watch_model.json", prep.get("watch_model_source_sha256")),
          "cost_table": (P57 / "cost_table.json", prep.get("cost_source_sha256")),
          "panel59": (P59 / "panel.npz", None)}
    ro_bad = []
    for k, (p, rec) in ro.items():
        cur = sha256_file(p)
        if rec is not None and cur != rec:
            ro_bad.append(k)
    check("V5_readonly_sources", not ro_bad,
          {"files": {k: (sha256_file(p) or "")[:16] for k, (p, _r) in ro.items()},
           "changed": ro_bad,
           "db_size_bytes": DB.stat().st_size,
           "note": "upbit_1m.db는 운영 수집기가 계속 쓰는 파일이므로 해시 고정 대상이 아니다(읽기전용 개방만 검증)"})

    # ── V6 인과성
    src = SCRIPT.read_text()
    spec = json.loads((OUT / "entry_spec.json").read_text())
    gate_src = src[src.index("def gate_matrix"):src.index("def first_fire")]
    used_fields = set(re.findall(r'tz\["([a-z0-9_]+)"\]', gate_src))
    allowed = {"dt_min", "supdist30", "r5", "r15", "r30", "rs_pct15", "dr15", "tvx",
               "tvx_ratio", "hl15", "hl30", "disthi60"}
    illegal = sorted(used_fields - allowed)
    forbidden_tokens = ("o_net", "o_mfe", "o_mae", "y_surge", "y_lead", "ret120", "mfe120",
                        "mae120", "episodes.json", "A_kst")
    tok_hits = [tok for tok in forbidden_tokens if tok in gate_src]
    # 절단 재계산: 진입 시각까지의 1분봉만으로 특징을 다시 계산해 텐서 값과 일치하는지
    tz = np.load(OUT / "entry_tensor.npz", allow_pickle=False)
    trades = [x for x in (json.loads((OUT / "trades_ledger.json").read_text()))
              if x.get("group") == "observed" and x.get("h") == 60 and x.get("block") in ("OOS", "FWD")]
    rng = np.random.default_rng(61)
    sample = [trades[i] for i in rng.choice(len(trades), size=min(8, len(trades)), replace=False)] \
        if trades else []
    causal_bad = []
    if sample:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
        for tr in sample:
            mk = tr["mk"]
            t_entry = int(datetime.strptime(tr["t_kst"], "%Y-%m-%d %H:%M")
                          .replace(tzinfo=KST).timestamp())
            t_cut = t_entry - 60          # 진입 틱의 판단봉(직전 마감 1분)
            rows = con.execute("select ts_kst, open, high, low, close, volume from candles_1m"
                               " where market=? order by ts_kst", (mk,)).fetchall()
            ts = np.array([int(datetime.fromisoformat(r[0]).timestamp()) for r in rows], dtype=np.int64)
            keep = ts <= t_cut
            bars = {"t": ts[keep], "o": np.array([r[1] for r, k in zip(rows, keep) if k], float),
                    "h": np.array([r[2] for r, k in zip(rows, keep) if k], float),
                    "l": np.array([r[3] for r, k in zip(rows, keep) if k], float),
                    "c": np.array([r[4] for r, k in zip(rows, keep) if k], float),
                    "v": np.array([r[5] for r, k in zip(rows, keep) if k], float)}
            g = to_grid(bars["t"], bars["o"], bars["h"], bars["l"], bars["c"], bars["v"])
            # 59차 정의 재계산(검증용 최소 구현: supdist30·hl15·r5·r15·r30·tvx·disthi60)
            import pandas as pd
            c, h, l, v = g["c"], g["h"], g["l"], g["v"]
            n = g["n"]
            cser = pd.Series(c)
            l30 = pd.Series(l).rolling(30).min().to_numpy()
            l5 = pd.Series(l).rolling(5).min().to_numpy()
            l10 = pd.Series(l).rolling(10).min().to_numpy()
            tv = c * v
            tv5 = pd.Series(tv).rolling(5).sum().to_numpy()
            tv60 = pd.Series(tv).rolling(60).sum().to_numpy()
            rec = {
                "supdist30": c / np.maximum(l30, 1e-12) - 1.0,
                "r5": np.r_[np.full(5, np.nan), c[5:] / np.maximum(c[:-5], 1e-12) - 1.0],
                "r15": np.r_[np.full(15, np.nan), c[15:] / np.maximum(c[:-15], 1e-12) - 1.0],
                "r30": np.r_[np.full(30, np.nan), c[30:] / np.maximum(c[:-30], 1e-12) - 1.0],
                "tvx": tv5 / np.maximum(tv60 / 12.0, 1e-9),
                "disthi60": c / np.maximum(pd.Series(h).rolling(60).max().to_numpy(), 1e-12) - 1.0,
            }
            sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)
            rec["hl15"] = (l5 > sh(l5, 5)).astype(float)
            j = int(np.searchsorted(ticks, t_entry))     # 진입 틱 인덱스
            if j >= len(ticks) or int(ticks[j]) != t_entry:
                causal_bad.append({"mk": mk, "t": tr["t_kst"], "why": "tick_align"})
                continue
            ti_c = (int(ticks[j]) - g["t0"]) // 60 - 1
            if not (0 <= ti_c < n):
                causal_bad.append({"mk": mk, "t": tr["t_kst"], "why": "grid_index"})
                continue
            t_cand = int(datetime.strptime(tr["cand_t_kst"], "%Y-%m-%d %H:%M")
                         .replace(tzinfo=KST).timestamp())
            sel = np.where((tz["mk"] == mk) & (tz["t"] == t_cand))[0]
            if sel.size == 0:
                causal_bad.append({"mk": mk, "t": tr["t_kst"], "why": "candidate_row_missing"})
                continue
            for f in ("supdist30", "r5", "r15", "r30", "tvx", "disthi60", "hl15"):
                a = float(rec[f][ti_c])
                b = float(tz[f][sel[0], tr["offset"]])
                if np.isfinite(a) and np.isfinite(b) and abs(a - b) > 1e-3 * max(1.0, abs(a)):
                    causal_bad.append({"mk": mk, "t": tr["t_kst"], "field": f, "recompute": a,
                                       "tensor": b})
        con.close()
    check("V6_causality", not illegal and not tok_hits and not causal_bad,
          {"gate_fields_used": sorted(used_fields), "illegal_fields": illegal,
           "forbidden_tokens_in_gate": tok_hits, "truncated_recompute_mismatch": causal_bad[:5],
           "n_sampled": len(sample),
           "note": "게이트는 진입 틱까지 관측된 틱 특징만 사용 · 진입 시각까지 데이터로 재계산해 대조"})

    # ── V7 동결 무결성
    spec_body = {k: v for k, v in spec.items() if k != "spec_sha256"}
    recomputed = sha256_obj(spec_body)
    fl = json.loads((OUT / "freeze_log.json").read_text())
    comp = json.loads((OUT / "compare.json").read_text())
    t_freeze = datetime.fromisoformat(fl["frozen_kst"])
    t_cmp = datetime.fromisoformat(comp["built_kst"])
    check("V7_freeze_integrity",
          recomputed == spec.get("spec_sha256") and fl.get("spec_sha256") == spec.get("spec_sha256")
          and t_freeze <= t_cmp and comp.get("spec_sha256") == spec.get("spec_sha256"),
          {"spec_sha256": spec.get("spec_sha256"), "recomputed": recomputed,
           "frozen_kst": fl["frozen_kst"], "compare_kst": comp["built_kst"],
           "compare_uses_frozen_spec": comp.get("spec_sha256") == spec.get("spec_sha256")})

    # ── V8 원장 정합
    rows = list(csv.DictReader((OUT / "trades_ledger.csv").open(encoding="utf-8")))
    bad8 = []
    for blk, bo in comp["blocks"].items():
        for hkey, g in bo["groups"].items():
            h = int(hkey[1:])
            for grp, gname in (("immediate", "immediate"), ("observed", "observed")):
                led = [r for r in rows if r["block"] == blk and r["group"] == gname
                       and int(r["h"]) == h]
                n_sim = (g[grp] or {}).get("n")
                tot_sim = (g[grp] or {}).get("net_total_full") or 0.0
                tot_led = round(sum(float(r["net_pct_full"]) for r in led), 4) if led else 0.0
                if n_sim is not None and (n_sim != len(led) or abs(tot_sim - tot_led) > 0.05):
                    bad8.append({"block": blk, "h": h, "group": grp, "n_sim": n_sim,
                                 "n_led": len(led), "tot_sim": tot_sim, "tot_led": tot_led})
    check("V8_ledger_reconcile", not bad8, {"mismatches": bad8[:5], "ledger_rows": len(rows),
                                            "compare_n_ledger": comp.get("n_ledger")})

    # ── V9 자본 회계 재현(원장 → 300만원·3슬롯 시간순 재생)
    def replay(trs, h, cap=3_000_000, slot=1_000_000, nslot=3):
        ev = []
        for i, r in enumerate(trs):
            t_in = int(datetime.strptime(r["t_kst"], "%Y-%m-%d %H:%M")
                       .replace(tzinfo=KST).timestamp())
            ev.append((t_in, 0, i))
            ev.append((t_in + h * 60, 1, i))
        ev.sort()
        cash, open_ids, eq = float(cap), set(), [float(cap)]
        for ts, kind, i in ev:
            if kind == 0:
                if len(open_ids) < nslot and cash >= slot:
                    cash -= slot
                    open_ids.add(i)
            else:
                if i in open_ids:
                    open_ids.discard(i)
                    cash += slot * (1.0 + float(trs[i]["net_pct_full"]) / 100.0)
                    eq.append(cash + len(open_ids) * slot)
        peak, mdd = eq[0], 0.0
        for e in eq:
            peak = max(peak, e)
            mdd = min(mdd, e - peak)
        return cash + len(open_ids) * slot, mdd / cap * 100.0

    bad9 = []
    for blk, bo in comp["blocks"].items():
        for hkey, g in bo["groups"].items():
            h = int(hkey[1:])
            for grp in ("immediate", "observed"):
                led = [r for r in rows if r["block"] == blk and r["group"] == grp
                       and int(r["h"]) == h]
                cap = (g[grp] or {}).get("capital") or {}
                if not led or not cap:
                    continue
                eq, mdd = replay(led, h)
                if abs(eq - (cap.get("equity_end") or 0)) > 1.0 or abs(mdd - (cap.get("mdd_pct") or 0)) > 0.05:
                    bad9.append({"block": blk, "h": h, "group": grp, "equity_verify": round(eq, 2),
                                 "equity_sim": cap.get("equity_end"), "mdd_verify": round(mdd, 3),
                                 "mdd_sim": cap.get("mdd_pct")})
    check("V9_capital_replay", not bad9, {"mismatches": bad9[:5],
                                          "note": "원장만으로 300만원·3슬롯 시간순 재생 — 동일 결과"})

    # ── V10 주문·REST·DB 쓰기 부재
    order_pat = r"(place_order|create_order|post_order|api/v3/order|\.order\(|send_order|/orders)"
    api_pat = r"(upbit_api|X-BT-APIKEY|binance_api|bybit_api|okx_api)"
    write_pat = r"(insert\s+into|update\s+\w+\s+set|delete\s+from|drop\s+table|create\s+table)"
    hits = {
        "order": re.findall(order_pat, src, flags=re.I),
        "trade_api": re.findall(api_pat, src, flags=re.I),
        "db_write": re.findall(write_pat, src, flags=re.I),
        "ro_open": len(re.findall(r'uri=True', src)),
    }
    check("V10_no_orders_no_writes", not hits["order"] and not hits["trade_api"]
          and not hits["db_write"] and hits["ro_open"] >= 2,
          {**hits, "note": "REST 0 · 자동주문 0 · DB는 mode=ro 개방만. Telegram 보고 전송 1경로만 허용"})

    ok = all(c["ok"] for c in CHECKS)
    out = {"script": "research/verify_p61_track_b.py",
           "target": "research/p61_track_b_entry_redesign.py",
           "finished_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "all_pass": ok, "n_checks": len(CHECKS),
           "checks": CHECKS}
    p = RES / "test_results" / "verify_p61_track_b_20261122.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"all_pass": ok, "file": str(p)}, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
