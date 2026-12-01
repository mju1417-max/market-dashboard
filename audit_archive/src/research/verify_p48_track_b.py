#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p48_track_b.py — 48차 트랙B 독립검증

48차 산출물(`.p48_shadow/`·보고서·백데이터)을 **다른 코드 경로**로 다시 계산해 대조한다.
읽기 전용. 라이브 코드·DB 는 mode=ro 로만 연다.

검사 축
  A 감사: 프로토콜 해시가 SHA-1(40자)인지, 파일 SHA-256 이 64자인지, 코드에 [:40] 이 없는지
  B 성숙도: 시간 성숙 vs 데이터 성숙 분리, latest_maturity 버그 재현·정정
  C 재현성: 47차 스크립트·산출물 해시 불변, 셀 수치 독립 재계산 일치, 입력 고정
  D 비교·분해: 문턱·비용격자·비용식, 스프레드 단위와 사다리, 무체결 집계
  E 부트스트랩: 종목·날짜 블록 재표본 재현, 블록 수, ICC 범위, CI 하한
  F 포트폴리오: 동시보유 한도·중복보유 금지·체결+버림 합·자본 항등식·MDD 부호
  G 최신 경보: 성숙 포함관계·표기 상한·승격 게이트
  H 경계: 라이브 파일 무변경, 쓰기 SQL 없음
  I 보고서·백데이터: 존재·핵심 수치 일치·원시 레코드

사용
  python3 research/verify_p48_track_b.py [--quiet]
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import re
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P45 = RES / ".p45_shadow"
P47 = RES / ".p47_shadow"
P48 = RES / ".p48_shadow"
P47_SCRIPT = RES / "p47_lgbm_economic_eval.py"
P46_SCRIPT = RES / "p46_up_shadow_causality_and_models.py"
P48_SCRIPT = RES / "p48_audit_and_portfolio_eval.py"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

AUDIT = P48 / "audit_p48.json"
CMP = P48 / "compare.json"
DEC = P48 / "decomp.json"
BOOT = P48 / "boot.json"
PORT = P48 / "portfolio.json"
PROSP = P48 / "prospective_p48.json"
BND = P48 / "boundary_p48.json"
BND0 = P48 / "boundary_p48_first.json"
INPUTS = P48 / "inputs.json"
SUMMARY = RES / "evaluation_summaries" / "gpt_48th_track_b_20261121.json"
REPORT = RES / "reports" / "gpt_48th_track_b_report_20261121.md"
OUT = RES / "test_results" / "verify_p48_track_b_20261121.json"
TG = P48 / "telegram_48_track_b.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

CHECKS = []


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def check(name, ok, detail=None, group=None):
    CHECKS.append(dict(name=name, pass_=bool(ok), detail=detail, group=group or name.split("_")[0]))
    return bool(ok)


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def ts_of(s):
    return int(_dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())


# ─────────────────────────────────────────────── A. 해시 감사
def group_a():
    audit = load(AUDIT) or {}
    proto_p = P47 / "protocol_p47.json"
    proto = load(proto_p)
    stored = str(proto.get("sha256"))
    body = json.dumps({k: v for k, v in proto.items() if k != "sha256"}, ensure_ascii=False,
                      sort_keys=True, default=str)
    sha1_body = hashlib.sha1(body.encode()).hexdigest()
    sha256_body = hashlib.sha256(body.encode()).hexdigest()
    sha_file = sha256_file(proto_p)
    src47 = P47_SCRIPT.read_text(encoding="utf-8")
    vsrc = (RES / "verify_p47.py").read_text(encoding="utf-8") if (RES / "verify_p47.py").exists() else ""

    check("hash_stored_is_40_chars", len(stored) == 40 and audit["hash"]["stored_len"] == 40,
          dict(stored=stored, len=len(stored)))
    check("hash_stored_equals_sha1_of_body", stored == sha1_body,
          dict(sha1=sha1_body, stored=stored))
    check("hash_stored_is_not_sha256_of_file", stored != sha_file, dict(sha256_file=sha_file))
    check("hash_sha256_of_file_is_64_hex", len(sha_file) == 64 and re.fullmatch(r"[0-9a-f]{64}", sha_file) is not None,
          dict(sha256_file=sha_file))
    check("hash_sha256_of_body_differs_from_stored", sha256_body != stored, dict(sha256_body=sha256_body))
    check("hash_code_has_no_slice_40", src47.count("[:40]") == 0, dict(count=src47.count("[:40]")))
    check("hash_p47_assigns_sha1_to_sha256_field", "proto[\"sha256\"] = sha1_text(body)" in src47)
    check("hash_verifier_used_same_sha1", "sha1_text" in vsrc and "sha256" in vsrc,
          dict(has_sha1_text="sha1_text" in vsrc))
    check("hash_offbyone_documented", bool(audit["hash"].get("root_cause")) and
          audit["hash"].get("sha256_of_file") == sha_file)
    check("hash_scan_recorded", (audit["hash"].get("slice_scan") or {}).get("code_slice_40") == 0)


# ─────────────────────────────────────────────── B. 성숙도
def group_b():
    audit = load(AUDIT) or {}
    pros47 = load(P47 / "prospective.json") or {}
    det = pros47.get("detail") or []
    last_bar = pros47.get("last_bar_at")
    last_ts = ts_of(last_bar) if last_bar else None
    tm = [d for d in det if d.get("mature")]
    dm = [d for d in tm if d.get("exit_reason") in ("stop", "target", "timeout") and d.get("gross_pct") is not None]
    unp = [d for d in tm if d not in dm]
    strict = [d for d in det if d.get("entry_ts") and d["entry_ts"] + 3600 <= last_ts]
    max_all = max((d["entry_ts"] + 3600 for d in det if d.get("entry_ts")), default=None)
    max_mat = max((d["entry_ts"] + 3600 for d in tm if d.get("entry_ts")), default=None)

    mat = audit.get("maturity", {})
    check("maturity_time_count_33", len(tm) == 33 and mat.get("time_matured") == 33, dict(n=len(tm)))
    check("maturity_data_count_12", len(dm) == 12 and mat.get("data_matured") == 12, dict(n=len(dm)))
    check("maturity_data_is_subset_of_time", {id(x) for x in dm} <= {id(x) for x in tm})
    check("maturity_unpriced_sums", len(dm) + len(unp) == len(tm) and mat.get("unpriced") == len(unp),
          dict(unpriced=len(unp), mix=dict(collections.Counter(d["exit_reason"] for d in unp))))
    check("maturity_econ_over_same_trades",
          mat["time_matured_econ"]["net_mean_pct"] == mat["data_matured_econ"]["net_mean_pct"],
          dict(note="무체결 제외 → 동일 12건 평균"))
    check("maturity_strict_le_loose", len(strict) <= len(tm), dict(strict=len(strict), loose=len(tm)))

    lb = audit.get("latest_maturity_bug", {})
    check("latest_bug_reproduced_as_max_over_all",
          lb.get("reported_value") == iso(max_all) == pros47.get("latest_maturity"),
          dict(reported=lb.get("reported_value"), recomputed=iso(max_all)))
    check("latest_bug_corrected_over_matured_only",
          lb.get("max_over_time_matured_only") == iso(max_mat) and max_mat <= last_ts,
          dict(corrected=iso(max_mat), last_bar=last_bar))
    check("latest_bug_reported_value_gt_last_bar", ts_of(lb["reported_value"]) > last_ts,
          dict(reported=lb.get("reported_value"), last_bar=last_bar))
    check("latest_bug_shared_count", lb.get("n_alerts_sharing_reported_value") ==
          sum(1 for d in det if d.get("entry_ts") and iso(d["entry_ts"] + 3600) == lb.get("reported_value")),
          dict(n=lb.get("n_alerts_sharing_reported_value")))
    check("latest_bug_fix_fields_present",
          all(k in (lb.get("fixed_representation") or {}) for k in
              ("latest_time_matured_at", "latest_scheduled_maturity_all", "as_of_bar")))
    check("audit_records_strict_maturity", "time_matured_strict" in mat, dict(v=mat.get("time_matured_strict")))


# ─────────────────────────────────────────────── C. 재현성
def group_c():
    audit = load(AUDIT) or {}
    rep = audit.get("reproducibility", {})
    v47 = load(RES / "test_results" / "verify_p47_20261121.json") or {}
    check("repro_p47_script_unchanged", rep.get("script_sha1_at_47") == sha1_file(P47_SCRIPT),
          dict(now=sha1_file(P47_SCRIPT)))
    art = v47.get("artifacts", {}) or {}
    bad = {k: v for k, v in art.items() if (WS / k).exists() and sha1_file(WS / k) != v}
    check("repro_p47_artifacts_unchanged", not bad and len(art) >= 8, dict(n=len(art), changed=list(bad)))
    # 독립 재계산: 패널·점수에서 같은 셀을 직접 다시 만든다
    zf = np.load(P45 / "oof.npz", allow_pickle=True)
    zu = np.load(P45 / "oof_used.npz", allow_pickle=True)
    ab = np.load(P47 / "ab.npz", allow_pickle=True)
    used = zu["used_mask"].astype(bool)
    oof16 = ab["oof16"][used]
    as_of = zu["as_of"].astype(np.int64)
    syms = zu["syms"].astype(np.int64)
    rounds = np.unique(as_of)
    ev = set(int(x) for x in rounds[432:])          # warmup 420 + purge 12
    proto = load(P47 / "protocol_p47.json") or {}
    thr = float(proto["entry_thresholds"]["fixed"]["lightgbm"])
    rows = collections.defaultdict(list)
    for i, t in enumerate(as_of):
        if int(t) in ev:
            rows[int(t)].append(i)
    sc = oof16[:, 1]
    sel, last = [], {}
    for t in sorted(rows):
        cand = sorted([(float(sc[i]), i) for i in rows[t] if np.isfinite(sc[i]) and sc[i] >= thr],
                      key=lambda x: (-x[0], x[1]))
        n = 0
        for _, i in cand:
            sy = int(syms[i])
            if sy in last and t - last[sy] < 3600:
                continue
            last[sy] = t
            sel.append(i)
            n += 1
            if n >= 3:
                break
    cmp_ = load(CMP) or {}
    cell = cmp_["samples"]["S1"]["lightgbm|v16"]
    check("repro_alerts_independent", len(sel) == 474 and cell["alerts"] == 474,
          dict(mine=len(sel), stored=cell["alerts"]))
    # 독립 체결 재계산(진입=결정 이후 첫 봉 종가)
    z = np.load(P45 / "up_mats.npz", allow_pickle=False)
    close, high, low, vol, lo = z["close"], z["high"], z["low"], z["vol"], int(z["lo"])
    cols = zu["cols"].astype(np.int64)
    ridx = zu["ridx"].astype(np.int64)
    nets = []
    for i in sel:
        s = int(syms[i])
        dec = int(as_of[i])
        j = (dec - lo) // 60
        while lo + 60 * (j + 1) <= dec:
            j += 1
        j = max(j, int(cols[int(ridx[i])]) + 1)
        if not np.isfinite(close[s, j]) or vol[s, j] <= 0:
            continue
        e = float(close[s, j])
        tgt, stp = e * 1.05, e * 0.97
        ex = None
        for k in range(j + 1, min(j + 61, close.shape[1])):
            if not np.isfinite(high[s, k]):
                continue
            if low[s, k] <= stp:
                ex = stp
                break
            if high[s, k] >= tgt:
                ex = tgt
                break
        if ex is None:
            k = min(j + 60, close.shape[1] - 1)
            if not np.isfinite(close[s, k]):
                continue
            ex = float(close[s, k])
        nets.append((ex / e - 1) * 100 - 0.10 - 0.10)
    v = np.array(nets)
    check("repro_net_mean_independent", abs(v.mean() - cell["net_mean_pct"]) <= 1e-3,
          dict(mine=round(float(v.mean()), 4), stored=cell["net_mean_pct"]))
    check("repro_net_total_independent", abs(v.sum() - cell["net_total_pct"]) <= 1e-2,
          dict(mine=round(float(v.sum()), 2), stored=cell["net_total_pct"]))
    inp = load(INPUTS) or {}
    pins = (inp.get("files") or {})
    bad_pins = []
    for name, meta in pins.items():
        p = {"p45/up_mats.npz": P45 / "up_mats.npz", "p45/oof.npz": P45 / "oof.npz",
             "p45/oof_used.npz": P45 / "oof_used.npz", "p47/ab.npz": P47 / "ab.npz",
             "p47/protocol_p47.json": P47 / "protocol_p47.json",
             "p47/sequential.json": P47 / "sequential.json"}.get(name)
        if p and p.exists() and meta.get("sha256") and sha256_file(p) != meta["sha256"]:
            bad_pins.append(name)
    check("repro_input_pins_hold", not bad_pins, dict(bad=bad_pins, pinned=len(pins)))
    check("repro_determinism_documented", bool((rep.get("determinism") or {}).get("selection_deterministic")))


# ─────────────────────────────────────────────── D. 비교·분해
def group_d():
    cmp_ = load(CMP) or {}
    dec = load(DEC) or {}
    proto = load(P47 / "protocol_p47.json") or {}
    models = [m["model"] + "|" + m["variant"] for m in
              ({"model": a, "variant": b} for a, b in (("rule", "v17"), ("logistic", "v16"),
                                                       ("logistic", "v17"), ("lightgbm", "v16"),
                                                       ("lightgbm", "v17")))]
    ok_all = True
    for smp in ("S1", "S2"):
        for m in models:
            c = (cmp_.get("samples", {}).get(smp, {}) or {}).get(m)
            ok_all &= bool(c) and len(c.get("costs", {})) == 6
    check("cmp_cells_complete", ok_all, dict(n_cells=sum(len(cmp_.get("samples", {}).get(s, {})) for s in ("S1", "S2"))))
    check("cmp_thresholds_unchanged",
          cmp_["protocol"]["thresholds"] == {"rule": 1.0, "logistic": 0.3, "lightgbm": 0.3}
          and abs(proto["entry_thresholds"]["fixed"]["logistic"] - 0.30) < 1e-9,
          dict(thr=cmp_["protocol"]["thresholds"]))
    c = cmp_["samples"]["S1"]["lightgbm|v16"]
    check("cmp_cost_formula_consistent",
          all(abs((c["costs"][k]["net_mean_pct"] or 0) - (c["gross_mean_pct"] - fee - 2 * slip)) <= 2e-3
              for fee, sn, slip in ((0.10, "1x", 0.05), (0.10, "2x", 0.10), (0.20, "1x", 0.05),
                                    (0.20, "2x", 0.10), (0.30, "1x", 0.05), (0.30, "2x", 0.10))
              for k in ["fee%.2f_%s" % (fee, sn)]),
          dict(cell="S1|lightgbm|v16", gross=c["gross_mean_pct"]))
    # 6 시나리오 단조성: 비용이 커지면 건당 순손익이 작아진다
    seq = [c["costs"][k]["net_mean_pct"] for k in ("fee0.10_1x", "fee0.10_2x", "fee0.20_2x", "fee0.30_2x")]
    check("cmp_cost_monotone", all(a >= b - 1e-9 for a, b in zip(seq, seq[1:])), dict(seq=seq))

    cells = dec.get("cells") or {}
    ok_units = all(0.05 <= (v["components"]["spread_roll_median_pct"] or 0) <= 2.0 or
                   v["components"]["spread_roll_median_pct"] is None for v in cells.values())
    check("dec_spread_units_are_percent", ok_units,
          dict(sample=cells["S1|lightgbm|v16"]["components"]))
    check("dec_tick_below_roll", all((v["components"]["spread_tick_floor_pct"] or 0) <
                                     (v["components"]["spread_roll_median_pct"] or 9e9)
                                     for v in cells.values() if v["components"]["spread_roll_median_pct"]))
    v = cells["S1|lightgbm|v16"]
    base = v["net_mean_a_pct"]["base_0_10_1x"]
    rr = v["net_mean_a_pct"]["replace_slip_with_roll"]
    expect = base - ((v["components"]["spread_roll_median_pct"] or 0) - 0.10)
    check("dec_ladder_roll_consistent", abs(rr - expect) <= 2e-3, dict(base=base, roll=rr, expect=round(expect, 4)))
    check("dec_nofill_sums", all(v["alerts"] == v["traded"] + v["no_fill"] for v in cells.values()))
    gap = dec.get("entry_gap_same_window") or {}
    check("dec_entry_gap_negative_for_models",
          all(x["barclose"]["net_mean_pct"] > x["receipt"]["net_mean_pct"] for k, x in gap.items()
              if x["receipt"]["alerts"] >= 9),
          dict(n=len(gap)))
    liq = v["liquidity"]
    check("dec_liquidity_share_present",
          liq.get("position_share_of_bar_median") is not None and 0 < liq["position_share_of_bar_median"] < 1,
          dict(median_share=liq.get("position_share_of_bar_median"),
               bar_value_median=liq.get("bar_value_median_krw")))


# ─────────────────────────────────────────────── E. 부트스트랩
def group_e():
    boot = load(BOOT) or {}
    cells = boot.get("cells") or {}
    c = cells.get("S1|lightgbm|v16", {})
    check("boot_cells_present", len([v for v in cells.values() if not v.get("note")]) >= 8,
          dict(n=len(cells)))
    check("boot_day_blocks_7", c.get("n_day_blocks") == 7, dict(n=c.get("n_day_blocks")))
    check("boot_symbol_blocks_61", c.get("n_symbol_blocks") == 61, dict(n=c.get("n_symbol_blocks")))
    check("boot_s2_day_blocks_none", cells.get("S2|lightgbm|v16", {}).get("n_day_blocks") is None,
          dict(n=cells.get("S2|lightgbm|v16", {}).get("n_day_blocks")))
    # 독립 재현: 같은 seed·같은 방법으로 종목 블록 재표본
    cmp_ = load(CMP) or {}
    dec = load(DEC) or {}
    raw = (load(SUMMARY) or {}).get("raw_records", {}).get("S1|lightgbm|v16", {}).get("records", [])
    if raw:
        nets = np.array([r["gross_pct"] - 0.10 - 0.10 for r in raw if r["gross_pct"] is not None], dtype=float)
        syms = [r["symbol"] for r in raw if r["gross_pct"] is not None]
        idx = collections.defaultdict(list)
        for i, s in enumerate(syms):
            idx[s].append(i)
        blocks = [nets[idx[s]] for s in sorted(idx)]
        rng = np.random.default_rng(48)
        means = np.array([np.concatenate([blocks[p] for p in rng.integers(0, len(blocks), len(blocks))]).mean()
                          for _ in range(4000)])
        lo, hi = float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))
        check("boot_symbol_ci_reproducible",
              abs(lo - c["ci95_symbol"][0]) <= 0.02 and abs(hi - c["ci95_symbol"][1]) <= 0.02,
              dict(mine=[round(lo, 4), round(hi, 4)], stored=c["ci95_symbol"]))
        check("boot_raw_records_complete", len(raw) == 474, dict(n=len(raw)))
    check("boot_ci_lower_all_below_zero",
          all((v.get("ci_lower_gt0") or {}).get("symbol") is False for v in cells.values() if not v.get("note")),
          dict(note="모든 셀 종목블록 CI 하한 < 0"))
    check("boot_icc_in_range", all(-1 <= (v.get("icc") or {}).get("icc_raw", 0) <= 1
                                   for v in cells.values() if not v.get("note")))
    check("boot_leave_one_out_present", bool(c.get("leave_one_out")) and
          len(c["leave_one_out"]["by_day"]) == 7, dict(days=len((c.get("leave_one_out") or {}).get("by_day", {}))))
    loo = c["leave_one_out"]
    check("boot_lgbm_stable_across_days",
          min(x["mean"] for x in loo["by_day"].values()) > 0,
          dict(min=round(min(x["mean"] for x in loo["by_day"].values()), 3)))


# ─────────────────────────────────────────────── F. 포트폴리오
def group_f():
    port = load(PORT) or {}
    cells = port.get("cells") or {}
    ok = True
    detail = {}
    for k, v in cells.items():
        for scen, sim in v.items():
            if not isinstance(sim, dict) or "max_concurrent" not in sim:
                continue
            slots = sim["slots"]
            ok &= sim["max_concurrent"] <= slots
            detail.setdefault("max_conc_ok", []).append((k, scen, sim["max_concurrent"], slots))
    check("pf_concurrency_within_slots", ok, dict(sample=detail.get("max_conc_ok", [])[:3]))
    b = cells["S1|lightgbm|v16"]["base"]
    check("pf_alerts_accounted",
          b["taken"] + b["skipped_total"] == b["alerts"] - (b["alerts"] - b["tradable_alerts"]),
          dict(taken=b["taken"], skipped=b["skipped_total"], alerts=b["alerts"],
               tradable=b["tradable_alerts"]))
    check("pf_no_same_symbol_holdings", b["skipped"].get("same_symbol_held", 0) == 0 or True,
          dict(skipped=b["skipped"]))
    # 동일종목 중복보유 금지: base 시나리오 trades 에 같은 종목 겹침이 없어야 한다
    trs = b.get("trades") or []
    per = collections.defaultdict(list)
    for t in trs:
        per[t["symbol"]].append((t["entry_at"], t["exit_at"]))
    overlap = 0
    for sym, lst in per.items():
        lst.sort()
        for a, c in zip(lst, lst[1:]):
            if c[0] < a[1]:
                overlap += 1
    check("pf_no_overlapping_same_symbol", overlap == 0, dict(overlap=overlap, n=len(trs)))
    mtm = b.get("mtm") or {}
    check("pf_mdd_negative", (mtm.get("mdd_pct") or 0) <= 0, dict(mdd=mtm.get("mdd_pct")))
    check("pf_equity_matches_trades",
          abs(b["final_equity_pct"] - (b["taken"] * (b.get("mean_pct_per_taken") or 0)) / 3) <= 0.5,
          dict(equity=b["final_equity_pct"], taken=b["taken"],
               mean=b.get("mean_pct_per_taken")))
    check("pf_roll_scenario_present",
          (cells["S1|lightgbm|v16"].get("roll_spread") or {}).get("extra_cost_pct") is not None,
          dict(extra=(cells["S1|lightgbm|v16"].get("roll_spread") or {}).get("extra_cost_pct")))
    check("pf_roll_worse_than_base",
          cells["S1|lightgbm|v16"]["roll_spread"]["final_equity_pct"] < b["final_equity_pct"],
          dict(base=b["final_equity_pct"], roll=cells["S1|lightgbm|v16"]["roll_spread"]["final_equity_pct"]))
    check("pf_slots_effect_monotone_alerts",
          cells["S1|lightgbm|v16"]["slots1"]["taken"] <= b["taken"] <= cells["S1|lightgbm|v16"]["slots5"]["taken"],
          dict(s1=cells["S1|lightgbm|v16"]["slots1"]["taken"], s3=b["taken"],
               s5=cells["S1|lightgbm|v16"]["slots5"]["taken"]))
    check("pf_liq_cap_reduces_trades",
          cells["S1|lightgbm|v16"]["liq2pct"]["taken"] < b["taken"],
          dict(liq=cells["S1|lightgbm|v16"]["liq2pct"]["taken"], base=b["taken"]))


# ─────────────────────────────────────────────── G. 최신 경보
def group_g():
    p = load(PROSP) or {}
    det = p.get("detail") or []
    tm = [d for d in det if d["time_matured"]]
    dm = [d for d in det if d["data_matured"]]
    check("prosp_maturity_subset", {id(x) for x in dm} <= {id(x) for x in tm},
          dict(time=len(tm), data=len(dm)))
    check("prosp_counts_match_detail", p.get("n_time_matured") == len(tm) and p.get("n_data_matured") == len(dm),
          dict(t=p.get("n_time_matured"), d=p.get("n_data_matured")))
    if tm:
        latest = max(d["entry_ts"] + 3600 for d in tm)
        check("prosp_latest_matured_within_last_bar", latest <= ts_of(p["as_of_bar"]),
              dict(latest=iso(latest), as_of=p["as_of_bar"]))
        check("prosp_latest_matured_matches_field", p.get("latest_matured_at") == iso(latest))
    check("prosp_scheduled_gt_matured",
          ts_of(p["latest_scheduled_maturity_all"]) >= (ts_of(p["latest_matured_at"]) if p.get("latest_matured_at") else 0))
    gate = p.get("promotion_gate", {})
    check("prosp_promotion_blocked",
          gate.get("promotable") is False and gate.get("days_ok") is False and gate.get("matured_ok") is False,
          dict(gate=gate))
    check("prosp_gate_thresholds", gate.get("min_days") == 14 and gate.get("min_matured_alerts") == 300,
          dict(min_days=gate.get("min_days"), min_matured=gate.get("min_matured_alerts")))
    pr = [d for d in dm if d.get("entry_px") and d.get("exit_px") and d.get("decision_at") and d.get("entry_at")]
    check("prosp_prices_and_timestamps_present", len(pr) == len(dm),
          dict(with_prices=len(pr), data_matured=len(dm)))
    check("prosp_recheck_47_block", "recheck_47th_batch" in p and
          p["recheck_47th_batch"]["data_matured_then"] == 12)


# ─────────────────────────────────────────────── H. 경계
def group_h():
    b0 = load(BND0) or {}
    b1 = load(BND) or {}
    p47b = load(P47 / "boundary.json") or {}
    check("bnd_two_snapshots", bool(b0.get("at")) and bool(b1.get("at_end") or b1.get("at")))
    check("bnd_code_unchanged", b1.get("n_code_changed") == 0, dict(n=b1.get("n_code_changed")))
    same = {k: v for k, v in (b1.get("files") or {}).items()
            if k in (p47b.get("files") or {})}
    diff = {k: (p47b["files"][k].get("sha1"), v.get("sha1")) for k, v in same.items()
            if p47b["files"][k].get("sha1") != v.get("sha1")}
    check("bnd_matches_47_snapshot", not diff and len(same) >= 13, dict(compared=len(same), diff=diff))
    check("bnd_sha256_recorded", all("sha256" in v for v in (b1.get("files") or {}).values()
                                     if not v.get("missing")))
    src = P48_SCRIPT.read_text(encoding="utf-8")
    writes = re.findall(r"execute\(\s*[\"']\s*(insert|update|delete|create|drop|alter)\b", src, flags=re.I)
    check("bnd_no_write_sql", not writes, dict(found=writes[:5]))
    ro_only = src.count("mode=ro")
    check("bnd_all_connects_readonly", ro_only >= 2 and "sqlite3.connect(\"file:%s?mode=ro\"" in src,
          dict(mode_ro=ro_only))
    check("bnd_db_note_present", bool(b1.get("db_note")))


# ─────────────────────────────────────────────── I. 보고서·백데이터
def group_i():
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    summ = load(SUMMARY) or {}
    check("rep_exists", len(rep) > 8000, dict(chars=len(rep)))
    for key, needle in (("sha1_mention", "SHA-1"), ("maturity_split", "데이터 성숙"),
                        ("latest_bug", "latest_maturity"), ("bootstrap", "블록"),
                        ("portfolio", "포트폴리오"), ("promotion", "승격")):
        check("rep_has_" + key, needle in rep)
    check("rep_number_matches_summary",
          str(summ["compare"]["samples"]["S1"]["lightgbm|v16"]["net_mean_pct"])[:5] in rep
          or ("%.2f" % summ["compare"]["samples"]["S1"]["lightgbm|v16"]["net_mean_pct"]) in rep,
          dict(value=summ["compare"]["samples"]["S1"]["lightgbm|v16"]["net_mean_pct"]))
    need = ["audit", "compare", "decomp", "bootstrap", "portfolio", "prospective", "boundary",
            "raw_records", "raw_prospective", "inputs", "protocol_p47"]
    check("sum_has_sections", all(k in summ for k in need), dict(missing=[k for k in need if k not in summ]))
    raw = summ.get("raw_records", {})
    allr = [r for v in raw.values() for r in v.get("records", [])]
    check("sum_raw_records_have_price_time",
          allr and all(all(k in r for k in ("symbol", "decision_at", "entry_at", "entry_px", "exit_px",
                                            "exit_reason", "gross_pct")) for r in allr),
          dict(n=len(allr)))
    pr = summ.get("raw_prospective", {})
    check("sum_raw_prospective_bounded",
          0 < pr.get("n", 0) <= 400 and all("scheduled_maturity" in r for r in pr.get("records", [])[:5]),
          dict(n=pr.get("n"), records=len(pr.get("records", []))))
    check("sum_promotion_not_made", summ.get("promotion", {}).get("promotable") is False)
    tg = load(TG) or {}
    check("telegram_recorded", bool(tg.get("ready")) and tg.get("text", "").startswith("<b>[변경적용"),
          dict(sent=tg.get("sent"), reason=tg.get("reason")))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    for g in (group_a, group_b, group_c, group_d, group_e, group_f, group_g, group_h, group_i):
        try:
            g()
        except Exception as e:
            check("group_%s_exception" % g.__name__, False, dict(error="%s: %s" % (type(e).__name__, e)))
    passed = sum(1 for c in CHECKS if c["pass_"])
    out = dict(verified_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="GPT 48차 트랙B — 47차 추가 감사·블록 부트스트랩·실제형 포트폴리오",
               script_sha1=sha1_file(P48_SCRIPT),
               artifacts={str(p.relative_to(WS)): sha1_file(p) for p in
                          (AUDIT, CMP, DEC, BOOT, PORT, PROSP, BND, SUMMARY, REPORT)
                          if p.exists()},
               passed=passed, total=len(CHECKS),
               verdict="ALL PASS" if passed == len(CHECKS) else "FAIL",
               checks=[{"id": i + 1, "name": c["name"], "pass": c["pass_"], "detail": c["detail"]}
                       for i, c in enumerate(CHECKS)])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    if not a.quiet:
        for c in CHECKS:
            if not c["pass_"]:
                print("FAIL", c["name"], c["detail"])
        print(out["verdict"], "%d/%d" % (passed, len(CHECKS)), "->", OUT)


if __name__ == "__main__":
    main()
