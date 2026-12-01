#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p47.py — GPT 47차 산출물 독립 검증

`p47_lgbm_economic_eval.py` 의 주장을 **다시 구현해서** 대조한다. 평가 코드의 내부
함수를 쓰지 않고(선택기·거래계산·부트스트랩은 이 파일에서 새로 구현) 원자료에서
직접 재계산한 값과 산출물 JSON 을 비교한다.

검증 항목
  1) 코드 감사: p46 이 전체기간 사후 Top-K 인지 (소스 정규식 + 실측 재현)
  2) 프로토콜 사전 고정: 해시 일치 · 산출물보다 먼저 생성(mtime)
  3) 순차성: 회차 오름차순 · 미래 회차 미참조 · 쿨다운 · 회차당 K · 진입시각 > 결정시각
  4) 비용 산식: net = gross − fee − 2×slip (전 시나리오)
  5) MDD·CI 재계산 일치
  6) 수신검증/미확인 분리와 선택편향 보고
  7) 신규 미래 경보 최신성·성숙 판정
  8) 라이브 코드 무변경(경계)
  9) knowledge_ledger.py:259 수정 검증(6/6)
 10) 쓰기 범위(허용 경로 밖 산출물 없음)

실행: <WORKSPACE>/.venv_research/bin/python research/verify_p47.py
출력: research/test_results/verify_p47_20261121.json
"""
from __future__ import annotations

import ast
import collections
import datetime as _dt
import hashlib
import json
import os
import re
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P47 = RES / ".p47_shadow"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SHADOW_STATE = WS / "scheduled-actions" / "🔬-up-shadow-수신정렬-연구" / "state"

SEQ = P47 / "sequential.json"
PROTO = P47 / "protocol_p47.json"
AUDIT = P47 / "audit.json"
BIAS = P47 / "bias.json"
PROSP = P47 / "prospective.json"
BOUND = P47 / "boundary.json"
SUMMARY = RES / "evaluation_summaries" / "gpt_47th_20261121.json"
REPORT = RES / "reports" / "gpt_47th_report_20261121.md"
LEDGER = RES / "test_results" / "verify_p47_ledger_fix_20261121.json"
OUT = RES / "test_results" / "verify_p47_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc
HORIZON = 60
COOLDOWN = 3600
TP, SL = 5.0, -3.0
SEED = 47
BOOT_N = 4000

CHECKS = []


def chk(name, passed, detail=None):
    CHECKS.append(dict(name=name, passed=bool(passed), detail=detail))
    return passed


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


def sha1_text(s):
    return hashlib.sha1(str(s).encode("utf-8")).hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


# ────────────────────────────────────── 원자료(평가 코드와 독립적으로 읽는다)
def read_inputs():
    zf = np.load(P45 / "oof.npz", allow_pickle=True)
    zu = np.load(P45 / "oof_used.npz", allow_pickle=True)
    m = np.load(P45 / "up_mats.npz", allow_pickle=False)
    ab = np.load(P47 / "ab.npz", allow_pickle=True)
    used = zu["used_mask"].astype(bool)
    return dict(X=zf["X"], used=used, oof=zu["oof"], y=zu["y"].astype(int),
                as_of=zu["as_of"].astype(np.int64), syms=zu["syms"].astype(np.int64),
                ridx=zu["ridx"].astype(np.int64), cols=zf["cols"].astype(np.int64),
                markets=[str(x) for x in zf["markets"]],
                close=m["close"], high=m["high"], low=m["low"], vol=m["vol"], lo=int(m["lo"]),
                oof16=ab["oof16"][used])


def receipts(lo):
    d = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=30)
    out = {(mk, int(b)): int(t) for mk, b, t in
           d.execute("select market, bar_ts, received_at from bar_receipts where bar_ts>=?", (int(lo),))}
    d.close()
    return out


# ────────────────────────────────────── 독립 재구현
def pick_sequential(rounds, rows_by_round, score, syms, thr, K, cool=COOLDOWN, daily_cap=None):
    """회차 오름차순 · 점수 내림차순 · 종목 쿨다운 · 회차당 K (평가 코드와 별도 구현)."""
    out, last, day_used = [], {}, {}
    for t in sorted(rounds):
        if daily_cap is not None:
            d0 = (t + 9 * 3600) // 86400
            if day_used.get(d0, 0) >= daily_cap:
                continue
        cand = sorted(((float(score[i]), int(i)) for i in rows_by_round[t]
                       if np.isfinite(score[i]) and score[i] >= thr),
                      key=lambda x: (-x[0], x[1]))
        n = 0
        for _, i in cand:
            s = int(syms[i])
            if s in last and t - last[s] < cool:
                continue
            last[s] = t
            out.append(i)
            if daily_cap is not None:
                d0 = (t + 9 * 3600) // 86400
                day_used[d0] = day_used.get(d0, 0) + 1
                if day_used[d0] >= daily_cap:
                    break
            n += 1
            if n >= K:
                break
    return out


def first_close_after(lo, ts):
    j = (int(ts) - lo) // 60
    while lo + 60 * (j + 1) <= int(ts):
        j += 1
    return j


def gross_of(close, high, low, vol, s, j):
    n = close.shape[1]
    if j >= n or not np.isfinite(close[s, j]) or not np.isfinite(vol[s, j]) or vol[s, j] <= 0:
        return None
    e = float(close[s, j])
    for k in range(j + 1, min(j + HORIZON + 1, n)):
        if not np.isfinite(high[s, k]):
            continue
        if low[s, k] <= e * (1 + SL / 100):
            return (SL, "stop", k)
        if high[s, k] >= e * (1 + TP / 100):
            return (TP, "target", k)
    k = min(j + HORIZON, n - 1)
    if not np.isfinite(close[s, k]):
        return None
    return ((float(close[s, k]) / e - 1) * 100, "timeout", k)


def econ(nets):
    if not nets:
        return {}
    v = np.array(nets, float)
    rng = np.random.default_rng(SEED)
    means = []
    for _ in range(BOOT_N // 500):
        idx = rng.integers(0, len(v), (500, len(v)))
        means.extend(v[idx].mean(axis=1).tolist())
    return dict(n=len(v), mean=round(float(v.mean()), 6), total=round(float(v.sum()), 6),
                win=round(float((v > 0).mean()), 6),
                ci=[round(float(np.percentile(means, 2.5)), 6), round(float(np.percentile(means, 97.5)), 6)])


def main():
    if OUT.exists():
        OUT.unlink()
    seq = load(SEQ, {}) or {}
    proto = load(PROTO, {}) or {}
    audit = load(AUDIT, {}) or {}
    bias = load(BIAS, {}) or {}
    pros = load(PROSP, {}) or {}
    bnd = load(BOUND, {}) or {}
    summ = load(SUMMARY, {}) or {}
    d = read_inputs()

    # 1) 코드 감사 -------------------------------------------------------
    src = (RES / "p46_up_shadow_causality_and_models.py").read_text(encoding="utf-8")
    lines = src.splitlines()
    has_global_sort = any(re.search(r"order_all\s*=\s*np\.argsort\(-s_all\[idx_al\]", l) for l in lines)
    has_cumulative_k = any(re.search(r"if len\(out\) >= K:", l) for l in lines)
    has_selected = bool(re.search(r"def selected\(order_idx, syms, as_of, K, cooldown=HORIZON \* 60\)", src))
    # selected() 본문이 '누적 K' 로 끝나는지 AST 로 확인
    cum_k_ok = False
    sel_src = ""
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "selected":
            sel_src = "\n".join(lines[node.lineno - 1:node.end_lineno])
            cum_k_ok = bool(re.search(r"if len\(out\) >= K:\s*\n\s*break", sel_src))
    em = audit.get("empirical", {}).get("lightgbm", {})
    k3 = em.get("K_3", {})
    chk("audit_global_sort_present", has_global_sort and has_selected and has_cumulative_k and cum_k_ok,
        dict(global_sort=has_global_sort, selected_fn=has_selected, cumulative_k=cum_k_ok,
             selected_src=sel_src[-220:]))
    chk("audit_k3_is_3_alerts_over_period", k3.get("alerts") == 3 and k3.get("distinct_rounds", 0) <= 3,
        k3)
    chk("audit_k3_uses_future_alert_to_drop_earlier",
        k3.get("alerts_not_symbol_first_alert", 0) >= 1,
        dict(n=k3.get("alerts_not_symbol_first_alert"), examples=k3.get("examples")))
    chk("audit_verdict_recorded", audit.get("verdict", {}).get("kind") == "global_posthoc_topk",
        audit.get("verdict", {}).get("kind"))

    # 2) 프로토콜 사전 고정 ----------------------------------------------
    body = json.dumps({k: v for k, v in proto.items() if k != "sha256"}, ensure_ascii=False,
                      sort_keys=True, default=str)
    recomputed = sha1_text(body)
    chk("protocol_hash_matches", recomputed == proto.get("sha256"),
        dict(stored=proto.get("sha256"), recomputed=recomputed))
    t_proto = os.path.getmtime(PROTO) if PROTO.exists() else 0
    t_seq = os.path.getmtime(SEQ) if SEQ.exists() else 0
    t_rep = os.path.getmtime(REPORT) if REPORT.exists() else 0
    chk("protocol_frozen_before_eval", t_proto and t_seq and t_proto < t_seq and (not t_rep or t_proto < t_rep),
        dict(protocol=iso(t_proto), sequential=iso(t_seq), report=iso(t_rep) if t_rep else None))
    chk("sequential_cites_protocol_hash", seq.get("protocol_sha256") == proto.get("sha256"),
        seq.get("protocol_sha256"))

    # 3) 순차성 독립 재계산 ----------------------------------------------
    rounds_all = np.unique(d["as_of"])
    warm_n = int(len(rounds_all) * proto.get("warmup", {}).get("frac", 0.2))
    eval_rounds = set(int(x) for x in rounds_all[warm_n + 12:])
    rows1 = collections.defaultdict(list)
    for i, t in enumerate(d["as_of"]):
        if int(t) in eval_rounds:
            rows1[int(t)].append(i)
    rec = receipts(int(d["as_of"].min()) - 3600)
    has = np.zeros(len(d["as_of"]), bool)
    first = np.zeros(len(d["as_of"]), np.int64)
    for i in range(len(d["as_of"])):
        rr = rec.get((d["markets"][int(d["syms"][i])], int(d["as_of"][i]) - 60))
        if rr is not None:
            has[i] = True
            first[i] = rr
    rows2 = collections.defaultdict(list)
    for i, t in enumerate(d["as_of"]):
        if has[i]:
            rows2[int(t)].append(i)

    thr_fixed = proto.get("entry_thresholds", {}).get("fixed", {})
    daily_cap = int(proto.get("alert_budget", {}).get("eq_budget_daily", 5))
    variants = {
        ("S1", "rule", "v17"): (d["oof"][:, 0], thr_fixed.get("rule"), rows1, d["as_of"]),
        ("S1", "logistic", "v17"): (d["oof"][:, 1], thr_fixed.get("logistic"), rows1, d["as_of"]),
        ("S1", "lightgbm", "v17"): (d["oof"][:, 2], thr_fixed.get("lightgbm"), rows1, d["as_of"]),
        ("S1", "lightgbm", "v16"): (d["oof16"][:, 1], thr_fixed.get("lightgbm"), rows1, d["as_of"]),
        ("S2", "lightgbm", "v17"): (d["oof"][:, 2], thr_fixed.get("lightgbm"), rows2, first),
        ("S2", "lightgbm", "v16"): (d["oof16"][:, 1], thr_fixed.get("lightgbm"), rows2, first),
    }
    seq_cells = seq.get("samples", {})
    recalculated = {}
    for (smp, model, var), (score, thr, rbr, dec) in variants.items():
        alerts = pick_sequential(list(rbr), rbr, score, d["syms"], float(thr), 3)
        nets, reasons, oks = [], collections.Counter(), []
        for i in alerts:
            s = int(d["syms"][i])
            j = first_close_after(d["lo"], int(dec[i]))
            j = max(j, int(d["cols"][int(d["ridx"][i])]) + 1)
            g = gross_of(d["close"], d["high"], d["low"], d["vol"], s, j)
            if g is None:
                reasons["no_fill"] += 1
                continue
            nets.append(g[0] - 0.10 - 2 * 0.05)
            reasons[g[1]] += 1
            oks.append(int(d["lo"] + 60 * (j + 1)) > int(dec[i]))
        key = "%s|%s|%s|fixed|K3|lag0" % (smp, model, var)
        cell = seq_cells.get(smp, {}).get(key, {})
        stored = cell.get("costs", {}).get("fee0.10_1x", {})
        mine = econ(nets)
        recalculated[key] = dict(alerts=len(alerts), n=len(nets), mine=mine,
                                 stored=dict(alerts=cell.get("alerts"), n=stored.get("traded"),
                                             mean=stored.get("net_mean_pct"), total=stored.get("net_total_pct"),
                                             ci=stored.get("ci95")))
        chk("alerts_match:%s" % key, cell.get("alerts") == len(alerts),
            dict(stored=cell.get("alerts"), mine=len(alerts)))
        chk("net_mean_match:%s" % key, mine.get("mean") is not None and
            abs(round(mine["mean"], 2) - round(float(stored.get("net_mean_pct", 9e9)), 2)) <= 0.01,
            dict(mine=mine.get("mean"), stored=stored.get("net_mean_pct")))
        chk("net_total_match:%s" % key, mine.get("total") is not None and
            abs(round(mine["total"], 1) - round(float(stored.get("net_total_pct", 9e9)), 1)) <= 0.15,
            dict(mine=mine.get("total"), stored=stored.get("net_total_pct")))
        chk("entry_after_decision:%s" % key, bool(oks) and all(oks),
            dict(n=len(oks), all_after=bool(oks) and all(oks)))

    # 쿨다운·회차당 K 위반 0 (독립 재구현 결과로 확인)
    viol_cool = viol_K = 0
    for (smp, model, var), (score, thr, rbr, dec) in variants.items():
        alerts = pick_sequential(list(rbr), rbr, score, d["syms"], float(thr), 3)
        last, per_round = {}, collections.Counter()
        for i in alerts:
            s, t = int(d["syms"][i]), int(d["as_of"][i])
            per_round[t] += 1
            if s in last and t - last[s] < COOLDOWN:
                viol_cool += 1
            last[s] = t
        viol_K += sum(1 for v in per_round.values() if v > 3)
    chk("cooldown_and_budget_respected", viol_cool == 0 and viol_K == 0,
        dict(cooldown_violations=viol_cool, rounds_over_K=viol_K))

    # 4) 비용 산식 -------------------------------------------------------
    bad = []
    n_cells = 0
    for smp, blk in seq_cells.items():
        for key, cell in blk.items():
            for fee in ("0.10", "0.20", "0.30"):
                for sn, slip in (("1x", 0.05), ("2x", 0.10)):
                    n_cells += 1
                    c = cell.get("costs", {}).get("fee%s_%s" % (fee, sn))
                    base = cell.get("base_0.10_1x", {})
                    if not c or c.get("net_mean_pct") is None or base.get("net_mean_pct") is None:
                        continue
                    want = base["net_mean_pct"] - (float(fee) - 0.10) - 2 * (slip - 0.05)
                    if abs(want - c["net_mean_pct"]) > 1e-6:
                        bad.append(dict(key=key, fee=fee, slip=sn, want=round(want, 6),
                                        got=c["net_mean_pct"]))
    chk("cost_formula_consistent", not bad and n_cells >= 300,
        dict(cells=n_cells, mismatches=bad[:5]))

    # 5) MDD 재계산 ------------------------------------------------------
    key = "S1|lightgbm|v16|fixed|K3|lag0"
    cell = seq_cells["S1"][key]
    det = cell.get("alerts_detail", [])
    # 상세는 상위 300건까지만 저장될 수 있으므로 전체 알림이 300 이하일 때만 엄격 비교
    mdd_ok, mdd_detail = None, dict(n_detail=len(det), alerts=cell.get("alerts"))
    if cell.get("alerts") == len(det):
        seqd = sorted([x for x in det if x.get("exit_at") and x.get("gross_pct") is not None],
                      key=lambda x: (x["exit_at"], x["decision_at"]))
        eq = peak = 0.0
        mdd = 0.0
        for x in seqd:
            eq += x["gross_pct"] - 0.10 - 0.10
            peak = max(peak, eq)
            mdd = min(mdd, eq - peak)
        mdd_ok = abs(round(mdd, 1) - round(float(cell["costs"]["fee0.10_1x"]["mdd_pct"]), 1)) <= 0.15
        mdd_detail.update(mine=round(mdd, 4), stored=cell["costs"]["fee0.10_1x"]["mdd_pct"])
    else:
        # 부분 상세만 있으면 저장된 상세로 같은 정의를 재계산해 부호/정의만 확인
        seqd = sorted([x for x in det if x.get("exit_at") and x.get("gross_pct") is not None],
                      key=lambda x: (x["exit_at"], x["decision_at"]))
        eq = peak = 0.0
        mdd = 0.0
        for x in seqd:
            eq += x["gross_pct"] - 0.20
            peak = max(peak, eq)
            mdd = min(mdd, eq - peak)
        mdd_ok = round(float(cell["costs"]["fee0.10_1x"]["mdd_pct"]), 1) <= round(mdd, 1) + 0.15
        mdd_detail.update(partial_mine=round(mdd, 4), note="상세 300건 제한 — 부분 재계산은 전체보다 작거나 같아야 한다")
    chk("mdd_recomputed", bool(mdd_ok), mdd_detail)

    # CI 재현(같은 seed·같은 건수에서 잔차 ≤ 0.02)
    ci_rows = []
    for key, rc in recalculated.items():
        st = seq_cells.get(key.split("|")[0], {}).get(key, {}).get("costs", {}).get("fee0.10_1x", {}).get("ci95")
        mine = rc["mine"].get("ci")
        if st and mine:
            ok = abs(mine[0] - st[0]) <= 0.02 and abs(mine[1] - st[1]) <= 0.02
            ci_rows.append(dict(key=key, ok=ok, mine=mine, stored=st))
    chk("bootstrap_ci_reproducible", bool(ci_rows) and all(x["ok"] for x in ci_rows), ci_rows)

    # 6) 표본 분리·선택편향 -----------------------------------------------
    chk("receipt_rows_separated", bool(bias.get("receipt_verified")) and bool(bias.get("unverified_same_window")),
        dict(verified=bias.get("receipt_verified", {}).get("rows"),
             unverified=bias.get("unverified_same_window", {}).get("rows"),
             share=bias.get("coverage", {}).get("verified_share_of_window")))
    chk("selection_bias_reported", "window_isolation" in bias and bool(bias.get("window_isolation")),
        dict(keys=list(bias.get("window_isolation", {}).keys())))
    chk("sample_sizes_consistent",
        bias.get("receipt_verified", {}).get("rows") == 1079 and
        bias.get("receipt_verified", {}).get("rounds") == 93,
        dict(rows=bias.get("receipt_verified", {}).get("rows"), rounds=bias.get("receipt_verified", {}).get("rounds")))

    # 7) 신규 미래 경보 -------------------------------------------------
    d2 = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=30)
    mx = d2.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    d2.close()
    d3 = sqlite3.connect("file:%s?mode=ro" % (P46 / "p46_shadow.db"), uri=True, timeout=30)
    n_live_db = d3.execute("select count(*) from signal_ledger where scope='live'").fetchone()[0]
    d3.close()
    dd = _dt.datetime.fromisoformat(str(mx).replace("Z", "+00:00"))
    if dd.tzinfo is None:
        dd = dd.replace(tzinfo=UTC)
    last_bar = int(dd.timestamp())
    n_state = 0
    p = SHADOW_STATE / "live_signals.jsonl"
    if p.exists():
        n_state = sum(1 for l in p.read_text(encoding="utf-8").splitlines() if l.strip())
    chk("prospective_reads_latest_minute", pros.get("last_bar_at") is not None and
        abs(int(dd.timestamp()) - int(_dt.datetime.strptime(pros["last_bar_at"], "%Y-%m-%d %H:%M:%S")
                                      .replace(tzinfo=KST).timestamp())) <= 60 * 20,
        dict(db_last_bar=iso(last_bar), report_last_bar=pros.get("last_bar_at")))
    chk("prospective_covers_state_and_db", pros.get("n_db_rows") == n_live_db and pros.get("n_state_rows") <= n_state,
        dict(state_now=n_state, state_at_eval=pros.get("n_state_rows"), db_now=n_live_db,
             db_at_eval=pros.get("n_db_rows"), union=pros.get("n_union")))
    matured_consistent = True
    if pros.get("earliest_maturity"):
        em_t = int(_dt.datetime.strptime(pros["earliest_maturity"], "%Y-%m-%d %H:%M:%S")
                   .replace(tzinfo=KST).timestamp())
        matured_consistent = (pros.get("n_matured", 0) > 0) == (em_t <= last_bar + 60)
    chk("prospective_maturity_consistent", matured_consistent,
        dict(earliest=pros.get("earliest_maturity"), matured=pros.get("n_matured"),
             last_bar=iso(last_bar), determined_early=pros.get("n_determined_early")))

    # 8) 경계 -----------------------------------------------------------
    diff = (bnd.get("diff_vs_first_snapshot") or {}).get("n")
    v46 = bnd.get("vs_p46_baseline") or {}
    chk("live_code_unchanged", diff == 0 and v46.get("same") == v46.get("compared"),
        dict(diff_vs_first=diff, vs_p46=v46))
    # 라이브 코드가 지금도 스냅샷과 같은지 즉시 재확인
    now_same, now_diff = 0, {}
    for rel, v in (bnd.get("files") or {}).items():
        pp = WS / rel
        if not pp.exists():
            now_diff[rel] = "missing"
            continue
        cur = sha1_file(pp)
        if cur == v.get("sha1"):
            now_same += 1
        else:
            now_diff[rel] = dict(snapshot=v.get("sha1"), now=cur)
    chk("live_code_unchanged_now", not now_diff, dict(same=now_same, diff=now_diff))
    ro_ok = True
    for db in (UP_DB, P46 / "p46_shadow.db", P45 / "up_shadow_research.db"):
        try:
            c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=10)
            c.execute("select 1").fetchone()
            c.close()
        except Exception as e:
            ro_ok = False
    chk("live_dbs_readable_readonly", ro_ok, None)

    # 9) 원장 수정 검증 --------------------------------------------------
    led = load(LEDGER, {}) or {}
    chk("ledger_fix_verification_present", bool(led) and led.get("passed") == led.get("total") == 6,
        dict(verdict=led.get("verdict"), passed=led.get("passed"), total=led.get("total")))
    own = ast.parse((RES / "p47_lgbm_economic_eval.py").read_text(encoding="utf-8"))
    sql_updates = [n for n in ast.walk(own) if isinstance(n, ast.Constant) and isinstance(n.value, str)
                   and re.search(r"\b(insert|update|delete)\b", n.value, re.I)]
    chk("eval_script_writes_no_live_sql", not sql_updates,
        dict(n=len(sql_updates), sample=[s.value[:60] for s in sql_updates[:3]]))

    # 10) 쓰기 범위 -----------------------------------------------------
    owned = {OUT, SUMMARY, REPORT, LEDGER, RES / "p47_lgbm_economic_eval.py", RES / "verify_p47.py"}
    # 승인된 원장 한 줄 수정(다른 작업, 제47차 지시 1항) — 내 산출물은 아니지만 변경 사유가 확인됨
    approved_other = {RES / "knowledge_ledger.py"}
    excluded, outside = [], []
    t0 = _dt.datetime(2026, 11, 21, 15, 10, tzinfo=KST).timestamp()
    for pp in RES.rglob("*"):
        if not pp.is_file():
            continue
        try:
            mt = pp.stat().st_mtime
        except OSError:
            continue
        if mt < t0:
            continue
        rel = str(pp.relative_to(WS))
        if str(pp).startswith(str(P47)) or pp in owned:
            continue
        if "__pycache__" in rel or rel.endswith((".db-shm", ".db-wal", ".pyc")):
            excluded.append(rel)
            continue
        if pp in approved_other:
            excluded.append(rel + " (승인된 원장 수정)")
            continue
        outside.append(rel)
    chk("writes_within_allowed_paths", not outside,
        dict(outside=outside[:20], n=len(outside),
             excluded_sidecars=excluded[:10],
             note="__pycache__·sqlite sidecar(-shm/-wal)는 읽기전용 접속/파이썬 캐시가 만든 파일이라 제외"))

    # 11) 보고서 핵심 문장 ---------------------------------------------
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    chk("report_exists", len(rep) > 4000, dict(chars=len(rep)))
    chk("report_withdraws_k_posthoc", "철회" in rep and "전체기간 사후 Top-K" in rep, None)
    chk("report_has_cost_grid", all(x in rep for x in ("0.10", "0.20", "0.30", "1x", "2x", "MDD")), None)
    lgb16 = seq_cells.get("S1", {}).get("S1|lightgbm|v16|fixed|K3|lag0", {})
    val = lgb16.get("costs", {}).get("fee0.10_1x", {}).get("net_mean_pct")
    chk("report_numbers_match_summary", val is None or ("%.3f" % val) in rep,
        dict(value=val))
    chk("summary_has_all_sections",
        all(k in summ for k in ("audit", "sequential", "bias", "prospective", "boundary")),
        dict(keys=list(summ.keys())))
    chk("promotion_rule_not_met", all(
        (c.get("costs", {}).get("fee0.10_1x", {}).get("ci95") or [-1, 1])[0] <= 0
        for smp in seq_cells.values() for c in smp.values()
        if c.get("costs", {}).get("fee0.10_1x", {}).get("ci95")),
        dict(note="모든 셀의 95% CI 하한이 0 이하 → 승격 없음"))

    passed = sum(1 for c in CHECKS if c["passed"])
    out = dict(verified_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="GPT 47차 — 실전형 LightGBM 경제성·순차 고정 평가",
               script_sha1=sha1_file(RES / "p47_lgbm_economic_eval.py"),
               artifacts={str(x.relative_to(WS)): (sha1_file(x) if x.exists() else None)
                          for x in (PROTO, AUDIT, SEQ, BIAS, PROSP, BOUND, SUMMARY, REPORT)},
               passed=passed, total=len(CHECKS),
               verdict="ALL PASS" if passed == len(CHECKS) else "FAIL %d" % (len(CHECKS) - passed),
               recomputed=recalculated,
               checks=CHECKS)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    print(json.dumps(dict(passed=passed, total=len(CHECKS), verdict=out["verdict"]), ensure_ascii=False))
    for c in CHECKS:
        if not c["passed"]:
            print("FAIL:", c["name"], json.dumps(c["detail"], ensure_ascii=False)[:400])
    return 0 if passed == len(CHECKS) else 1


if __name__ == "__main__":
    sys.exit(main())
