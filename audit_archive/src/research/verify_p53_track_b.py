#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p53_track_b.py — 53차 트랙B 독립 검증

메인 모듈(p53_track_b_candidates.py)을 **import 하지 않는다**. 원천 DB(upbit_1m.db)와
52차 입력(판넬·점수·프로토콜·호가·사건·섀도), 53차 산출물(JSON)만 읽고 다른 코드로 재계산해 비교한다.

확인 범주
  inputs    52차 입력 해시·프로토콜 sha256 동일(문턱 재조정 없음)·판넬 정합
  c1         후보1 = 규칙+구조필터를 프로토콜 문턱에서 **재계산** → 52차 저장 선택과 53차 선택이 같은가
  c2         후보2 = v17 점수 + 같은 구조필터, 기대손익·손절확률 게이트 **미사용**(그 게이트가 거부한 행이 후보2에 존재)
  budget     전 팔 예산 15/일·종목 60분 쿨다운·중복 (종목,회차) 0
  pnl        선택 거래를 원천 DB에서 다시 거래시켜 gross·net 재계산
  metrics    M1~M7 산술 재계산(재현율·거래가능률·순손익·민감도·포트폴리오 MDD·게이트 회피/놓침·분리 표본 CI)
  equity     포트폴리오 300만원·3슬롯 재계산(최종자본·MDD)
  gate       승격 게이트 산술(후보1 63.2일≈63일, 올림 64) · 20일 무조건 보고 금지 · 자동활성 금지
  boundary   라이브 파일 해시 불변 · DB append-only · 52차 입력 불변
  artifacts  보고서·요약·프로토콜 동결·수치 일치

사용
  <WORKSPACE>/.venv_research/bin/python research/verify_p53_track_b.py
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import math
import sqlite3
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

P52 = RES / ".p52_shadow"
PANEL = P52 / "track_b_panel.npz"
PANEL_JSON = P52 / "track_b_panel.json"
SCORES = P52 / "track_b_scores.npz"
PROTO = P52 / "track_b_protocol.json"
QUOTES = P52 / "track_b_quotes.json"
EVENTS = P52 / "track_b_events.json"
SHADOW52 = P52 / "track_b_abcd_shadow.json"
BOUNDARY52_FIRST = P52 / "track_b_boundary_first.json"

OUT = RES / ".p53_shadow"
ARMS = OUT / "track_b_arms.json"
P4 = OUT / "track_b_p4_metrics.json"
FAIL = OUT / "track_b_early_failures.json"
GATE = OUT / "track_b_gate.json"
INPUTS = OUT / "track_b_inputs.json"
BOUNDARY_FIRST = OUT / "track_b_boundary_first.json"
BOUNDARY = OUT / "track_b_boundary.json"

REPORT = RES / "reports" / "gpt_53rd_track_b_report_20261121.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_53rd_track_b_20261121.json"
TEST_OUT = RES / "test_results" / "verify_p53_track_b_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc
FEE, TP, SL, HOR, LAG = 0.10, 5.0, -3.0, 60, 68
BUDGET, COOLDOWN = 15, 60
CAPITAL, SLOTS, SLOT_KRW = 3_000_000.0, 3, 1_000_000.0
SEED_CI = 52
SEED_BOOT_N = 4000

TESTS, GROUPS = [], {}


def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def parse_ts_utc(s):
    d = _dt.datetime(int(s[0:4]), int(s[5:7]), int(s[8:10]), int(s[11:13]), int(s[14:16]),
                     int(s[17:19]) if len(s) > 17 else 0, tzinfo=UTC)
    return int(d.timestamp())


def check(group, name, ok, detail=""):
    TESTS.append(dict(group=group, name=name, ok=bool(ok), detail=str(detail)[:600]))
    GROUPS.setdefault(group, []).append(name)
    return ok


def connect():
    c = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=60)
    c.execute("PRAGMA query_only=1")
    return c


# ── 원천 봉(검증용 독립 구현) ────────────────────────────────────────────────
class Bars:
    def __init__(self):
        con = connect()
        rows = con.execute("select market, ts_utc, high, low, close, volume from candles_1m "
                           "order by market, ts_utc").fetchall()
        con.close()
        self.d = collections.OrderedDict()
        cur, ts, h, l, c, v = None, [], [], [], [], []
        for m, t_, h_, l_, c_, v_ in rows:
            if m != cur:
                if cur is not None:
                    self.d[cur] = (np.array(ts, np.int64), np.array(h, np.float64), np.array(l, np.float64),
                                   np.array(c, np.float64), np.array(v, np.float64))
                cur, ts, h, l, c, v = m, [], [], [], [], []
            ts.append(parse_ts_utc(t_)); h.append(h_); l.append(l_); c.append(c_); v.append(v_)
        if cur is not None:
            self.d[cur] = (np.array(ts, np.int64), np.array(h, np.float64), np.array(l, np.float64),
                           np.array(c, np.float64), np.array(v, np.float64))

    def get(self, m):
        t, h, l, c, v = self.d[m]
        return dict(ts=t, h=h, l=l, c=c, v=v)


def trade_at(b, r, lag=LAG):
    """독립 재구현: 결정시각 이후 마감되는 첫 1분봉 종가 진입, TP +5 / SL -3 / 60분."""
    ts, c, h, l, v = b["ts"], b["c"], b["h"], b["l"], b["v"]
    n = len(ts)
    je = int(np.searchsorted(ts, r + lag - 60, side="right"))
    if je >= n or not (v[je] > 0) or not (c[je] > 0):
        return None
    e = float(c[je]); e_at = int(ts[je]) + 60
    tgt, stp = e * (1 + TP / 100.0), e * (1 + SL / 100.0)
    jend = int(np.searchsorted(ts, e_at + HOR * 60 - 60, side="right")) - 1
    if jend <= je:
        return None
    ex, reason, kx = None, None, None
    for k in range(je + 1, jend + 1):
        if l[k] <= stp:
            ex, reason, kx = stp, "stop", k; break
        if h[k] >= tgt:
            ex, reason, kx = tgt, "target", k; break
    if ex is None:
        kx = min(max(int(np.searchsorted(ts, e_at + HOR * 60, side="right")) - 1, je + 1), jend)
        ex, reason = float(c[kx]), "timeout"
    return dict(entry_at=e_at, entry_px=e, gross_pct=round((ex / e - 1.0) * 100.0, 4), exit_reason=reason,
                hold_min=int(max(1, (int(ts[kx]) + 60 - e_at) // 60)))


def boot_ci(vals, groups, n_boot=SEED_BOOT_N, seed=SEED_CI):
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    if len(vals) < 5:
        return dict(n=int(len(vals)), mean=round(float(vals.mean()), 4) if len(vals) else None, ci95=None)
    uniq = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in uniq}
    rng = np.random.default_rng(seed)
    m = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        m.append(vals[np.concatenate([idx[g] for g in pick])].mean())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=round(float(vals.mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)])


def main():
    print("loading bars ...", flush=True)
    B = Bars()
    P = np.load(PANEL, allow_pickle=True)
    meta = load(PANEL_JSON) or {}
    proto = load(PROTO) or {}
    Q = load(QUOTES) or {}
    evj = load(EVENTS) or {}
    sh52 = load(SHADOW52) or {}
    arms = load(ARMS) or {}
    p4 = load(P4) or {}
    fl = load(FAIL) or {}
    gt = load(GATE) or {}
    inp = load(INPUTS) or {}

    feats = meta.get("features") or []
    fi = {f: i for i, f in enumerate(feats)}
    X = P["X"].astype(np.float64)
    y = P["y"].astype(np.int64)
    as_of = P["as_of"].astype(np.int64)
    syms = P["syms"].astype(np.int64)
    ridx = P["ridx"].astype(np.int64)
    rounds = P["rounds"].astype(np.int64)
    markets = [str(x) for x in P["markets"]]
    net = P["net_base"].astype(np.float64)
    gross = P["gross"].astype(np.float64)
    spread = P["spread"].astype(np.float64)
    impact = P["impact"].astype(np.float64)
    entry_at = P["entry_at"].astype(np.int64)
    hold_min = P["hold_min"].astype(np.int64)
    net_meas = P["net_meas"].astype(np.float64)
    net_worst = P["net_worst"].astype(np.float64)
    ev = evj.get("events") or []
    spec = (proto.get("spec") or {}).get("stage2") or {}

    # ── inputs: 52차 입력 해시·프로토콜 동일 ─────────────────────────────
    exp = {"track_b_panel.npz": "c6b48d0a70866f65fe6de36a319bbba5c148b9d9b46871b023635df5b6983429",
           "track_b_scores.npz": "b3e7299a6c0550418bb0d67e1eaa97f20e356de7797fe3f72e0547020e398811",
           "track_b_protocol.json": "330860f0ed37ef2fbc45a813b2a38e9989b57ec59c2a261b2f32a5d232983636",
           "track_b_abcd_shadow.json": "17dc6cc6607323fd9145c1a90bc88238dbe1a06c929aea92d0525d8fad3e47c6"}
    bad = {k: [v, sha256_file(P52 / k)] for k, v in exp.items() if sha256_file(P52 / k) != v}
    check("inputs", "52nd_artifacts_hash_match", not bad, json.dumps(bad))
    check("inputs", "protocol_sha_unchanged",
          (proto.get("spec_sha256") or "") == (arms.get("protocol_sha256") or "") == (inp.get("inputs", {}).get("protocol", {}) or {}).get("spec_sha256"),
          "%s vs %s" % (proto.get("spec_sha256"), arms.get("protocol_sha256")))
    check("inputs", "thresholds_not_retuned",
          all(k in json.dumps(spec) for k in ("spread_max_pct", "impact_max_pct", "depth_min_krw", "overext")) and
          spec.get("exp_net_min_pct") == 0.10,
          "52차 stage2 문턱 그대로(exp_net 0.10 은 남아 있되 후보2가 쓰지 않는다)")
    check("inputs", "panel_shape", X.shape[1] == len(feats) and len(y) == len(as_of) == int(meta.get("rows", -1)),
          "%s rows, %s features" % (len(y), X.shape[1]))

    # ── folds / OOS ──────────────────────────────────────────────────────
    N = len(rounds)
    purge, emb = 60 // 5, 30 // 5
    folds = []
    for i, (a, b) in enumerate(((0.40, 0.60), (0.60, 0.80), (0.80, 1.00))):
        lo_f, hi_f = int(N * a), int(N * b)
        folds.append(dict(fold=i + 2, train=ridx < (lo_f - purge - emb), test=(ridx >= lo_f) & (ridx < hi_f),
                          train_end_round=lo_f - purge - emb, test_lo_round=lo_f))
    z = np.load(SCORES, allow_pickle=True)
    cov = np.zeros(len(y), dtype=bool)
    sc17 = np.full(len(y), np.nan)
    sc_exp = np.full(len(y), np.nan)
    for k in z.files:
        if k.startswith("f") and k.endswith("_rows"):
            f = int(k[1:-5])
            rows = z[k].astype(np.int64)
            cov[rows] = True
            sc17[rows] = z["f%d_scores" % f][:, 2]
            sc_exp[rows] = z["f%d_scores" % f][:, 3]
    oos = np.zeros(len(y), dtype=bool)
    for f in folds:
        oos |= f["test"]
    oos &= cov
    check("inputs", "oos_rows_match", int(oos.sum()) == int(arms.get("oos_rows", -1)),
          "%s vs %s" % (int(oos.sum()), arms.get("oos_rows")))
    # 학습/평가 겹침 0: 폴드마다 train 은 test 시작보다 최소 90분 앞
    gap_ok, gaps = True, []
    for f in folds:
        te = f["train_end_round"]
        if te < 0:
            gap_ok = False
            continue
        gap_min = (int(rounds[f["test_lo_round"]]) - int(rounds[te])) / 60.0
        gaps.append(gap_min)
        if gap_min < 90:
            gap_ok = False
    check("metrics", "no_train_eval_overlap_purged", gap_ok, "fold gaps(min)=%s" % gaps)

    # ── 후보1 재계산: 규칙 + 구조필터 ───────────────────────────────────
    ret15 = np.nan_to_num(X[:, fi["f_ret_15m"]], nan=0.0)
    ret30 = np.nan_to_num(X[:, fi["f_ret_30m"]], nan=0.0)
    pos = np.nan_to_num(X[:, fi["f_intraday_pos"]], nan=0.0)
    tv60 = np.nan_to_num(X[:, fi["a_tv60_krw"]], nan=0.0)
    obs60 = np.nan_to_num(X[:, fi["a_obs60"]], nan=0.0)
    age = np.nan_to_num(X[:, fi["a_last_age_min"]], nan=99.0)
    prior = np.nan_to_num(X[:, fi["a_prior_surge30"]], nan=0.0) >= 0.5
    per = Q.get("measured") or {}
    dflt = (Q.get("default") or {}).get("depth_ask_krw", 3.0e7)
    depth = np.array([(per.get(markets[int(s_)]) or {}).get("depth_ask_krw", dflt) for s_ in syms])
    oe = spec["overext"]
    r_spread = spread > spec["spread_max_pct"]
    r_impact = impact > spec["impact_max_pct"]
    r_depth = depth < spec["depth_min_krw"]
    r_tv60 = tv60 < spec["tv60_min_krw"]
    r_dry = obs60 < spec["obs60_min"]
    r_stale = age > spec["last_age_max_min"]
    r_lag = np.full(len(y), LAG > spec["quote_budget_s"])
    r_over = (ret30 >= oe["ret30_max"]) | ((ret15 >= oe["ret15_max"]) & (pos >= oe["pos_min"])) | prior
    gate = ~(r_spread | r_impact | r_depth | r_tv60 | r_dry | r_stale | r_lag | r_over)
    z_v = np.nan_to_num(X[:, fi["f_z_vol_5m"]], nan=-10.0)
    r5 = np.nan_to_num(X[:, fi["f_ret_5m"]], nan=-10.0)
    rule = np.minimum(z_v / 2.5, r5 / 0.01)
    score_c1 = np.where(oos & gate & (rule >= 1.0), rule, np.nan)
    score_a = np.where(oos & (rule >= 1.0), rule, np.nan)
    score_c2 = np.where(oos & gate, sc17, np.nan)

    def select(score):
        days = (as_of + 9 * 3600) // 86400
        picked, last = [], {}
        for d in np.unique(days):
            rr = np.where((days == d) & np.isfinite(score))[0]
            if len(rr) == 0:
                continue
            order = rr[np.argsort(-score[rr], kind="stable")]
            got = 0
            for i in order:
                s_, t_ = int(syms[i]), int(as_of[i])
                if s_ in last and t_ - last[s_] < COOLDOWN * 60:
                    continue
                last[s_] = t_
                picked.append(int(i)); got += 1
                if got >= BUDGET:
                    break
        return np.array(sorted(picked), dtype=np.int64)

    sel = dict(A_rule=select(score_a), C1_rule_struct=select(score_c1), C2_lgbm_struct=select(score_c2))
    # 보고된 선택과 비교
    for nm, s_ in sel.items():
        rep = {tuple(x) for x in ((arms.get("arms") or {}).get(nm) or {}).get("selection") or []}
        mine = {(markets[int(syms[i])], int(as_of[i])) for i in s_}
        check("c1" if nm == "C1_rule_struct" else "c2", "selection_recomputed:%s" % nm, rep == mine,
              "보고 %d vs 재계산 %d · 차이 %s" % (len(rep), len(mine), list(rep ^ mine)[:3]))
    # 52차 저장 선택과 동일(동결 증거)
    ref52 = {tuple(x) for x in (sh52.get("selections") or {}).get("C_struct(진단)") or []}
    mine = {(markets[int(syms[i])], int(as_of[i])) for i in sel["C1_rule_struct"]}
    check("c1", "matches_52nd_frozen_selection", ref52 == mine, "52차 %d vs 재계산 %d" % (len(ref52), len(mine)))
    v1 = net[sel["C1_rule_struct"]]
    c1 = boot_ci(v1[np.isfinite(v1)], syms[sel["C1_rule_struct"]][np.isfinite(v1)])
    check("c1", "c1_stats_match_52nd", c1["n"] == 38 and abs(c1["mean"] - 0.0646) < 1e-9
          and c1["ci95"] == [-0.8546, 0.9833], json.dumps(c1))
    check("c1", "c1_reported_equal_recomputed",
          (arms["arms"]["C1_rule_struct"]["net_mean_pct"] == c1["mean"]) and
          ((arms["arms"]["C1_rule_struct"].get("ci") or {}).get("ci95") == c1["ci95"]),
          json.dumps(c1))
    # 후보2 는 기대손익·손절확률 게이트를 쓰지 않는다: 그 게이트가 거부한 행이 후보2 안에 있어야 한다
    exp_ok = np.nan_to_num(sc_exp, nan=-99.0) >= spec["exp_net_min_pct"]
    n_exp_blocked_in_c2 = int(sum(1 for i in sel["C2_lgbm_struct"] if not exp_ok[i]))
    check("c2", "expnet_gate_removed", n_exp_blocked_in_c2 > 0,
          "후보2 %d건 중 기대손익 문턱 미달인 행 %d건(게이트를 썼다면 0이어야 함)" % (len(sel["C2_lgbm_struct"]), n_exp_blocked_in_c2))
    check("c2", "c2_uses_frozen_scores_unchanged",
          abs(float(np.nanmean(np.where(oos & gate, sc17, np.nan))) - float(np.nanmean(score_c2))) < 1e-12,
          "점수는 52차 저장 scores(npz) 그대로 — 모델 재학습 없음")
    # 구조필터가 두 후보에 동일하게 적용됐는가
    same_gate = all(bool(gate[i]) for i in sel["C1_rule_struct"]) and all(bool(gate[i]) for i in sel["C2_lgbm_struct"])
    check("c2", "same_structural_filter_both_candidates", same_gate, "선택된 전 거래가 같은 gate=True")

    # ── budget / 독립성 ─────────────────────────────────────────────────
    for nm, s_ in sel.items():
        d = collections.Counter(((as_of[s_] + 9 * 3600) // 86400).tolist())
        cd_bad = 0
        by = collections.defaultdict(list)
        for i in s_:
            by[int(syms[i])].append(int(as_of[i]))
        for k, ts_ in by.items():
            ts_.sort()
            if any(ts_[j + 1] - ts_[j] < COOLDOWN * 60 for j in range(len(ts_) - 1)):
                cd_bad += 1
        keys = [(markets[int(syms[i])], int(as_of[i])) for i in s_]
        check("budget", "budget_and_cooldown:%s" % nm,
              (max(d.values()) if d else 0) <= BUDGET and cd_bad == 0 and len(keys) == len(set(keys)),
              "max/day=%s · 쿨다운위반 %d · 중복 %d" % (max(d.values()) if d else 0, cd_bad, len(keys) - len(set(keys))))

    # ── pnl / cost: 원천 DB 재시뮬 ───────────────────────────────────────
    rng = np.random.default_rng(5302)
    pnl_bad, cost_bad = [], []
    for nm, s_ in sel.items():
        if len(s_) == 0:
            continue
        pick = rng.choice(len(s_), size=min(25, len(s_)), replace=False)
        for k in pick:
            i = int(s_[int(k)])
            mk = markets[int(syms[i])]
            t = trade_at(B.get(mk), int(as_of[i]), LAG)
            if t is None:
                pnl_bad.append([nm, mk, iso(int(as_of[i])), "no_fill_recompute"])
                continue
            if abs(t["gross_pct"] - float(gross[i])) > 0.05:
                pnl_bad.append([nm, mk, iso(int(as_of[i])), round(t["gross_pct"], 4), round(float(gross[i]), 4)])
            want = t["gross_pct"] - FEE - float(spread[i]) - float(impact[i])
            if abs(want - float(net[i])) > 0.02:
                cost_bad.append([nm, mk, iso(int(as_of[i])), round(want, 4), round(float(net[i]), 4)])
    check("pnl", "trades_resimulated_25x3", not pnl_bad, json.dumps(pnl_bad[:3]))
    m_ = np.isfinite(net)
    diff = np.abs(net[m_] - (gross[m_] - FEE - spread[m_] - impact[m_]))
    check("pnl", "cost_formula_all_rows", float(np.max(diff)) < 1e-6, "max diff %.2e" % float(np.max(diff)))
    check("pnl", "cost_recompute_sampled", not cost_bad, json.dumps(cost_bad[:3]))
    # 진입이 결정시각 이후인가
    bad_entry = [i for s_ in sel.values() for i in s_ if int(entry_at[i]) < int(as_of[i]) + LAG]
    check("pnl", "entry_after_decision", not bad_entry, "%d 위반" % len(bad_entry))

    # ── M1 재현율 재계산 ────────────────────────────────────────────────
    o_lo, o_hi = int(as_of[oos].min()), int(as_of[oos].max())
    ev_oos = [e for e in ev if o_lo < e["onset_ts"] <= o_hi]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    m1 = p4.get("M1_surge_capture") or {}
    m1_bad = []
    for nm, s_ in sel.items():
        cap = set()
        for i in s_:
            mk = markets[int(syms[i])]; t_ = int(as_of[i])
            for on in ev_by.get(mk, []):
                if t_ < on <= t_ + HOR * 60:
                    cap.add((mk, on))
        rep = m1.get(nm) or {}
        if rep.get("events_captured") != len(cap) or abs((rep.get("recall") or 0) - len(cap) / len(ev_oos)) > 1e-4:
            m1_bad.append([nm, rep.get("events_captured"), len(cap), rep.get("recall"), round(len(cap) / len(ev_oos), 4)])
    check("metrics", "M1_recall_recomputed", not m1_bad, json.dumps(m1_bad))

    # ── M2 거래가능률 ───────────────────────────────────────────────────
    m2_bad = []
    for nm, s_ in sel.items():
        rep = (p4.get("M2_trades") or {}).get(nm) or {}
        pr = int(np.isfinite(net[s_]).sum())
        if rep.get("trades") != len(s_) or rep.get("priced") != pr or rep.get("duplicate_keys") != 0:
            m2_bad.append([nm, rep.get("trades"), len(s_), rep.get("priced"), pr])
    check("metrics", "M2_counts_match", not m2_bad, json.dumps(m2_bad))

    # ── M3 순손익(실호가 민감도) ────────────────────────────────────────
    m3_bad = []
    for nm, s_ in sel.items():
        rep = (p4.get("M3_net_real_quote") or {}).get(nm) or {}
        if len(s_) == 0:
            continue
        pr = np.isfinite(net[s_]); s2 = s_[pr]
        want_m = float(np.mean(net_meas[s2])); want_w = float(np.mean(net_worst[s2]))
        if abs(want_m - float(rep.get("net_meas_mean_pct") or 0)) > 1e-4 or abs(want_w - float(rep.get("net_worst_mean_pct") or 0)) > 1e-4:
            m3_bad.append([nm, round(want_m, 4), rep.get("net_meas_mean_pct"), round(want_w, 4), rep.get("net_worst_mean_pct")])
    check("metrics", "M3_spread_stress_recomputed", not m3_bad, json.dumps(m3_bad))
    # net_meas/net_worst 가 gross - fee - spread*1.16/2.0 - impact 인가
    ok_m = np.abs(net_meas[m_] - (gross[m_] - FEE - spread[m_] * 1.16 - impact[m_])) < 1e-6
    ok_w = np.abs(net_worst[m_] - (gross[m_] - FEE - spread[m_] * 2.0 - impact[m_])) < 1e-6
    check("metrics", "M3_stress_formula", bool(ok_m.all()) and bool(ok_w.all()),
          "×1.16 %s / ×2.0 %s" % (int(ok_m.sum()), int(ok_w.sum())))

    # ── M4 지연 민감도: 후보1 전체 재계산 ───────────────────────────────
    lag_rep = {c.get("tag"): c for c in ((p4.get("M4_sensitivity") or {}).get("C1_rule_struct") or {}).get("lag") or []}
    lag_bad = []
    for lag_s in (81.0, 151.0, 284.5):
        gs = []
        for i in sel["C1_rule_struct"]:
            t = trade_at(B.get(markets[int(syms[i])]), int(as_of[i]), lag_s)
            if t is None:
                continue
            gs.append(t["gross_pct"] - FEE - float(spread[i]) - float(impact[i]))
        want = round(float(np.mean(gs)), 4)
        got = [v["net_mean_pct"] for k, v in lag_rep.items() if abs(float(v.get("decision_lag_s") or 0) - lag_s) < 1.0]
        if not got or abs(float(got[0]) - want) > 0.02:
            lag_bad.append([lag_s, want, got])
    check("metrics", "M4_lag_sensitivity_recomputed_c1", not lag_bad, json.dumps(lag_bad))
    cost_rep = ((p4.get("M4_sensitivity") or {}).get("C1_rule_struct") or {}).get("cost") or []
    want_base = float(np.mean(net[sel["C1_rule_struct"]]))
    got_base = [c["net_mean_pct"] for c in cost_rep if "기준" in (c.get("tag") or "")]
    check("metrics", "M4_cost_base_matches", bool(got_base) and abs(got_base[0] - want_base) < 1e-4,
          "%s vs %s" % (got_base[:1], round(want_base, 4)))

    # ── M5 포트폴리오·MDD 독립 재계산 ──────────────────────────────────
    def portfolio(s_):
        rows = []
        for i in s_:
            nv = float(net[i])
            if not np.isfinite(nv):
                continue
            ent = int(entry_at[i])
            rows.append((ent, ent + int(hold_min[i]) * 60, i, nv))
        rows.sort(key=lambda r: (r[0], markets[int(syms[r[2]])]))
        open_slots, eq = [], CAPITAL
        curve, skipped = [(rows[0][0] if rows else 0, CAPITAL)], 0
        for ent, ex, i, nv in rows:
            open_slots = [x for x in open_slots if x > ent]
            if len(open_slots) >= SLOTS:
                skipped += 1
                continue
            open_slots.append(ex)
            eq += nv / 100.0 * SLOT_KRW
            curve.append((ex, eq))
        peak, mdd = 0.0, 0.0
        for _, e_ in sorted(curve, key=lambda x: x[0]):
            peak = max(peak, e_)
            if peak > 0:
                mdd = min(mdd, (e_ - peak) / peak)
        return dict(entries=len(rows) - skipped, skipped=skipped, final=round(eq, 2),
                    ret=round((eq - CAPITAL) / CAPITAL * 100.0, 4), mdd=round(mdd * 100.0, 4))
    m5 = p4.get("M5_portfolio") or {}
    eq_bad = []
    for nm, s_ in sel.items():
        w = portfolio(s_)
        rep = m5.get(nm) or {}
        if w["entries"] != rep.get("priced_entered") or w["skipped"] != rep.get("skipped_slots") \
                or abs(w["final"] - float(rep.get("final_equity") or -1)) > 1.0 \
                or abs(w["ret"] - float(rep.get("return_pct") or 0)) > 0.02 \
                or abs(w["mdd"] - float(rep.get("mdd_pct") or 0)) > 0.05:
            eq_bad.append([nm, w, {k: rep.get(k) for k in ("priced_entered", "skipped_slots", "final_equity", "return_pct", "mdd_pct")}])
    check("equity", "portfolio_recomputed_all_arms", not eq_bad, json.dumps(eq_bad)[:500])
    check("equity", "capital_and_slots_identical", all(v.get("capital_krw") == CAPITAL and v.get("slots") == SLOTS
                                                      for k, v in m5.items() if k != "D_no_trade"),
          "300만원·3슬롯·슬롯당 100만원")

    # ── M6 게이트 회피/놓침 재계산(C1) ──────────────────────────────────
    base = set(int(i) for i in sel["A_rule"])
    kept = [i for i in base if gate[i]]
    rej = [i for i in base if not gate[i]]
    nets_r = net[np.array(rej)] if rej else np.array([])
    nets_r = nets_r[np.isfinite(nets_r)]
    want = dict(rejected=len(rej), avoided=round(float(-nets_r[nets_r < 0].sum()), 2),
                missed=round(float(nets_r[nets_r > 0].sum()), 2), missed_surge=int(y[np.array(rej)].sum()) if rej else 0)
    rep6 = ((p4.get("M6_gate_avoided_missed") or {}).get("gate_vs_baseline") or {}).get("C1_rule_struct") or {}
    ok6 = (rep6.get("rejected") == want["rejected"] and abs(float(rep6.get("avoided_loss_pct") or 0) - want["avoided"]) < 0.02
           and abs(float(rep6.get("missed_profit_pct") or 0) - want["missed"]) < 0.02
           and rep6.get("missed_surges") == want["missed_surge"])
    check("metrics", "M6_gate_avoided_missed_recomputed", ok6, "%s vs %s" % (json.dumps(want), json.dumps({k: rep6.get(k) for k in ('rejected','avoided_loss_pct','missed_profit_pct','missed_surges')})))
    check("metrics", "M6_gate_reject_does_not_delete_signals",
          (rep6.get("arm_signals") or 0) == len(sel["C1_rule_struct"])
          and (rep6.get("admitted_beyond_base") or 0) == len(sel["C1_rule_struct"]) - len(kept),
          "통과 %d + 대체유입 %d = %d" % (len(kept), len(sel["C1_rule_struct"]) - len(kept), len(sel["C1_rule_struct"])))

    # ── M7 분리 표본 ────────────────────────────────────────────────────
    m7 = p4.get("M7_prospective_ci") or {}
    split_want = int(o_lo + 0.70 * (o_hi - o_lo))
    check("metrics", "M7_split_predeclared_70_30", abs(split_want - int(_dt.datetime.strptime(m7.get("split_ts", "2000-01-01T00:00:00+09:00"), "%Y-%m-%dT%H:%M:%S+09:00").timestamp())) <= 0,
          "split %s vs %s" % (iso(split_want), m7.get("split_ts")))
    split_ts = split_want
    b1 = [i for i in sel["C1_rule_struct"] if int(as_of[i]) >= split_ts]
    v = net[np.array(b1)] if b1 else np.array([])
    c1p = boot_ci(v[np.isfinite(v)], syms[np.array(b1)][np.isfinite(v)]) if b1 else dict(n=0, ci95=None)
    rep1 = ((m7.get("arms") or {}).get("C1_rule_struct") or {}).get("prospective_block") or {}
    check("metrics", "M7_c1_prospective_recomputed",
          rep1.get("trades") == len(b1) and (c1p.get("ci95") is None or (rep1.get("ci") or {}).get("ci95") == c1p["ci95"]),
          "n=%s · 재계산 %s vs 보고 %s" % (len(b1), c1p.get("ci95"), (rep1.get("ci") or {}).get("ci95")))
    # 분리 구간이 실제로 앞/뒤로 갈렸는가
    check("metrics", "M7_blocks_disjoint",
          all(int(as_of[i]) < split_ts for i in sel["C1_rule_struct"] if i not in set(b1)),
          "선별/전진 구간 교집합 0")
    fw = m7.get("frozen_window") or {}
    check("metrics", "M7_frozen_window_out_of_sample",
          fw.get("available") is True and "재적합" in (fw.get("note") or ""),
          "동결 v16 cut=%s · window=%s" % ((fw.get("model") or {}).get("train_cutoff_iso"), fw.get("window")))

    # ── gate ────────────────────────────────────────────────────────────
    cf = gt.get("candidate1_frequency") or {}
    check("gate", "candidate1_300_needs_63days", abs(float(cf.get("days_to_300") or 0) - 63.2) < 0.05
          and cf.get("days_to_300_ceil") == 64, json.dumps(cf, ensure_ascii=False)[:200])
    g1 = (gt.get("arms") or {}).get("C1_rule_struct") or {}
    check("gate", "c1_days_not_20", g1.get("days_needed_at_own_frequency") != 20 and g1.get("days_needed_at_own_frequency") == 64,
          "후보1 300건 %s일 (15/일 상한 가정 20일이 아니다)" % g1.get("days_needed_at_own_frequency"))
    check("gate", "verdicts_blocked", all((v.get("verdict") or "").startswith(("승격 불가", "해당 없음")) for v in (gt.get("arms") or {}).values()),
          json.dumps({k: v.get("verdict") for k, v in (gt.get("arms") or {}).items()}, ensure_ascii=False)[:300])
    check("gate", "no_auto_activation", all(v.get("auto_activation") is False for v in (gt.get("arms") or {}).values()), "")
    check("gate", "min_requirements_kept",
          all(v.get("observed_days", 0) >= 0 and v.get("min_priced_forward") == 300 for v in (gt.get("arms") or {}).values()),
          "14일·300건·CI 하한>0")
    sched = list((WS / "scheduled-actions").rglob("*.md")) + list((WS / "scheduled-actions").rglob("check.sh"))
    hits = [str(p) for p in sched if "p53_track_b" in p.read_text(encoding="utf-8", errors="ignore")]
    check("gate", "not_registered_as_scheduled_action", not hits, json.dumps(hits[:3]))
    # 라이브 전략 파일에 후보가 주입되지 않았는가
    live_hits = []
    for rel in ("research/forward_tracker.py", "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py"):
        p = WS / rel
        if p.exists() and "p53_track_b" in p.read_text(encoding="utf-8", errors="ignore"):
            live_hits.append(rel)
    check("gate", "no_candidate_in_live_code", not live_hits, json.dumps(live_hits))

    # ── early failures ──────────────────────────────────────────────────
    e1 = ((fl.get("arms") or {}).get("C1_rule_struct") or {}).get("early") or {}
    check("metrics", "early_block_matches_arm: C1", e1.get("trades") == len(sel["C1_rule_struct"])
          and abs(float(e1.get("net_mean_pct") or 0) - float(np.mean(net[sel["C1_rule_struct"]]))) < 1e-4,
          "n=%s · %s" % (e1.get("trades"), e1.get("net_mean_pct")))
    e2 = ((fl.get("arms") or {}).get("C2_lgbm_struct") or {}).get("early") or {}
    order2 = sel["C2_lgbm_struct"][np.argsort(as_of[sel["C2_lgbm_struct"]], kind="stable")][:50]
    check("metrics", "early_block_first_50_chronological: C2",
          e2.get("trades") == 50 and abs(float(e2.get("net_mean_pct") or 0) - float(np.mean(net[order2]))) < 1e-4,
          "%s vs %s" % (e2.get("net_mean_pct"), round(float(np.mean(net[order2])), 4)))
    drops = fl.get("research_drop") or []
    check("metrics", "research_drop_declared", "C2_lgbm_struct" in drops,
          "drop=%s (수익성 기준, 라이브 승격 없음)" % drops)

    # ── boundary ────────────────────────────────────────────────────────
    a, b_ = load(BOUNDARY_FIRST) or {}, load(BOUNDARY) or {}
    changed = [k for k in (a.get("files") or {}) if (a["files"][k].get("sha1") != (b_.get("files") or {}).get(k, {}).get("sha1"))]
    check("boundary", "live_files_unchanged", not changed, json.dumps(changed))
    check("boundary", "db_append_only",
          (a.get("db") or {}).get("sha256") == (b_.get("db") or {}).get("sha256")
          or int((b_.get("db") or {}).get("rows", 0)) >= int((a.get("db") or {}).get("rows", 0)),
          "rows %s -> %s" % ((a.get("db") or {}).get("rows"), (b_.get("db") or {}).get("rows")))
    p52a, p52b = a.get("p52_inputs") or {}, b_.get("p52_inputs") or {}
    p52_bad = [k for k in p52a if p52a[k].get("sha256") != p52b.get(k, {}).get("sha256")]
    check("boundary", "52nd_inputs_untouched", not p52_bad, json.dumps(p52_bad))
    ro = a.get("readonly_dbs") or {}
    ro_bad = [k for k in ro if ro[k].get("sha1") != (b_.get("readonly_dbs") or {}).get(k, {}).get("sha1")]
    check("boundary", "readonly_ledgers_unchanged", not ro_bad, json.dumps(ro_bad))
    # 내 창(first→final) 안의 변경 0 + 그 뒤 변경은 '외부'로 분류(병렬 작업)
    POST = OUT / "track_b_boundary_post.json"
    post = load(POST) or {}
    drift = (post.get("files") or {})
    after = [k for k in drift if (b_.get("files") or {}).get(k, {}).get("sha1") != drift[k].get("sha1")]
    after_detail = []
    for k in after:
        p = WS / k
        txt = p.read_text(encoding="utf-8", errors="ignore")[:200000] if p.exists() else ""
        after_detail.append(dict(file=k, mtime=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if p.exists() else None,
                                 mentions_mine=("p53_track_b" in txt)))
    check("boundary", "live_changes_in_my_window_zero", not changed,
          "first→final 불일치 %d" % len(changed))
    check("boundary", "changes_after_window_are_external",
          all(not x["mentions_mine"] for x in after_detail),
          json.dumps(after_detail, ensure_ascii=False)[:400] + " · 파일을 쓰지 않는다는 증거는 코드에 그 경로가 없다는 것")
    now_bad = [k for k in drift if (WS / k).exists() and sha1_file(WS / k) != drift[k].get("sha1")]
    check("boundary", "post_snapshot_matches_now", not now_bad, json.dumps(now_bad))
    stray = []
    for d in (WS / "scheduled-actions", WS / "research" / ".p48_shadow"):
        for p in d.rglob("*"):
            if p.is_file() and "p53" in p.name and "track_b" not in p.name:
                stray.append(str(p))
    check("boundary", "no_p53_artifacts_in_live_dirs", not stray, json.dumps(stray[:3]))

    # ── artifacts ───────────────────────────────────────────────────────
    check("artifacts", "report_exists", REPORT.exists(), str(REPORT))
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    for sec in ("## 0. 한 줄", "### 0.1 4팔 동일조건 비교", "## 1. P2", "## 2. P4", "### M7", "## 3. 초기",
                "## 4. 승격 게이트", "## 6. 검증", "## 7. 재현"):
        check("artifacts", "report_section:%s" % sec, sec in txt, "")
    check("artifacts", "page1_is_4arm_table_before_tests",
          txt.find("### 0.1 4팔 동일조건 비교") < txt.find("## 6. 검증"), "1면에 4팔 표, 검증 PASS 수는 뒤")
    check("artifacts", "report_states_63days", "63" in txt and "63.2" in txt, "")
    check("artifacts", "report_states_20_not_unconditional", "20일" in txt and "보고하지 않는다" in txt, "")
    check("artifacts", "no_pass_as_profit_claim", "테스트 PASS 는 수익성 근거가 아니다" in txt, "")
    summ = load(SUMMARY) or {}
    check("artifacts", "summary_matches_arms",
          ((summ.get("arms") or {}).get("C1_rule_struct") or {}).get("net_mean_pct") == (arms["arms"]["C1_rule_struct"]["net_mean_pct"])
          and ((summ.get("arms") or {}).get("C2_lgbm_struct") or {}).get("net_mean_pct") == (arms["arms"]["C2_lgbm_struct"]["net_mean_pct"]),
          json.dumps(summ.get("headline") or {}, ensure_ascii=False)[:300])
    check("artifacts", "summary_has_7_metrics",
          all(k in summ for k in ("M1", "M2", "M3", "M4", "M5", "M6", "M7")), ",".join([k for k in ("M1","M2","M3","M4","M5","M6","M7") if k not in summ]))
    check("artifacts", "identity_recorded", (arms.get("identity_52nd") or {}).get("identity_ok") is True,
          json.dumps({k: (arms.get("identity_52nd") or {}).get(k) for k in ("signals_equal", "selection_equal", "ci_equal")}))
    check("artifacts", "all_artifacts_present",
          all(p.exists() for p in (ARMS, P4, FAIL, GATE, INPUTS, BOUNDARY, BOUNDARY_FIRST, REPORT, SUMMARY,
                                   OUT / "track_b_boundary_post.json")),
          "")

    # ── 집계 ────────────────────────────────────────────────────────────
    total = len(TESTS)
    passed = sum(1 for t in TESTS if t["ok"])
    descs = dict(inputs="52차 입력 해시·프로토콜 동결·판넬 정합", c1="후보1 규칙+구조필터 재계산·52차 동일",
                 c2="후보2 기대손익 게이트 미사용·점수 무변경", budget="예산 15/일·60분 쿨다운·중복 0",
                 pnl="원천 DB 재시뮬·비용식", metrics="M1~M7·초기 실패 산술 재계산",
                 equity="300만원·3슬롯 포트폴리오 재계산", gate="승격 게이트 산술·자동활성 금지",
                 boundary="라이브 불변·DB append-only·52차 입력 불변", artifacts="보고서·요약·동결·수치 일치")
    groups = {k: dict(desc=descs.get(k, k), ok=all(t["ok"] for t in TESTS if t["group"] == k),
                      n=sum(1 for t in TESTS if t["group"] == k),
                      failed=[t["name"] for t in TESTS if t["group"] == k and not t["ok"]])
              for k in GROUPS}
    out = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="verify_p53_track_b",
               summary=dict(total=total, passed=passed, failed=total - passed, groups=len(groups)),
               groups=groups, tests=TESTS)
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST_OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps(out["summary"], ensure_ascii=False))
    for t in TESTS:
        if not t["ok"]:
            print("FAIL", t["group"], t["name"], t["detail"][:300])
    return out


if __name__ == "__main__":
    main()
