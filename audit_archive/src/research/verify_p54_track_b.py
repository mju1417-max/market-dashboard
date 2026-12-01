#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p54_track_b.py — GPT 54차 트랙B 독립 검증(메인 모듈 import 없음)

원천: upbit_1m.db(mode=ro) · .p52_shadow/track_b_panel.npz·bars·events · .p54_shadow/r1_prep.npz·
      r1_req2_patterns.json·r1_req3_model.json · 이 작업 산출물(tb_*.json, frozen_prototypes.json, forward_shadow.db)
검사: 재현(점수·선택·손익) · 계약(예산·쿨다운·동결해시·원장 스키마) · 경계(라이브 무수정·DB append-only)
출력: research/test_results/verify_p54_track_b_20261122.json
"""
from __future__ import annotations

import collections
import datetime as dt
import hashlib
import json
import math
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P52 = RES / ".p52_shadow"
OUT = RES / ".p54_shadow"
KST = dt.timezone(dt.timedelta(hours=9))
TODAY = "20261122"

BASE_FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
                 "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
                 "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
                 "f_market_med60", "f_log_tv_60m"]
DERIVED = ["d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560", "d_comp_ratio", "d_quiet_abs", "d_dv_z", "d_rel60"]
ASOF = ["a_obs60", "a_tv60_krw", "a_last_age_min", "a_ret5max30", "a_prior_surge30"]
FEATURES = BASE_FEATURES + DERIVED + ASOF
FI = {f: i for i, f in enumerate(FEATURES)}
X3N = ["r_ret1", "r_ret3", "r_ret5", "r_ret15", "r_ret30", "r_v5v60", "r_tv5v60", "r_rvol30",
       "r_break_cnt60", "r_max_ret5_30", "r_since_tvspike", "r_since_surge", "r_range15", "r_atr14"]
FEE, TP, SL, HORIZON = 0.10, 5.0, -3.0, 60

R = []


def check(group, desc, cond, detail=None, n=1):
    R.append(dict(group=group, desc=desc, ok=bool(cond), detail=detail, n=int(n)))
    print(("PASS " if cond else "FAIL ") + group + " | " + desc + ("" if detail is None else " | " + str(detail)[:160]))


def load(p, default=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def sha256(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def main():
    panel_path = P52 / "track_b_panel.npz"
    proto = load(P52 / "track_b_protocol.json") or {}
    ev = (load(P52 / "track_b_events.json") or {}).get("events") or []
    prep = load(OUT / "tb_prep.json") or {}
    recv = load(OUT / "tb_item3_recv.json") or {}
    prec = load(OUT / "tb_item4_precursor.json") or {}
    chase = load(OUT / "tb_item5_chasing.json") or {}
    frozen = load(OUT / "frozen_prototypes.json") or {}
    verdict = load(OUT / "tb_item8_verdict.json") or {}
    summ = load(RES / "evaluation_summaries" / "gpt_54th_track_b_strategy_20261122.json") or {}
    bsum = load(OUT / "tb_boundary_summary.json") or {}
    bfirst = load(OUT / "tb_boundary_first.json") or {}
    report = (RES / "reports" / "gpt_54th_track_b_strategy_20261122.md")
    sc = np.load(OUT / "tb_scores.npz")

    z = np.load(panel_path, allow_pickle=True)
    X = z["X"]; y = z["y"]; as_of = z["as_of"].astype(np.int64); syms = z["syms"].astype(np.int64)
    gross = z["gross"].astype(float); net = z["net_base"].astype(float)
    spread = z["spread"].astype(float); impact = z["impact"].astype(float)
    no_fill = z["no_fill"].astype(bool)
    markets = [str(x) for x in z["markets"]]
    z3 = np.load(OUT / "r1_prep.npz", allow_pickle=True)
    X3 = z3["X3"].astype(np.float64)
    r2 = load(OUT / "r1_req2_patterns.json") or {}
    t15 = ((r2.get("per_horizon") or {}).get("15") or {}).get("composite") or {}
    r3 = load(OUT / "r1_req3_model.json") or {}
    events = load(P52 / "track_b_events.json") or {}
    bars = np.load(P52 / "track_b_bars.npz", allow_pickle=True)

    # ── 1. inputs
    check("inputs", "판넬 sha256 이 52차 고정값과 같다", sha256(panel_path) == "c6b48d0a70866f65fe6de36a319bbba5c148b9d9b46871b023635df5b6983429")
    check("inputs", "판넬 행/종목 수", len(X) == 335829 and len(markets) == 302, dict(rows=len(X), markets=len(markets)))
    check("inputs", "전조 파라미터 8개·문턱 기록", len(t15.get("z_params") or []) == 8 and t15.get("threshold"), t15.get("threshold"))
    check("inputs", "추격 모델 파라미터", bool(r3.get("coef")) and bool(r3.get("names")))
    check("inputs", "사건 수 268", len(ev) == 268, len(ev))

    # ── 2. 점수 재계산
    rule_r = np.minimum(np.nan_to_num(X[:, FI["f_z_vol_5m"]], nan=-10.0) / 2.5,
                        np.nan_to_num(X[:, FI["f_ret_5m"]], nan=-10.0) / 0.01)
    Z = np.zeros((len(X), len(t15["z_params"])))
    for t, pr in enumerate(t15["z_params"]):
        j = X3N.index(pr["feature"]) if pr["feature"] in X3N else None
        v = X3[:, j] if j is not None else X[:, FI[pr["feature"]]].astype(np.float64)
        v = np.where(np.isfinite(v), v, float(pr["mu"]))
        Z[:, t] = np.clip(float(pr["sgn"]) * (v - float(pr["mu"])) / max(1e-12, float(pr["sd"])), -4, 4)
    pre_r = Z.mean(axis=1)
    names = r3["names"]
    Xm = np.array([X3[:, X3N.index(n)] for n in names]).T
    Xm = np.where(np.isfinite(Xm), Xm, np.array(r3["med"]))
    zz = (Xm - np.array(r3["mean"])) / np.where(np.abs(np.array(r3["scale"])) > 1e-12, np.array(r3["scale"]), 1.0)
    lo = float(r3["intercept"]) + zz @ np.array([float(r3["coef"][n]) for n in names])
    chase_r = 1.0 / (1.0 + np.exp(-np.clip(lo, -30, 30)))
    check("scores", "규칙 점수 재계산 일치", float(np.nanmax(np.abs(rule_r - sc["rule"]))) < 1e-4,
          float(np.nanmax(np.abs(rule_r - sc["rule"]))))
    check("scores", "전조 복합점수 재계산 일치", float(np.nanmax(np.abs(pre_r - sc["pre"]))) < 1e-4,
          float(np.nanmax(np.abs(pre_r - sc["pre"]))))
    check("scores", "추격 확률 재계산 일치", float(np.nanmax(np.abs(chase_r - sc["chase"]))) < 1e-5,
          float(np.nanmax(np.abs(chase_r - sc["chase"]))))
    check("scores", "전조 플래그 수 일치", int((pre_r >= float(t15["threshold"])).sum()) == int(sc["pre_flag"].sum()),
          int((pre_r >= float(t15["threshold"])).sum()))

    # ── 3. 선택 재계산(예산·쿨다운)
    oos = sc["oos"]; tr = sc["train"]
    rule_sc = np.where(oos & (rule_r >= 1.0), rule_r, np.nan)
    pre_sc = np.where(oos & sc["pre_flag"], pre_r, np.nan)

    def budget(score):
        days = (as_of + 9 * 3600) // 86400
        picked, last = [], {}
        for d in np.unique(days):
            rr = np.where((days == d) & np.isfinite(score))[0]
            order = rr[np.argsort(-score[rr], kind="stable")]
            got = 0
            for i in order:
                s_ = int(syms[i]); t_ = int(as_of[i])
                if s_ in last and t_ - last[s_] < 3600:
                    continue
                last[s_] = t_
                picked.append(int(i)); got += 1
                if got >= 15:
                    break
        return sorted(picked)

    sel_rule = budget(rule_sc)
    sel_pre = budget(pre_sc)
    arms = prec.get("arms") or {}
    got_rule = [tuple(x) for x in (arms.get("A_rule|fast") or {}).get("selection") or []]
    chk_rule = [(markets[int(syms[i])], int(as_of[i])) for i in sel_rule]
    check("selection", "규칙 팔 선택 90건 재현", len(sel_rule) == 90 and [tuple(x) for x in chk_rule] == got_rule,
          dict(recomputed=len(sel_rule), recorded=len(got_rule)))
    check("selection", "단독 전조 선택 120건 재현", len(sel_pre) == 120, len(sel_pre))
    days = (as_of[np.array(sel_pre)] + 9 * 3600) // 86400 if sel_pre else np.array([])
    cnt = collections.Counter(days.tolist())
    check("budget", "하루 15건 초과 없음(전조)", max(cnt.values()) <= 15 if cnt else True, max(cnt.values()) if cnt else 0)
    cd_ok = True
    last = {}
    for i in sorted(sel_pre, key=lambda i: as_of[i]):
        s_ = int(syms[i]); t_ = int(as_of[i])
        if s_ in last and t_ - last[s_] < 3600:
            cd_ok = False
        last[s_] = t_
    check("budget", "종목 60분 쿨다운 준수(전조)", cd_ok)

    # ── 4. 손익 재계산(표본 25건, 패널 gross 와 독립 재시뮬)
    offs = bars["offsets"].astype(np.int64); bts = bars["ts"].astype(np.int64)
    bc = bars["close"].astype(float); bh = bars["high"].astype(float); bl = bars["low"].astype(float)
    bv = bars["vol"].astype(float)

    def sim(s_, decision, lag):
        a, b = int(offs[s_]), int(offs[s_ + 1])
        ts, c, h, l, v = bts[a:b], bc[a:b], bh[a:b], bl[a:b], bv[a:b]
        je = int(np.searchsorted(ts, decision + lag - 60, side="right"))
        if je >= len(ts) or v[je] <= 0:
            return None
        e = float(c[je]); e_at = int(ts[je]) + 60
        jend = int(np.searchsorted(ts, e_at + 3600 - 60, side="right") - 1)
        if jend <= je:
            return None
        tgt, stp = e * (1 + TP / 100), e * (1 + SL / 100)
        seg_l, seg_h = l[je + 1:jend + 1], h[je + 1:jend + 1]
        i_s = int(np.argmax(seg_l <= stp)) if (seg_l <= stp).any() else -1
        i_t = int(np.argmax(seg_h >= tgt)) if (seg_h >= tgt).any() else -1
        if i_s >= 0 and (i_t < 0 or i_s <= i_t):
            ex = stp
        elif i_t >= 0:
            ex = tgt
        else:
            kx = min(max(int(np.searchsorted(ts, e_at + 3600, side="right") - 1), je + 1), jend)
            ex = float(c[kx])
        return (ex / e - 1.0) * 100.0

    rng = np.random.default_rng(54)
    pick = rng.choice(sel_rule, size=min(25, len(sel_rule)), replace=False) if sel_rule else []
    diffs = []
    for i in pick:
        g = sim(int(syms[i]), int(as_of[i]), 68)   # 패널 정의(결정지연 68s)
        if g is None or not np.isfinite(gross[i]):
            continue
        diffs.append(abs(g - float(gross[i])))
    check("pnl", "패널 gross 재현(lag 68s, 표본 25)", len(diffs) >= 10 and max(diffs) < 1e-3,
          dict(n=len(diffs), max_abs_diff=max(diffs) if diffs else None))

    def fin(mk):
        for k in sorted(recv.get("receipt", {}).get("per_market_median_s") or {}):
            if k == mk:
                return recv["receipt"]["per_market_median_s"][k]
        return recv.get("receipt", {}).get("global_median_s") or 263.0

    d2 = []
    for i in pick:
        g = sim(int(syms[i]), int(as_of[i]), 68.0)
        if g is None or not np.isfinite(net[i]):
            continue
        d2.append(abs((g - FEE - spread[i] - impact[i]) - float(net[i])))
    check("pnl", "비용식(net=gross-fee-spread-impact) 재계산", not d2 or max(d2) < 1e-3, max(d2) if d2 else None)

    # ── 5. 항목3 재계산(수신 통계)
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    rows = con.execute("select received_at - (bar_ts+60) from bar_receipts").fetchall()
    con.close()
    med = float(np.median([r[0] for r in rows])) if rows else None
    check("item3", "수신 중앙 재계산 일치", med is not None and abs(med - float(recv.get("receipt", {}).get("global_median_s") or -1)) < 0.6,
          dict(recomputed=med, recorded=recv.get("receipt", {}).get("global_median_s")))
    A = recv.get("arms") or {}
    slow = A.get("rule|slow5") or {}
    fast = A.get("rule|fast") or {}
    check("item3", "빠른수신 > 5분수집(건당)", (fast.get("net_mean_pct") or -9) > (slow.get("net_mean_pct") or -9),
          dict(fast=fast.get("net_mean_pct"), slow=slow.get("net_mean_pct")))
    check("item3", "즉시 vs 빠른수신 동일(진입봉 불변)", abs((A.get("rule|instant") or {}).get("net_mean_pct", 0)
                                                        - (fast.get("net_mean_pct") or 0)) < 1e-9)

    # ── 6. 항목4 재계산
    a_pre = (prec.get("arms") or {}).get("A_pre|fast") or {}
    check("item4", "전조 플래그 하루 부피 재계산", abs(float(prec.get("all_symbol_eval", {}).get("flagged_per_day") or 0)
                                                - float((pre_r[oos] >= float(t15["threshold"])).sum())
                                                / ((int(as_of[oos].max()) - int(as_of[oos].min())) / 86400.0)) < 2.0,
          prec.get("all_symbol_eval", {}).get("flagged_per_day"))
    check("item4", "단독 전조 순손익이 음수(재현)", (a_pre.get("net_mean_pct") or 0) < 0, a_pre.get("net_mean_pct"))
    check("item4", "미거래 로그 존재", int((prec.get("non_traded") or {}).get("A_pre_flagged_pool") or 0) > 0,
          (prec.get("non_traded") or {}).get("A_pre_flagged_pool"))

    # ── 7. 항목5 재계산(같은 점수·문턱 사용, 제거·놓침 산술)
    ch_b = chase.get("bases") or {}
    hard_sel = [tuple(x) for x in ((ch_b.get("rule") or {}).get("arms") or {}).get("hard|fast", {}).get("selection") or []]
    base_sel = [tuple(x) for x in ((ch_b.get("rule") or {}).get("arms") or {}).get("base|fast", {}).get("selection") or []]
    d_h = ((ch_b.get("rule") or {}).get("detail") or {}).get("hard") or {}
    common = len(set(hard_sel) & set(base_sel))
    check("item5", "하드 차단이 선택에서 제거한 수와 기록 일치", (len(base_sel) - common) == int(d_h.get("removed_from_selection") or -1),
          dict(base=len(base_sel), hard=len(hard_sel), removed=len(base_sel) - common, recorded=d_h.get("removed_from_selection")))
    same_th = float(chase.get("chasing_score", {}).get("threshold") or -1) == float(r3.get("th") or -2)
    check("item5", "두 방식이 같은 추격 문턱을 쓴다", same_th, chase.get("chasing_score", {}).get("threshold"))
    check("item5", "하드 차단 후 재현율이 감소", ((chase.get("bases", {}).get("rule", {}).get("arms", {}).get("hard|fast") or {}).get("recall") or 1)
          < ((chase.get("bases", {}).get("rule", {}).get("arms", {}).get("base|fast") or {}).get("recall") or 0))

    # ── 8. 동결·원장
    import hashlib as _h
    proto_rows = frozen.get("prototypes") or []
    check("freeze", "원형 2개 동결", len(proto_rows) == 2, [p.get("id") for p in proto_rows])
    for p in proto_rows:
        body = p.get("param_hashed") or {}
        calc = _h.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
        check("freeze", f"{p.get('id')} 파라미터 해시 재계산", calc == p.get("param_sha256"), calc[:16])
    fin_d = frozen.get("frozen") or {}
    check("freeze", "평가 시작이 동결 이후", fin_d.get("evaluation_start_epoch", 0) > 0
          and int(fin_d["evaluation_start_epoch"]) >= int(dt.datetime.strptime(fin_d["frozen_at"], "%Y-%m-%dT%H:%M:%S+09:00").replace(tzinfo=KST).timestamp()))
    db = OUT / "forward_shadow.db"
    check("freeze", "원장 DB 존재", db.exists())
    con = sqlite3.connect(str(db))
    tabs = {r[0] for r in con.execute("select name from sqlite_master where type='table'")}
    need = {"prototypes", "signals", "quote_obs", "quote_pnl", "gate_state", "runs"}
    check("ledger", "스키마 테이블 6개", need <= tabs, sorted(need - tabs))
    dup = con.execute("select count(*) from (select proto_id, market, signal_at, count(*) c from signals "
                      "group by 1,2,3 having c>1)").fetchone()[0]
    check("ledger", "신호 중복 0", dup == 0, dup)
    bad_phase = con.execute("select count(*) from signals where phase='forward' and signal_at < ?",
                            (int(fin_d.get("evaluation_start_epoch") or 0),)).fetchone()[0]
    check("ledger", "평가 시작 이전 신호가 forward 로 세어지지 않는다", bad_phase == 0, bad_phase)
    bad_q = con.execute("select count(*) from quote_pnl where both_sides_observed=1 and (entry_buy_vwap is null or exit_sell_vwap is null)").fetchone()[0]
    check("ledger", "both_sides 는 양쪽 VWAP 이 있을 때만", bad_q == 0, bad_q)
    qv = con.execute("select count(*) from quote_pnl where both_sides_observed=1").fetchone()[0]
    check("ledger", "양쪽 호가 관측 거래 수가 기록과 일치", qv == int((frozen.get("forward_init") or {}).get("counted_quote_verified_trades") or 0), qv)
    gf = con.execute("select forward_signals, quote_verified_trades, promotion_ok from gate_state order by id desc limit 1").fetchone()
    check("ledger", "승격 게이트 미달 표기", gf is not None and int(gf[2]) == 0, gf)
    con.close()

    # ── 9. 항목8 재계산(판정)
    v = verdict.get("verdict") or {}
    check("verdict", "최선 결합 CI 하한 ≤ 0 (엣지 없음 판정)", ((v.get("best_combined") or {}).get("ci95") or [1])[0] <= 0,
          (v.get("best_combined") or {}).get("ci95"))
    check("verdict", "무거래 0% 대비 열위", (v.get("best_combined") or {}).get("net_mean_pct", 0) < 0)
    check("verdict", "차기 가설 5개", len(verdict.get("next_hypotheses") or []) == 5, len(verdict.get("next_hypotheses") or []))

    # ── 10. 경계
    changed = bsum.get("changed_files") or []
    check("boundary", "라이브 16파일 sha1 불변", bsum.get("ok") is True and not changed, changed)
    check("boundary", "upbit_1m.db append-only", bsum.get("db_append_only") is True, bsum.get("db_rows"))
    check("boundary", "52차·R1 입력 불변", not (bsum.get("p52_inputs_changed") or []) and not (bsum.get("r1_inputs_changed") or []))

    def sha1(p):
        h = hashlib.sha1()
        with open(p, "rb") as f:
            for c in iter(lambda: f.read(1 << 20), b""):
                h.update(c)
        return h.hexdigest()

    same_now = all(sha1(WS / k) == val.get("sha1") for k, val in (bfirst.get("files") or {}).items() if (WS / k).exists())
    check("boundary", "지금 이 순간 라이브 파일이 시작 스냅샷과 동일", same_now)

    # ── 11. 산출물
    check("artifacts", "보고서 존재", report.exists(), str(report))
    txt = report.read_text(encoding="utf-8") if report.exists() else ""
    for key in ("빠른 수신", "전조 302", "추격", "동결", "판정", "승격"):
        check("artifacts", f"보고서에 '{key}' 포함", key in txt)
    check("artifacts", "요약 JSON 항목 3~8 포함",
          all(k in summ for k in ("item3_fast_vs_slow", "item4_precursor", "item5_chasing", "item6_7_freeze", "item8_verdict")))
    check("artifacts", "요약의 전조 부피가 산출물과 일치",
          float((summ.get("item4_precursor") or {}).get("all_symbol_eval", {}).get("flagged_per_day") or -1)
          == float(prec.get("all_symbol_eval", {}).get("flagged_per_day") or -2))
    check("artifacts", "승격 없음 표기",
          (summ.get("item6_7_freeze") or {}).get("forward_init", {}).get("promotion_ok") is False)

    passed = sum(1 for r in R if r["ok"])
    out = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"), task="p54_track_b",
               total=len(R), passed=passed, failed=len(R) - passed, all_pass=passed == len(R),
               groups=[dict(group=g, desc=", ".join(r["desc"] for r in R if r["group"] == g),
                            ok=all(r["ok"] for r in R if r["group"] == g),
                            n=sum(1 for r in R if r["group"] == g)) for g in dict.fromkeys(r["group"] for r in R)],
               checks=R)
    p = RES / "test_results" / f"verify_p54_track_b_{TODAY}.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    json.dump(out, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: out[k] for k in ("total", "passed", "failed", "all_pass")}, ensure_ascii=False))
    print("saved", p)
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
