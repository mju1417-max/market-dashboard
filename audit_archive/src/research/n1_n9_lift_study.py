#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/n1_n9_lift_study.py — 39차 (2) 신규 선행특징 N1~N9 vs 비급등 대조군 실측.

설계(사전 등록)
  · 표본: panel39 5분 판단행(60분 연속 이력·유동/가격 하한 통과) 중 데이터 품질 규칙을 통과한 날.
    케이스 = '사전선행' 행(향후 60분 내 독립 급등 사건 시작, 진행 중 급등창 아님), 대조군 = 나머지.
  · 문턱: DEV(앞 구간)에서만 정한다. 방향은 DEV 케이스/대조군 중앙값 비교, 문턱은 DEV 대조군
    상위 10%(또는 하위 10%). VAL·OOS에는 그 문턱을 그대로 적용한다(재조정 없음).
  · 지표: ① 케이스/대조군 발생률 ② 조건부 급등확률 P(사전선행|F)와 lift + 로그상대위험 95%CI
    ③ 단측 이항 p ④ 사건 시작까지 선행시간 ⑤ 지연 0/5분·왕복비용 차감 순손익(FIFO 일10건·종목30분)
    ⑥ 기존 ZVOL/ACCEL 대비 증분(lift·순손익) ⑦ 반례·실패 사례.
  · 동일 시장·같은 시간대(시각)·같은 유동성 분위에서 5:1 짝지은 대조군(Fisher 정확검정)도 병기.
  · 판정: VAL에서 lift≥1.2 & p<0.05/14(Bonferroni) & 비용후 순손익>0 이면 '다음 세대 후보',
    아니면 '기각'. OOS는 마지막에 한 번 서술(탐색 피드백으로 쓰지 않는다).

출력: research/evaluation_summaries/n1_n9_lift_study_20261121.json
"""
from __future__ import annotations

import collections
import datetime as dt
import json
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc                        # noqa: E402
from market_common import FEATURE_NAMES, binom_sf  # noqa: E402

OUT = RES / "evaluation_summaries" / "n1_n9_lift_study_20261121.json"
KST = dt.timezone(dt.timedelta(hours=9))
FEATS = list(FEATURE_NAMES) + list(pc.NFEAT_NAMES)
N_FAMILY = len(pc.NFEAT_NAMES)
ALPHA_FAM = 0.05 / N_FAMILY
MATCH_RATIO = 5
RNG = 20261121


def log_rr_ci(k: int, n: int, K: int, N: int, z: float = 1.959964):
    """lift = (k/n)/(K/N) 의 로그상대위험 95% CI."""
    if min(k, n, K, N) <= 0 or n <= 0 or N <= 0:
        return (None, None)
    se = np.sqrt(1 / k - 1 / n + 1 / K - 1 / N)
    est = np.log((k / n) / (K / N))
    return (float(np.exp(est - z * se)), float(np.exp(est + z * se)))


def auc_score(x: np.ndarray, y: np.ndarray) -> float | None:
    """AUC = P(x_case > x_control), 순위 기반(동점 0.5)."""
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)
    x = x[np.isfinite(x)]
    y = y[np.isfinite(y)]
    if len(np.unique(y)) < 2 or len(x) < 2 or len(y) < 2:
        return None
    r = np.argsort(np.argsort(np.concatenate([x, y]))) + 1
    rx = r[: len(x)].sum()
    return float((rx - len(x) * (len(x) + 1) / 2) / (len(x) * len(y)))


def trigger(mask_rows: np.ndarray, v: np.ndarray, direction: str, thr: float) -> np.ndarray:
    with np.errstate(invalid="ignore"):
        t = (v >= thr) if direction == "high" else (v <= thr)
    return t & mask_rows & np.isfinite(v)


def matched_rows(P: dict, part: int) -> dict:
    """같은 날·같은 시각대·같은 유동성 분위에서 케이스 1 : 대조군 5 짝짓기."""
    ok = (P["split"] == part) & (~P["censored"])
    case = ok & (P["lab"] == 1)
    ctrl = ok & (P["lab"] == 0)
    liq = P["feats"][:, FEATURE_NAMES.index("log_tv60")].astype(np.float64)
    # 유동성 분위는 DEV 전체에서 고정된 경계로 나눈다(구간별 재계산 금지)
    grid = np.quantile(liq[(P["split"] == 1) & np.isfinite(liq)], [0.2, 0.4, 0.6, 0.8]) \
        if ((P["split"] == 1) & np.isfinite(liq)).any() else np.array([0, 0, 0, 0])
    liq_bin = np.digitize(np.nan_to_num(liq, nan=0.0), grid)
    hour = (P["tod"] // 60).astype(int)
    key_case = collections.defaultdict(list)
    for i in np.where(ctrl)[0]:
        key_case[(str(P["day"][i]), int(hour[i]), int(liq_bin[i]))].append(int(i))
    rng = np.random.default_rng(RNG)
    picks = []
    for i in np.where(case)[0]:
        k = (str(P["day"][i]), int(hour[i]), int(liq_bin[i]))
        pool = key_case.get(k)
        if not pool:
            continue
        m = min(MATCH_RATIO, len(pool))
        picks.append(rng.choice(pool, size=m, replace=False))
    case_mask = np.zeros(len(P["ts"]), bool)
    ctrl_mask = np.zeros(len(P["ts"]), bool)
    case_mask[case] = True
    if picks:
        ctrl_idx = np.unique(np.concatenate(picks))
        ctrl_mask[ctrl_idx] = True
    return dict(case_mask=case_mask, ctrl_mask=ctrl_mask, matched_cases=int(len(picks)),
                n_ctrl=int(ctrl_mask.sum()))


def net_of(P: dict, rows: np.ndarray, net_key: str) -> dict:
    v = P[net_key][rows].astype(np.float64)
    v = v[np.isfinite(v)]
    if len(v) == 0:
        return dict(n=0, mean=None, win=None)
    return dict(n=int(len(v)), mean=round(float(v.mean()), 4), win=round(float((v > 0).mean()), 4))



def hypothesis_rules(P: dict, fd: dict) -> dict:
    """GPT 트랙B 가설 H1·H2·H3 + Pickle 자체 가설 P1. 문턱은 DEV 대조군 분위에서만."""
    dev = (P["split"] == 1) & (~P["censored"])
    ctrl = dev & (P["lab"] == 0)
    q = lambda k, p: float(np.nanquantile(fd[k][ctrl], p))
    absr5 = np.abs(fd["ret5"]) * 100
    q_abs = float(np.nanpercentile(absr5[ctrl], 50))
    return {
        "H1_거래대금선행_가격지연": dict(
            note="거래대금 급증(z_vol 상위20%) + 가격 아직 안 움직임(|ret5| 중앙값 이하)",
            mask=(np.nan_to_num(fd["z_vol"], nan=-9) >= q("z_vol", 0.8)) & (absr5 <= q_abs)),
        "H2_변동성압축_거래활성": dict(
            note="ATR5/ATR60 하위20%(압축) + 5분 거래대금 중앙값 대비 상위20%(활성화)",
            mask=(np.nan_to_num(fd["n1_atr_ratio"], nan=9) <= q("n1_atr_ratio", 0.2))
                 & (np.nan_to_num(fd["vol_ratio"], nan=0) >= q("vol_ratio", 0.8))),
        "H3_매수압력누적_CLV": dict(
            note="CLV=((C-L)-(H-C))/(H-L) 거래대금 가중 15분 누적 상위20%",
            mask=(np.nan_to_num(fd["h3_clv_w15"], nan=-9) >= q("h3_clv_w15", 0.8))),
        "P1_Pickle_얇은호가_스퀴즈": dict(
            note="Pickle 자체 가설: 거래대금 대비 가격반응(N2) 상위20% + 변동성 압축(ATR5/ATR60) 중앙값 이하 "
                 "= 얇은 호가에서 조금의 거래대금으로 가격이 크게 반응하는 상태",
            mask=(np.nan_to_num(fd["n2_price_per_turnover"], nan=-9) >= q("n2_price_per_turnover", 0.8))
                 & (np.nan_to_num(fd["n1_atr_ratio"], nan=9) <= q("n1_atr_ratio", 0.5))),
    }


def eval_hypotheses(P: dict, fd: dict, base_rules: dict, matched: dict) -> dict:
    out = {}
    for name, h in hypothesis_rules(P, fd).items():
        m = h["mask"] & (~P["censored"])
        rec = dict(note=h["note"], trigger_share=round(float(m.mean()), 4), lift={}, ci={}, p={},
                   lead={}, net={}, match={}, incremental={}, coverage={})
        for part, lab in ((1, "dev"), (2, "val"), (3, "oos")):
            pr = (P["split"] == part) & (~P["censored"])
            t = m & pr
            n, K, N = int(t.sum()), int((pr & (P["lab"] == 1)).sum()), int(pr.sum())
            k = int((t & (P["lab"] == 1)).sum())
            rec["lift"][lab] = round((k / n) / (K / N), 3) if n and K and N else None
            rec["ci"][lab] = log_rr_ci(k, n, K, N)
            rec["p"][lab] = float("%.4g" % binom_sf(k, n, K / N)) if n and K and N else None
            rec["coverage"][lab] = dict(flagged_cases=k, cases=K, share=round(k / K, 3) if K else None)
            lead = P["lead_min"][t & (P["lab"] == 1)]
            lead = lead[np.isfinite(lead)]
            rec["lead"][lab] = dict(n=int(len(lead)), median_min=round(float(np.median(lead)), 1) if len(lead) else None)
            sel = pc.select_fifo(t, P)
            v0 = P["net60_d0"][sel].astype(float); v5 = P["net60_d5"][sel].astype(float)
            rec["net"][lab] = dict(trades=int(len(sel)),
                                   d0=round(float(np.nanmean(v0)), 4) if len(sel) else None,
                                   d5=round(float(np.nanmean(v5)), 4) if len(sel) else None,
                                   win=round(float(np.nanmean(v0 > 0)), 4) if len(sel) else None)
            mt = matched[part]
            if mt["n_ctrl"] and mt["matched_cases"]:
                a = int((m & mt["case_mask"]).sum()); b = int(mt["matched_cases"]) - a
                cc = int((m & mt["ctrl_mask"]).sum()); dd = int(mt["n_ctrl"]) - cc
                rec["match"][lab] = dict(case_hits=a, case_n=int(mt["matched_cases"]), ctrl_hits=cc,
                                         ctrl_n=int(mt["n_ctrl"]),
                                         lift=round((a / mt["matched_cases"]) / max(cc / mt["n_ctrl"], 1e-9), 3),
                                         fisher_p=float("%.4g" % pc.fisher_p(a, b, cc, dd)))
        for bname, bm in base_rules.items():
            pr = (P["split"] == 3) & (~P["censored"]) & bm
            t = m & pr
            n, K, N = int(t.sum()), int((pr & (P["lab"] == 1)).sum()), int(pr.sum())
            k = int((t & (P["lab"] == 1)).sum())
            s_all = pc.select_fifo(pr, P); s_f = pc.select_fifo(t, P)
            rec["incremental"][bname] = dict(
                within=n, base_rate=round(K / N, 4) if N else None,
                with_feature_rate=round(k / n, 4) if n else None,
                lift_inside=round((k / n) / (K / N), 3) if n and K and N else None,
                p=float("%.4g" % binom_sf(k, n, K / N)) if n and K and N else None,
                net_base=round(float(np.nanmean(P["net60_d0"][s_all].astype(float))), 4) if len(s_all) else None,
                net_with=round(float(np.nanmean(P["net60_d0"][s_f].astype(float))), 4) if len(s_f) else None)
        rec["verdict_val"] = ("다음 세대 후보"
                              if (rec["lift"]["val"] or 0) >= 1.2 and (rec["p"]["val"] or 1) < 0.05 / 4
                              and (rec["net"]["val"]["d0"] or -9) > 0 else "기각")
        out[name] = rec
    return out

def analyse(market: str) -> dict:
    P = pc.load_or_build(market)
    fd = pc.featdict(P)
    ok = (P["split"] > 0) & (~P["censored"])
    zvol = (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0)
    accel = (fd["ret5"] * 100 >= 2.0) & (fd["ret5"] >= 2.0 * fd["prior15"])
    base_rules = {"ZVOL2.5": zvol, "ACCEL": accel}
    out = dict(market=market, rows=int(ok.sum()),
               cases=int((ok & (P["lab"] == 1)).sum()),
               split_rows={str(k): int((P["split"] == k).sum()) for k in (1, 2, 3)},
               split_cases={str(k): int(((P["split"] == k) & (P["lab"] == 1)).sum()) for k in (1, 2, 3)},
               eligible_days={str(k): sorted({str(d) for d in P["day"][P["split"] == k]}) for k in (1, 2, 3)},
               excluded_days=list(P.get("excluded_days") or []),
               baseline={}, features={}, family_alpha=ALPHA_FAM)

    # 기준선: ZVOL2.5 / ACCEL — 같은 표본·같은 FIFO 선택
    for name, m in base_rules.items():
        row = {}
        for part, lab in ((1, "dev"), (2, "val"), (3, "oos")):
            r = pc.eval_rule(m & ok, P, part)
            c = int((m & ok & (P["split"] == part) & (P["lab"] == 1)).sum())
            n = int((m & ok & (P["split"] == part)).sum())
            K = int((ok & (P["split"] == part) & (P["lab"] == 1)).sum())
            N = int((ok & (P["split"] == part)).sum())
            r["cond_lift"] = round((c / n) / (K / N), 3) if n and N and K else None
            r["cond_ci"] = log_rr_ci(c, n, K, N)
            r[("net_" + lab)] = None
            row[lab] = r
        out["baseline"][name] = row

    # 짝지은 대조군(구간별)
    matched = {k: matched_rows(P, k) for k in (1, 2, 3)}
    out["matched"] = {str(k): dict(cases=v["matched_cases"], controls=v["n_ctrl"])
                      for k, v in matched.items()}

    for name in FEATS:
        v = fd[name]
        dev = ok & (P["split"] == 1)
        dc, dk = dev & (P["lab"] == 1), dev & (P["lab"] == 0)
        if dc.sum() < 30 or dk.sum() < 200 or not np.isfinite(v[dev]).any():
            out["features"][name] = dict(skipped="DEV 표본 부족")
            continue
        direction = "high" if np.nanmedian(v[dc]) >= np.nanmedian(v[dk]) else "low"
        thr = float(np.nanquantile(v[dk], 0.9 if direction == "high" else 0.1))
        rec = dict(direction=direction, threshold=round(thr, 6),
                   dev_median_case=float(np.nanmedian(v[dc])),
                   dev_median_control=float(np.nanmedian(v[dk])),
                   auc={}, rates={}, lift={}, ci={}, p={}, lead={}, net={}, match={},
                   incremental={})
        for part, lab in ((1, "dev"), (2, "val"), (3, "oos")):
            pr = ok & (P["split"] == part)
            t = trigger(pr, v, direction, thr)
            n, K, N = int(t.sum()), int((pr & (P["lab"] == 1)).sum()), int(pr.sum())
            k = int((t & (P["lab"] == 1)).sum())
            base = K / N if N else float("nan")
            rec["rates"][lab] = dict(case=round(k / K, 4) if K else None,
                                     control=round((n - k) / max(N - K, 1), 4))
            rec["lift"][lab] = round((k / n) / base, 3) if n and base else None
            rec["ci"][lab] = log_rr_ci(k, n, K, N)
            rec["p"][lab] = float("%.4g" % binom_sf(k, n, base)) if n and base else None
            rec["auc"][lab] = auc_score(v[pr & (P["lab"] == 1)], v[pr & (P["lab"] == 0)])
            lead = P["lead_min"][t & (P["lab"] == 1)]
            lead = lead[np.isfinite(lead)]
            rec["lead"][lab] = dict(n=int(len(lead)),
                                    median_min=round(float(np.median(lead)), 1) if len(lead) else None,
                                    mean_min=round(float(lead.mean()), 1) if len(lead) else None)
            sel = pc.select_fifo(t & (~P["censored"]), P)
            rec["net"][lab] = dict(trades=int(len(sel)),
                                   d0=net_of(P, sel, "net60_d0"), d5=net_of(P, sel, "net60_d5"))
            mt = matched[part]
            if mt["n_ctrl"]:
                tc = trigger(np.ones(len(P["ts"]), bool), v, direction, thr)
                a = int((tc & mt["case_mask"]).sum())
                b = int(mt["matched_cases"]) - a
                cc = int((tc & mt["ctrl_mask"]).sum())
                dd = int(mt["n_ctrl"]) - cc
                rec["match"][lab] = dict(case_hits=a, case_n=int(mt["matched_cases"]),
                                         ctrl_hits=cc, ctrl_n=int(mt["n_ctrl"]),
                                         lift=round((a / max(mt["matched_cases"], 1)) /
                                                    max(cc / max(mt["n_ctrl"], 1), 1e-9), 3),
                                         fisher_p=float("%.4g" % pc.fisher_p(a, b, cc, dd)))
        # 기존 기준선 대비 증분: ZVOL2.5(또는 ACCEL) 안에서 F가 추가로 가르는가
        for bname, bm in base_rules.items():
            part, lab = 3, "oos"
            pr = ok & (P["split"] == part) & bm
            t = trigger(pr, v, direction, thr)
            n, K, N = int(t.sum()), int((pr & (P["lab"] == 1)).sum()), int(pr.sum())
            k = int((t & (P["lab"] == 1)).sum())
            inc = dict(within=n, base_cases=K, base_rate=round(K / N, 4) if N else None,
                       with_feature_rate=round(k / n, 4) if n else None,
                       lift_inside=round((k / n) / (K / N), 3) if n and K and N else None,
                       p=float("%.4g" % binom_sf(k, n, K / N)) if n and K and N else None)
            # 순손익 증분(같은 FIFO)
            s_all = pc.select_fifo(pr & (~P["censored"]), P)
            s_f = pc.select_fifo(t & (~P["censored"]), P)
            inc["net_base"] = net_of(P, s_all, "net60_d0")
            inc["net_with_feature"] = net_of(P, s_f, "net60_d0")
            rec["incremental"][bname] = inc
        # 참신성: 기존 특징과의 순위상관(DEV)
        try:
            from scipy.stats import spearmanr  # 없으면 생략
            rr = spearmanr(v[dev], fd["z_vol"][dev], nan_policy="omit").statistic
            rec["corr_zvol_spearman"] = round(float(rr), 3)
        except Exception:
            a1 = np.argsort(np.argsort(np.nan_to_num(v[dev])))
            a2 = np.argsort(np.argsort(np.nan_to_num(fd["z_vol"][dev])))
            rec["corr_zvol_spearman"] = round(float(np.corrcoef(a1, a2)[0, 1]), 3)
        val_ok = (rec["lift"]["val"] or 0) >= 1.2 and (rec["p"]["val"] or 1) < ALPHA_FAM \
            and (rec["net"]["val"]["d0"]["mean"] or -9) > 0
        rec["verdict_val"] = "다음 세대 후보" if val_ok else "기각"
        oos_ok = (rec["lift"]["oos"] or 0) >= 1.2 and (rec["p"]["oos"] or 1) < ALPHA_FAM
        rec["oos_confirm"] = bool(oos_ok)
        out["features"][name] = rec

    # GPT 트랙B 가설(H1·H2·H3) + Pickle 가설(P1)
    out["hypotheses"] = eval_hypotheses(P, fd, base_rules, matched)
    # 반례·실패 사례: DEV에서 가장 강한 신규특징 상위 1개
    ranked = sorted([(k, v) for k, v in out["features"].items()
                     if k in pc.NFEAT_NAMES and v.get("lift", {}).get("dev")],
                    key=lambda kv: -(kv[1]["lift"]["dev"] or 0))
    if ranked:
        top = ranked[0][0]
        r = out["features"][top]
        t = trigger(np.ones(len(P["ts"]), bool), fd[top], r["direction"], r["threshold"])
        fp = np.where(t & (P["split"] == 1) & (P["lab"] == 0) & (~P["censored"]))[0][:3]
        miss = np.where((P["lab"] == 1) & (P["split"] == 1) & ~t)[0][:3]
        out["examples"] = dict(
            top_feature=top,
            false_positives=[dict(symbol=str(P["sym_names"][int(P["sym"][i])]),
                                  ts_kst=dt.datetime.fromtimestamp(int(P["ts"][i]), KST).strftime("%m-%d %H:%M"),
                                  value=round(float(fd[top][i]), 4),
                                  net60=float(P["net60_d0"][i]) if np.isfinite(P["net60_d0"][i]) else None)
                             for i in fp],
            misses=[dict(symbol=str(P["sym_names"][int(P["sym"][i])]),
                         ts_kst=dt.datetime.fromtimestamp(int(P["ts"][i]), KST).strftime("%m-%d %H:%M"),
                         value=round(float(fd[top][i]), 4),
                         lead_min=float(P["lead_min"][i])) for i in miss],
            coverage=dict(share_of_cases_flagged=round(float(
                (t & (P["lab"] == 1)).sum() / max((P["lab"] == 1).sum(), 1)), 4)))
    out["base_rates"] = {lab: round(float((ok & (P["split"] == k) & (P["lab"] == 1)).sum() /
                                         max((ok & (P["split"] == k)).sum(), 1)), 4)
                         for k, lab in ((1, "dev"), (2, "val"), (3, "oos"))}
    return out


def main() -> int:
    doc = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               version="n1_n9_lift_study/1.0.0",
               definition=dict(
                   case="실제 상승 개시(직전 15봉 최저가 대비 +2% 첫 돌파)까지 1~15분 남은 판단행",
                   control="그 외 판단행(개시 후 30분 이내 제외, 데이터 품질 통과일)",
                   note="38차식 '전방 60분 +5% 최초 분'은 실제 상승보다 구조적으로 60분 앞서므로 "
                        "선행특징 비교에는 임박(15분) 라벨을 쓴다. 구 정의(lab60)는 사건 데이터셋 검증에 남긴다.",
                   threshold="DEV 대조군 상위/하위 10% (방향도 DEV에서 결정)",
                   lift="(케이스 중 F발생률)/(대조군 중 F발생률) = (k/n)/(K/N)",
                   ci="로그상대위험 95% CI", net="TP+5%/SL-3%/시간청산, 진입 다음봉 종가(지연 0/5분), 왕복비용 차감",
                   selection="일 예산 10건·종목 30분 쿨다운 FIFO"),
               markets={})
    for mk in ("UP", "KR", "US"):
        print("analyse", mk, flush=True)
        doc["markets"][mk] = analyse(mk)
        f = doc["markets"][mk]["features"]
        nb = [(k, v["lift"]["dev"], v["lift"]["val"], v["lift"]["oos"]) for k, v in f.items()
              if k in pc.NFEAT_NAMES and v.get("lift")]
        print(" ", mk, "cases", doc["markets"][mk]["cases"], flush=True)
        for k, a, b, c in sorted(nb, key=lambda x: -(x[1] or 0)):
            print(f"    {k:24s} lift dev {a} val {b} oos {c}", flush=True)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
