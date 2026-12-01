#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/horizon_lab.py — 30차 P1-F: 3시장 × H=30/60/120 독립 연구.

무엇을 하나
  · 150종목 컷오프 고정 유니버스(`research_universe.py`)로 세 시장을 다시 평가한다.
  · 지평 H=30/60/120분을 **각각 독립으로** 만든다: 미래 가격(H봉 고가·종가), 세션 경계(censored),
    중복 사건 purge(같은 종목 라벨 창이 겹치는 표본 제거)를 지평마다 따로 적용한다.
  · 675가설(2~3조건) 격자는 지평마다 DEV에서만 문턱을 정하고, Bonferroni α = 0.05/675 = 7.4e-5 를
    그대로 쓴다(FDR(BH) 완화는 지시대로 쓰지 않는다).
  · 기준선(무작위=사건률, ACCEL, ZVOL2.5)과 **신규 선행 가설군**(사전 등록)을 같은 표본에서 비교한다.
    신규 가설군은 `EXPLORATORY` 로 표기하고 자기 가족 크기(Bonferroni 분모)로만 판정한다.

경계
  · 운영 DB는 `mode=ro`/`query_only` 로만 읽는다. 쓰기는 --out 파일 하나.
  · 컷오프 이후 봉은 읽지 않는다(유니버스·특징·라벨 모두 컷오프 이전).
  · 실거래·승격 없음. 결과는 연구 기록이다.

사용
  python3 research/horizon_lab.py --market KR --horizons 30,60,120 --out research/reports/horizon_KR.json
  python3 research/horizon_lab.py --market UP --horizons 60 --symbols 40 --quick
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import online_evaluator as OE                      # noqa: E402
from market_common import (FEATURE_NAMES, FEE, HORIZON, SessionCalendar,  # noqa: E402
                           HypothesisGenerator, binom_sf, code_hash)
from market_adapters import ADAPTERS                # noqa: E402
import research_universe as RU                      # noqa: E402

TP, SL = 0.05, 0.03
BUDGET_PER_DAY, COOLDOWN_SEC = 10, 1800
GRID_TESTS = 675                                    # 2~3조건 격자(29차와 동일)
ALPHA_GRID = 0.05 / GRID_TESTS                      # 7.407e-5
# 표본이 작으면 기저율이 0 에 가까워 p 가 기계적으로 작아진다(미국 +5% 사건 27건).
# 29차 게이트와 같은 방향의 하한을 둔다: 라벨 50건·TP 3건·리프트 1.15·비용후 플러스.
GRID_GATE = dict(min_lab=50, min_tp=3, min_lift=1.15, min_net=0.0)
LAB_VERSION = "horizon_lab/1.0.0"
KST = dt.timezone(dt.timedelta(hours=9))


# ───────────────────────────────────────────────── 표본 만들기
def _session_end_index(ts: np.ndarray, sess: np.ndarray, day: np.ndarray,
                       max_gap: int) -> np.ndarray:
    """각 인덱스의 세션 블록 종료(다음 인덱스 경계). 라벨이 세션·날짜를 넘지 않게 한다."""
    n = len(ts)
    end = np.full(n, n, dtype=np.int64)
    brk = np.where((np.diff(ts) > max_gap) | (sess[1:] != sess[:-1]) | (day[1:] != day[:-1]))[0]
    starts = np.concatenate([[0], brk + 1])
    ends = np.concatenate([brk + 1, [n]])          # ends[k] = 블록의 배타 끝
    for s, e in zip(starts, ends):
        end[s:e] = e
    return end


def _label_h(c, h, l, idx, block_end, H):
    """지평 H분 라벨. idx는 1분봉 인덱스(신호봉), 라벨은 idx+1..idx+H."""
    n = len(idx)
    lab = np.full(n, -1, np.int8)
    fmax = np.full(n, np.nan)
    fend = np.full(n, np.nan)
    ent = np.full(n, np.nan)
    off = np.full(n, -1, np.int32)
    net = np.full(n, np.nan)
    code = np.full(n, "", dtype=object)
    for k in range(n):
        i = int(idx[k])
        be = int(block_end[k])
        if i + H >= be:                            # 세션 종료 전에 지평이 끝나지 않는다
            continue
        base = c[i]
        ent[k] = c[i + 1]
        hi = h[i + 1:i + H + 1]
        lo = l[i + 1:i + H + 1]
        fmax[k] = float(hi.max()) / base - 1.0
        fend[k] = float(c[i + H]) / base - 1.0
        lab[k] = 1 if float(hi.max()) >= base * (1 + TP) else 0
        if lab[k] == 1:
            off[k] = int(np.argmax(hi >= base * (1 + TP))) + 1
        # 체결 시뮬(다음 봉 종가 진입, 같은 지평 H 안에서 +5%/-3%/시간청산)
        e = ent[k]
        hit_tp = hi >= e * (1 + TP)
        hit_sl = lo <= e * (1 - SL)
        it = int(np.argmax(hit_tp)) if hit_tp.any() else 10 ** 6
        isl = int(np.argmax(hit_sl)) if hit_sl.any() else 10 ** 6
        if it < isl:
            code[k], net[k] = "tp", TP * 100
        elif isl < it or (hit_tp.any() and hit_sl.any()):
            code[k], net[k] = ("sl", -SL * 100)
        else:
            code[k] = "time"
            net[k] = (float(c[i + H]) / e - 1.0) * 100
    return dict(lab=lab, fmax=fmax, fend=fend, ent=ent, event_off=off, net=net, code=code)


def build_panel(market: str, symbols: list[str], n_days: int = 10, horizon: int = 60,
                max_symbols: int | None = None, since_epoch: int | None = None,
                until_epoch: int | None = None, days: list[str] | None = None) -> dict:
    adapter = ADAPTERS[market]()
    days = list(days or adapter.trading_days(n_days))
    syms = symbols[:max_symbols] if max_symbols else symbols
    t0 = time.time()
    bars = adapter.load_bars(syms, days)
    cal = SessionCalendar(market)
    sess_keep = "24h" if market == "UP" else "reg"
    max_gap = 120 if market == "UP" else 180
    cols = {k: [] for k in ("ts", "sym", "price", "day", "sess", "ent", "lab", "fmax",
                            "fend", "event_off", "net", "code", "block_end")}
    feats = []
    names = []
    for sym, a in bars.items():
        ts, o, h, l, c, v, tv = a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"]
        if len(ts) < 61 + horizon:
            continue
        sess = cal.session_of(ts)
        day = cal.day_key(ts)
        block_end = _session_end_index(ts, sess, day, max_gap)
        grid = np.arange(len(ts))
        mask = (grid >= 60) & (ts % 300 == 0) & (ts % 60 == 0)
        if sess_keep == "reg":
            mask &= (sess == "reg")
        else:
            mask &= (sess == sess_keep)
        if since_epoch:
            mask &= (ts >= int(since_epoch))
        if until_epoch:                       # 31차 P0-1: 실험 프레임(데이터 cutoff) 고정
            mask &= (ts <= int(until_epoch))
        idx = grid[mask]
        if len(idx) == 0:
            continue
        F, _W = OE.compute_feats(market, ts, o, h, l, c, v, tv, idx)
        L = _label_h(c, h, l, idx, block_end[idx], horizon)
        k = len(idx)
        cols["ts"].append(ts[idx].astype(np.int64))
        cols["sym"].append(np.full(k, len(names), np.int32))
        cols["price"].append(c[idx].astype(np.float64))
        cols["day"].append(day[idx].astype(object))
        cols["sess"].append(sess[idx].astype(object))
        for key in ("ent", "lab", "fmax", "fend", "event_off", "net", "code"):
            cols[key].append(L[key])
        cols["block_end"].append(block_end[idx].astype(np.int64))
        feats.append(F.astype(np.float32))
        names.append(sym)
    if not names:
        raise RuntimeError(f"{market}: 표본 없음")
    P = {k: np.concatenate(v) for k, v in cols.items()}
    P["feats"] = np.concatenate(feats)
    P["sym_names"] = names
    # 시장(또는 보드) 대비 상대강도: 같은 날·같은 분의 중앙값을 뺀 60분 수익률
    i60 = FEATURE_NAMES.index("ret60")
    i5 = FEATURE_NAMES.index("ret5")
    rel = ADAPTERS[market]().relative_strength(P["ts"], P["sym"], names,
                                              P["feats"][:, i5].astype(np.float64),
                                              P["feats"][:, i60].astype(np.float64), P["day"])
    P["ret60_rel"] = np.asarray(rel, dtype=np.float64)
    P["market"] = market
    P["horizon"] = horizon
    P["days"] = days
    P["load_s"] = round(time.time() - t0, 2)
    P["n_symbols"] = len(names)
    return P


def featdict(P, market: str) -> dict:
    d = {name: P["feats"][:, i].astype(np.float64) for i, name in enumerate(FEATURE_NAMES)}
    d["ret60_btc"] = P["ret60_rel"] if market == "UP" else np.full(len(P["ts"]), np.nan)
    d["ret60_rel"] = P["ret60_rel"]
    return d


def purge_overlaps(P, H: int) -> np.ndarray:
    """같은 종목에서 라벨 창이 겹치는 표본을 시간순으로 하나만 남긴다."""
    keep = np.zeros(len(P["ts"]), bool)
    order = np.lexsort((P["ts"], P["sym"]))
    last = {}
    for k in order:
        s = int(P["sym"][k])
        t = int(P["ts"][k])
        if t >= last.get(s, -10 ** 12) + H * 60:
            keep[k] = True
            last[s] = t
    return keep


# ───────────────────────────────────────────────── 선택·측정
def select_fifo(rows_mask: np.ndarray, P, budget: int = BUDGET_PER_DAY,
                cd: int = COOLDOWN_SEC) -> np.ndarray:
    """시각 오름차순으로 종목 30분 쿨다운 + 일별 예산 FIFO. 마스크 인덱스를 돌려준다."""
    idx = np.where(rows_mask)[0]
    if len(idx) == 0:
        return idx
    order = idx[np.argsort(P["ts"][idx], kind="stable")]
    last_sym, used, cur, out = {}, 0, None, []
    for i in order:
        d = str(P["day"][i])
        if d != cur:
            cur, used = d, 0
        s = int(P["sym"][i])
        t = int(P["ts"][i])
        if t - last_sym.get(s, -10 ** 12) < cd:
            continue
        if used >= budget:
            continue
        last_sym[s] = t
        used += 1
        out.append(int(i))
    return np.array(out, dtype=np.int64)


def metrics(sel: np.ndarray, P, period: np.ndarray, fee: float) -> dict:
    if len(sel) == 0:
        return dict(n=0, n_lab=0, tp=0, fp=0, precision=None, base_rate=None, p=None,
                    net_mean=None, win=None, tp_rate=None, n_events=0)
    lab = P["lab"][sel]
    ok = lab >= 0
    n_lab = int(ok.sum())
    tp = int((lab == 1).sum())
    fp = int((lab == 0).sum())
    net = P["net"][sel][ok]
    net = net[np.isfinite(net)]
    pm = period & (P["lab"] >= 0)
    base = float((P["lab"][pm] == 1).mean()) if pm.any() else float("nan")
    prec = tp / n_lab if n_lab else None
    p = binom_sf(tp, n_lab, base) if n_lab and np.isfinite(base) and base > 0 else None
    return dict(n=int(len(sel)), n_lab=n_lab, tp=tp, fp=fp,
                precision=(round(prec, 4) if prec is not None else None),
                base_rate=(round(base, 4) if np.isfinite(base) else None),
                lift=(round(prec / base, 3) if prec is not None and np.isfinite(base) and base > 0 else None),
                p=(p if p is None else float("%.4g" % p)),
                net_mean=(round(float(net.mean()) - fee * 100, 4) if len(net) else None),
                win=(round(float((net - fee * 100 > 0).mean()), 4) if len(net) else None),
                tp_rate=(round(float((P["code"][sel] == "tp").mean()), 4) if len(sel) else None),
                n_events=int((P["lab"][pm] == 1).sum()))


def _fmt_cond(conds) -> str:
    sym = {"<=": "≤", ">=": "≥"}
    return " & ".join(f"{f}{sym[o]}{v:.6g}" for f, o, v in conds)


def evaluate_grid(P, H: int, market: str, split: dict, freeze_out: Path | None = None,
                  freeze_mode: str = "in_run") -> dict:
    """675 격자 — 31차 P0-2 수정: **DEV 동결 → VAL 게이트 → HOLD 는 VAL 통과 후보만**.

    기존 결함(30차 P1): `passed_val` 과 `passed_hold` 를 각각 독립 조건으로 세어
    VAL 에서 탈락한 후보가 HOLD 결과로 살아났다(UP H=30: passed_val=0 · passed_hold=3).
    이 함수는
      ① DEV 에서만 후보를 만들고, 그 목록을 **평가 전에** 동결(freeze)한다(조건·비용·평가방법·ID 해시).
      ② VAL 은 동결 목록만 평가하고, VAL 게이트(p<0.05 & 비용후 순손익>0)를 통과한 ID 만 HOLD 로 넘긴다.
      ③ HOLD 평가 집합이 VAL 통과 집합의 부분집합인지 assert 로 검사한다.
    """
    fee = FEE[market]
    fd = featdict(P, market)
    dev = split["dev"]
    gen = HypothesisGenerator(market)
    dev_fd = {k: v[dev] for k, v in fd.items()}
    hypos = gen.propose(dev_fd)
    tested = too_few = passed = pre_gate = 0
    out = []
    base_dev = float((P["lab"][dev & (P["lab"] >= 0)] == 1).mean())
    for hyp in hypos:
        tested += 1
        m = HypothesisGenerator.mask(hyp, fd, len(P["ts"]))
        sel = select_fifo(m & dev & (P["lab"] >= 0), P)
        if len(sel) < 30:
            too_few += 1
            continue
        met = metrics(sel, P, dev, fee)
        if met["p"] is None or met["p"] >= ALPHA_GRID:
            continue
        pre_gate += 1
        if (met["n_lab"] < GRID_GATE["min_lab"] or met["tp"] < GRID_GATE["min_tp"]
                or (met["lift"] or 0) < GRID_GATE["min_lift"]
                or (met["net_mean"] or -9) <= GRID_GATE["min_net"]):
            continue
        passed += 1
        out.append(dict(id=hyp["id"], cond=_fmt_cond(hyp["conditions"]),
                        conditions=hyp["conditions"], dev=met))
    out.sort(key=lambda r: (r["dev"]["p"] if r["dev"]["p"] is not None else 1))

    # ── ① 동결(freeze): HOLD 를 보기 전에 후보·조건·비용·평가방법을 고정한다.
    frozen = dict(version="freeze/1.0.0", market=market, horizon=H, cost=dict(fee_roundtrip=FEE[market]),
                  tp=TP, sl=SL, hold_bars=BUDGET_PER_DAY, cooldown_sec=COOLDOWN_SEC,
                  selection="monthly FIFO(일 10건·종목 30분 쿨다운)", alpha_grid=ALPHA_GRID,
                  gate=dict(GRID_GATE), metric=fee,
                  val_rule="p<0.05 and net_mean>0",
                  candidates=[dict(id=r["id"], conditions=r["conditions"], cond=r["cond"],
                                   dev=dict(n_lab=r["dev"]["n_lab"], tp=r["dev"]["tp"],
                                            p=r["dev"]["p"], net_mean=r["dev"]["net_mean"]))
                              for r in out],
                  dev_days=split["dev_days"], val_days=split["val_days"], hold_days=split["hold_days"])
    frozen["frozen_at"] = dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
    frozen["freeze_hash"] = __import__("hashlib").sha256(
        json.dumps(frozen, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]
    if freeze_out is not None:
        freeze_out.parent.mkdir(parents=True, exist_ok=True)
        freeze_out.write_text(json.dumps(frozen, ensure_ascii=False, indent=1, default=str), encoding="utf-8")

    # ── ② VAL: 동결 목록만. ③ HOLD: VAL 통과만.
    val_pass_ids, hold_evaluated, hold_skipped, val_p05_ids = [], [], [], []
    for rec in out:
        s_val = select_fifo(HypothesisGenerator.mask(dict(id=rec["id"], conditions=rec["conditions"]),
                                                     fd, len(P["ts"])) & split["val"] & (P["lab"] >= 0), P)
        rec["val"] = metrics(s_val, P, split["val"], fee)
        val_ok = (rec["val"]["p"] is not None and rec["val"]["p"] < 0.05
                  and (rec["val"]["net_mean"] or -9) > 0)
        rec["val_pass"] = bool(val_ok)
        rec["val_p05_only"] = bool(rec["val"]["p"] is not None and rec["val"]["p"] < 0.05)
        if rec["val_p05_only"]:
            val_p05_ids.append(rec["id"])
        if not val_ok:
            rec["hold_status"] = "skipped_val_failed"
            hold_skipped.append(rec["id"])
            continue
        val_pass_ids.append(rec["id"])
        m = HypothesisGenerator.mask(dict(id=rec["id"], conditions=rec["conditions"]), fd, len(P["ts"]))
        s_hold = select_fifo(m & split["hold"] & (P["lab"] >= 0), P)
        rec["hold"] = metrics(s_hold, P, split["hold"], fee)
        rec["hold_status"] = "evaluated_after_val_pass"
        hold_evaluated.append(rec["id"])
    # 명시적 가드: VAL 에서 탈락한 후보는 HOLD 평가 집합에 있을 수 없다.
    assert set(hold_evaluated) <= set(val_pass_ids), "HOLD evaluated a candidate that failed VAL"
    passed_hold = int(sum(1 for r in out if r.get("hold") and r["hold"]["p"] is not None
                          and r["hold"]["p"] < 0.05 and (r["hold"].get("net_mean") or -1) > 0))
    return dict(tested=tested, too_few=too_few, passed_dev=passed, passed_pre_gate=pre_gate,
                gate=GRID_GATE, base_dev_rate=round(base_dev, 4),
                alpha=ALPHA_GRID, family=GRID_TESTS,
                passed_val=len(val_pass_ids), passed_hold=passed_hold,
                freeze=dict(hash=frozen["freeze_hash"], frozen_at=frozen["frozen_at"],
                            n_candidates=len(frozen["candidates"]), mode=freeze_mode,
                            val_rule=frozen["val_rule"], cost=frozen["cost"]),
                val_pass_ids=val_pass_ids, hold_evaluated_ids=hold_evaluated,
                hold_skipped_val_failed_ids=hold_skipped,
                val_p05_ids=val_p05_ids,
                candidates=[dict(id=r["id"], cond=r["cond"], conditions=r["conditions"],
                                 dev=dict(n_lab=r["dev"]["n_lab"], tp=r["dev"]["tp"],
                                          precision=r["dev"]["precision"], p=r["dev"]["p"],
                                          net_mean=r["dev"]["net_mean"]),
                                 val=dict(n_lab=r["val"]["n_lab"], tp=r["val"]["tp"],
                                          precision=r["val"]["precision"], p=r["val"]["p"],
                                          net_mean=r["val"]["net_mean"]),
                                 val_pass=r.get("val_pass"), val_p05_only=r.get("val_p05_only"),
                                 hold=(dict(n_lab=r["hold"]["n_lab"], tp=r["hold"]["tp"],
                                            precision=r["hold"]["precision"], p=r["hold"]["p"],
                                            net_mean=r["hold"]["net_mean"]) if r.get("hold") else None),
                                 hold_status=r.get("hold_status"))
                            for r in out],
                top=out[:8])


def _q(v: np.ndarray, q: float):
    v = v[np.isfinite(v)]
    return float(np.quantile(v, q)) if len(v) >= 50 else None


def baseline_rules(P, H, market: str, split: dict) -> dict:
    """기존 기준선(ACCEL·ZVOL2.5) + 무작위(사건률). 지평 H로 같은 방식 측정."""
    fee = FEE[market]
    fd = featdict(P, market)
    # 특징은 비율(0.02 = +2%)이다 — 기준선 정의는 퍼센트로 비교한다.
    rules = {
        "ACCEL": (fd["ret5"] * 100 >= 2.0) & (fd["ret5"] >= 2.0 * fd["prior15"]),
        "ZVOL2.5": (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0),
    }
    out = {}
    for name, m in rules.items():
        row = {}
        for part in ("dev", "val", "hold"):
            sel = select_fifo(m & split[part] & (P["lab"] >= 0), P)
            row[part] = metrics(sel, P, split[part], fee)
        out[name] = row
    return out


def night_gap_feature(P) -> np.ndarray:
    """종목·세션일의 시가 갭(그날 첫 봉 시가 ÷ 직전 세션 마지막 종가 − 1). 09:00에 관측 가능."""
    n = len(P["ts"])
    gap_by = {}
    order = np.lexsort((P["ts"], P["sym"]))
    prev = {}
    for k in order:
        s = int(P["sym"][k])
        d = str(P["day"][k])
        st = prev.get(s)
        if st is None or st[0] != d:
            if st is not None and st[1] > 0:
                gap_by[(s, d)] = float(P["price"][k]) / st[1] - 1.0
            else:
                gap_by[(s, d)] = 0.0
        prev[s] = (d, float(P["price"][k]))          # 세션 마지막 관측가로 계속 갱신
    out = np.zeros(n, dtype=np.float64)
    for k in range(n):
        out[k] = gap_by.get((int(P["sym"][k]), str(P["day"][k])), 0.0)
    return out


def supply_feature(P) -> tuple[np.ndarray, dict]:
    """KRX 외인 5일 순매수 강도(f5). 공표 시각(first_available_at) 이후에만 특징으로 쓴다.

    P0-A 에서 과거 행은 '다음 거래일 09:00' 으로 보수 해석했다. 여기서도 같은 규칙을 쓴다:
    D일 수급은 D+1 09:00 KST 이후에만 그날 이후 행에서 쓸 수 있다.
    """
    p = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_s16_data.db"
    n = len(P["ts"])
    f5 = np.full(n, np.nan)
    meta = dict(source=p.name, rows=0, coverage=0.0, note="")
    if not p.exists():
        meta["note"] = "kr_s16_data.db 없음"
        return f5, meta
    con = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
    try:
        rows = con.execute("select symbol,date,foreign_net,volume,first_available_at from supply"
                           " order by date").fetchall()
    except sqlite3.Error as exc:
        meta["note"] = f"{type(exc).__name__}:{exc}"
        return f5, meta
    finally:
        con.close()
    per = {}
    for sym, d, fn, vol, faa in rows:
        per.setdefault(str(sym), []).append((str(d), float(fn or 0.0), float(vol or 0.0), faa))
    meta["rows"] = len(rows)
    by_key = {}
    for sym, lst in per.items():
        lst.sort()
        for k in range(4, len(lst)):
            d = lst[k][0]
            net5 = sum(x[1] for x in lst[k - 4:k + 1])
            vol5 = sum(x[2] for x in lst[k - 4:k + 1])
            avail = lst[k][3] or None
            # 공표 시각: 명시값이 없으면 다음 거래일 09:00 KST(보수)
            if avail:
                try:
                    av_ep = int(dt.datetime.strptime(str(avail)[:19], "%Y-%m-%dT%H:%M:%S")
                                .replace(tzinfo=KST).timestamp())
                except ValueError:
                    av_ep = None
            else:
                av_ep = None
            if av_ep is None:
                nxt = dt.date.fromisoformat(d) + dt.timedelta(days=1)
                av_ep = int(dt.datetime.combine(nxt, dt.time(9, 0), KST).timestamp())
            by_key[(str(sym).split(".")[0], d)] = (net5 / vol5 * 100.0 if vol5 > 0 else np.nan, av_ep)
    hit = 0
    for k in range(n):
        sym = str(P["sym_names"][int(P["sym"][k])]).split(".")[0]
        d = str(P["day"][k])
        v = by_key.get((sym, d))
        if not v:
            continue
        val, av_ep = v
        # 그 날 세션 시점(09:00 이후)에 이미 공표됐을 때만 쓴다. 그날 수급은 그날 쓰지 않는다.
        if int(P["ts"][k]) < av_ep:
            continue
        f5[k] = val
        hit += 1
    meta["coverage"] = round(hit / max(n, 1), 4)
    meta["note"] = "f5 = 5일 외인 순매수÷5일 거래량×100, 공표(first_available_at 또는 익일 09:00) 이후만"
    return f5, meta


def new_families(P, H, market: str, split: dict) -> dict:
    """사전 등록한 신규 선행 가설군. 탐색적(자기 가족 Bonferroni)으로만 판정한다."""
    fee = FEE[market]
    fd = featdict(P, market)
    dev = split["dev"]
    def q(name, qq):
        return _q(fd[name][dev], qq)
    fams = {}
    if market in ("UP", "KR", "US"):
        vc25, vz75, vr75 = q("vcontract", 0.25), q("z_vol", 0.75), q("vol_ratio", 0.75)
        if None not in (vc25, vz75, vr75):
            fams["VCOMP_TVACCEL"] = dict(
                note="변동성 압축(vcontract 하위25%) + 거래대금 가속(z_vol 또는 vol_ratio 상위25%)",
                mask=(fd["vcontract"] <= vc25) & ((fd["z_vol"] >= vz75) | (fd["vol_ratio"] >= vr75)))
        rp75, r60 = q("range_pos", 0.75), _q(np.abs(fd["ret60"][dev]), 0.5)
        if None not in (vc25, rp75, r60):
            fams["QUIET_RANGE"] = dict(
                note="60분 횡보(|ret60| 중앙값 이하) + 변동성 압축 + 당일 레인지 상단",
                mask=(np.abs(fd["ret60"]) <= r60) & (fd["vcontract"] <= vc25) & (fd["range_pos"] >= rp75))
    if market == "UP":
        b90 = _q(fd["ret60_rel"][dev], 0.90)
        if b90 is not None:
            fams["BTC_REL"] = dict(note="BTC 대비 60분 상대강도 상위10% + 변동성 압축 중앙값 이하",
                                   mask=(fd["ret60_rel"] >= b90) & (fd["vcontract"] <= q("vcontract", 0.5)))
    if market == "KR":
        gap = night_gap_feature(P)
        f5, smeta = supply_feature(P)
        g90 = _q(gap[dev], 0.90)
        if g90 is not None:
            fams["NIGHT_GAP"] = dict(note="야간 갭 상위10%(그날 시가/전일 종가) + 변동성 압축 중앙값 이하",
                                     mask=(gap >= g90) & (fd["vcontract"] <= q("vcontract", 0.5)))
        if np.isfinite(f5).sum() >= 100:
            fams["SUPPLY_F5"] = dict(note="외인 5일 순매수 강도 > 0 (공표 후 값만) + 변동성 압축 중앙값 이하",
                                     mask=(f5 > 0) & (fd["vcontract"] <= q("vcontract", 0.5)))
            fams["SUPPLY_F5"]["supply_meta"] = smeta
    # 가족 크기 = 시장·지평별로 실제 시험한 가설 수(사전 선언).
    alpha = 0.05 / max(len(fams), 1)
    out = {}
    for name, d in fams.items():
        row = {"note": d["note"], "alpha_family": alpha, "family_size": len(fams)}
        for part in ("dev", "val", "hold"):
            sel = select_fifo(d["mask"] & split[part] & (P["lab"] >= 0), P)
            row[part] = metrics(sel, P, split[part], fee)
        row["pass_dev"] = bool(row["dev"]["p"] is not None and row["dev"]["p"] < alpha
                               and (row["dev"]["net_mean"] or -9) > 0
                               and row["dev"]["n_lab"] >= 30 and row["dev"]["tp"] >= 3)
        row["exploratory"] = True
        out[name] = row
    return out


def split_days(P, hold_days=2, val_days=2, fixed: dict | None = None) -> dict:
    """DEV/VAL/HOLD 경계. `fixed` 를 주면 **그 날짜 집합을 그대로 쓴다**(실험 프레임 동결).

    31차 P0-2: 날짜를 매 실행마다 다시 계산하면 실행 시각(마지막 세션 유무)에 따라 경계가 이동한다.
    보고서와 JSON 의 분할 날짜가 어긋난 실제 원인이었고, 재검증에서는 `fixed` 로 고정한다.
    """
    if fixed:
        dev, val, hold = set(fixed["dev"]), set(fixed["val"]), set(fixed["hold"])
        missing = sorted((dev | val | hold) - set(str(d) for d in P["day"]))
    else:
        days = sorted(set(str(d) for d in P["day"]))
        hold = set(days[-hold_days:])
        val = set(days[-(hold_days + val_days):-hold_days])
        dev = set(days[:-(hold_days + val_days)])
        missing = []
    mk = lambda s: np.array([str(d) in s for d in P["day"]])
    out = dict(dev=mk(dev), val=mk(val), hold=mk(hold),
               dev_days=sorted(dev), val_days=sorted(val), hold_days=sorted(hold),
               fixed=bool(fixed), missing_days=missing)
    return out


def run(market: str, horizons: list[int], n_symbols: int = 150, n_days: int = 10,
        quick: bool = False, universe_doc: dict | None = None, until_epoch: int | None = None,
        split_from: dict | None = None, freeze_dir: Path | None = None) -> dict:
    """지평별 독립 평가. `universe_doc` 을 주면 그 유니버스(pre-DEV 동결본)를 그대로 쓴다."""
    uni = universe_doc or RU.load_or_build(market, n_symbols)
    syms = uni["symbols"][: (40 if quick else n_symbols)]
    # 실험 프레임: days 목록도 고정한다(split_from 의 dev/val/hold 날짜를 그대로).
    fixed = None
    if split_from:
        fixed = dict(dev=split_from["dev"], val=split_from["val"], hold=split_from["hold"])
        days = sorted(set(fixed["dev"]) | set(fixed["val"]) | set(fixed["hold"]))
        days = list(days[:1]) if False else days
        # load_bars 는 days[0] 이후를 읽는다 → 가장 이른 날의 00:00 이전 봉은 안 읽힌다.
    else:
        days = None
    out = dict(version=LAB_VERSION, market=market, generated_at=dt.datetime.now(KST).isoformat(timespec="seconds"),
               universe=dict(hash=uni.get("universe_hash"), cutoff_epoch=uni.get("cutoff_epoch"),
                             cutoff_kst=uni.get("cutoff_kst"), n=len(syms), method=uni.get("method"),
                             source_id=uni.get("source_id"), db_identity=uni.get("db_identity"),
                             cutoff_source=uni.get("cutoff_source"),
                             cutoff_label_kst=uni.get("cutoff_label_kst"),
                             selection_window=uni.get("selection_window"),
                             universe_file=uni.get("saved_path")),
               data_frame=dict(until_epoch=until_epoch,
                               until_kst=(dt.datetime.fromtimestamp(int(until_epoch), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
                                          if until_epoch else None),
                               split_fixed=bool(fixed), days=list(days or [])),
               horizons={})
    for H in horizons:
        t0 = time.time()
        P = build_panel(market, syms, n_days=n_days, horizon=H, until_epoch=until_epoch, days=days)
        purge = purge_overlaps(P, H)
        n_raw, n_pur = int(len(P["ts"])), int(purge.sum())
        Pp = {k: (v[purge] if isinstance(v, np.ndarray) and len(v) == len(purge) else v)
              for k, v in P.items()}
        Pp["sym_names"] = P["sym_names"]
        split = split_days(Pp, fixed=fixed)
        fz = (Path(freeze_dir) / f"freeze_{market}_H{H}_20261121.json") if freeze_dir else None
        grid = evaluate_grid(Pp, H, market, split, freeze_out=fz)
        base = baseline_rules(Pp, H, market, split)
        fams = new_families(Pp, H, market, split)
        lab_ok = Pp["lab"] >= 0
        out["horizons"][str(H)] = dict(
            horizon=H, n_symbols=P["n_symbols"], rows_raw=n_raw, rows_purged=n_pur,
            purge_dropped=n_raw - n_pur,
            censored=int((Pp["lab"] < 0).sum()),
            events=int((Pp["lab"] == 1).sum()),
            event_rate=round(float((Pp["lab"][lab_ok] == 1).mean()), 4) if lab_ok.any() else None,
            days=dict(n=len(P["days"]), dev=split["dev_days"], val=split["val_days"],
                      hold=split["hold_days"], missing=split.get("missing_days")),
            baselines=base, grid=grid, new_families=fams,
            grid_labels=dict(alpha=ALPHA_GRID, family=GRID_TESTS,
                             note="675가설 2~3조건 격자, DEV 문턱, Bonferroni α=0.05/675"),
            runtime_s=round(time.time() - t0, 1))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="3시장 H=30/60/120 독립 연구")
    ap.add_argument("--market", required=True, choices=["UP", "KR", "US"])
    ap.add_argument("--horizons", default="30,60,120")
    ap.add_argument("--symbols", type=int, default=150)
    ap.add_argument("--days", type=int, default=10)
    ap.add_argument("--quick", action="store_true", help="40종목 축소(테스트용)")
    ap.add_argument("--universe-file", default=None, help="고정 유니버스 JSON(pre-DEV 동결본)")
    ap.add_argument("--until", type=int, default=None, help="이 epoch 이후 봉은 쓰지 않는다(데이터 cutoff)")
    ap.add_argument("--split-from", default=None, help="기존 결과 JSON 의 dev/val/hold 날짜를 그대로 쓴다")
    ap.add_argument("--freeze-dir", default=None)
    ap.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    hs = [int(x) for x in a.horizons.split(",") if x.strip()]
    uni = json.loads(Path(a.universe_file).read_text(encoding="utf-8")) if a.universe_file else None
    split_from = None
    if a.split_from:
        prev = json.loads(Path(a.split_from).read_text(encoding="utf-8"))
        d0 = next(iter(prev["horizons"].values()))["days"]
        split_from = dict(dev=d0["dev"], val=d0["val"], hold=d0["hold"])
    doc = run(a.market, hs, n_symbols=a.symbols, n_days=a.days, quick=a.quick, universe_doc=uni,
              until_epoch=a.until, split_from=split_from,
              freeze_dir=Path(a.freeze_dir) if a.freeze_dir else None)
    p = Path(a.out) if a.out else RES / "reports" / f"horizon_{a.market}_20261120.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, p)
    for H, r in doc["horizons"].items():
        print("H=%s rows=%s(purged %s) events=%s rate=%s dev_pass=%s val_pass=%s hold_pass=%s"
              % (H, r["rows_raw"], r["rows_purged"], r["events"], r["event_rate"],
                 r["grid"]["passed_dev"], r["grid"]["passed_val"], r["grid"]["passed_hold"]))
    print("saved", p)
    return 0


if __name__ == "__main__":
    sys.exit(main())
