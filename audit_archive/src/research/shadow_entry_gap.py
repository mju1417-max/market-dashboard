#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/shadow_entry_gap.py — Shadow `UP_GEN3_ENTRY_GAP_R2` 측정기 (제88차 1항).

무엇을 재나
  GEN3 원규칙(다음 1분봉 시가 진입, 120분 만기)에 **진입 취소 규칙** 하나만 더한다:
      entry_price / signal_bar_close - 1 > +0.20%  → 진입 취소(체결 없음, 손익 0 아님·분모 제외)
  그리고 "취소로 빈 슬롯을 다음 후보로 채우는" 실제 운영 방식까지 비교한다.

세 팔(같은 후보·같은 비용·같은 예산 20건/일·30분 쿨다운)
  A_baseline     필터 없음(현행). 후보를 순서대로 20건 채운다.
  B_refill       필터 적용 + **취소분은 예산을 쓰지 않고 다음 후보가 그 슬롯을 채운다**(실제 운영 방식).
  C_norefill     필터 적용 + 취소분은 그냥 사라진다(순수 필터 효과, 슬롯 안 채움).

판정(사전 고정 — 2026-11-26 17:10 확정, 아래 JUDGEMENT 상수와 prereg JSON 이 같은 값)
  · **7일은 중간 점검**일 뿐 판정이 아니다(값만 기록, verdict=running).
  · **성숙 200건**(120분 만기 청산 완료) **그리고 사전 고정한 독립 블록 수(10개, 블록=KST 일)** 를
    모두 충족한 뒤에만 판정한다.
  · 1차: 비용 차감 건당 손익 블록 부트스트랩 95% CI 하한 > 0, PF > 1.05, 상위 3건 제외 시에도 양성.
  · 2차(대조): 같은 기간 A팔 대비 건당 +0.10%p 이상, 델타 CI 하한 > 0.
  · 중단: 성숙 75건에서 CI 상한 < 0 또는 PF < 0.85 → 폐기.

수신 영수증
  · `bar_receipts`(UP 수집기 실측)에 **신호봉·진입봉 영수증이 있는 건만** 측정 대상으로 넣는다.
  · 영수증이 없는 건은 `n_unverified` 로 세고 판정 분모에서 뺀다(추정으로 채우지 않는다).

표본 보존(중요)
  · GEN3 장부는 `CLOSED_KEEP=600` 창만 보존한다(하루 ~160건 → 약 3.7일). 그대로 두면 10일 블록 판정이
    불가능하므로, 이 측정기는 **자기 저장소(`<state>/shadow_entry_gap.jsonl`)** 에 신호 단위 행을 남기고
    (prereg `logging.fields` 그대로) **저장소 ∪ 현재 장부**로 측정한다. 저장소는 원자 교체(임시파일→rename).

사용
  python3 research/shadow_entry_gap.py --selftest                    # 기계 검증(고정 픽스처)
  python3 research/shadow_entry_gap.py --status                      # 진행 상황 출력만
  python3 research/shadow_entry_gap.py --dry-run --since 2026-11-18   # 기계 동작 확인(판정 아님)
  python3 research/shadow_entry_gap.py --run                          # 1회 측정·기록
  python3 research/shadow_entry_gap.py --run --state <DIR>            # 예약 실행(자기 state/ 에만 씀)
"""
from __future__ import annotations

import argparse
import json
import random
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
GEN3 = ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
UPDB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
DEF_STATE = ROOT / "research" / "shadow"
PREREG = ROOT / "research" / ".p88_track_b" / "shadow_prereg_UP_GEN3_ENTRY_GAP_R2.json"

# ── 사전 고정 상수(이 값을 바꾸면 새 사전등록이다) ─────────────────────────────
REGISTERED_AT = "2026-11-26T17:10:00+09:00"     # 사전등록 확정 시각 — 이 이후 신호만 측정한다
GAP_CANCEL_PCT = 0.20                            # 진입 취소 임계(신호봉 종가 대비 +0.20%)
BUDGET_PER_DAY = 20
COOLDOWN_MIN = 30
HOLD_MIN = 120
JUDGEMENT = {
    "matured_target": 200,                       # 성숙(120분 만기 청산 완료) 200건
    "min_independent_blocks": 10,                # 블록 = KST 일, 성숙 5건 이상인 날만 블록으로 센다
    "block_min_trades": 5,
    "interim_days": 7,                           # 7일은 중간 점검(판정 아님)
    "primary": {"ci95_lower_gt": 0, "pf_gt": 1.05, "top3_excluded_gt": 0},
    "secondary": {"delta_pp_gt": 0.10, "delta_ci95_lower_gt": 0},
    "stop": {"at_n": 75, "if_ci95_upper_lt": 0, "or_pf_lt": 0.85},
    "block_size_bootstrap": 10,
}
# 기계 의미 고정(2026-11-26 18:50, 표본 성숙 0건 상태에서 기록): 쿨다운으로 건너뛴 후보는
#   A·B·C 어느 팔에서도 '슬롯'을 쓰지 않는다(예산=체결 수, C=후보 슬롯). 취소는 C에서만 슬롯을 쓴다.
SIM_SEMANTICS = "cooldown_skip_no_slot | A:budget=20 fills | B:cancel_no_budget | C:cancel_uses_slot"


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


# ─────────────────────────────────────────────────────────── 원천
def load_gen3():
    d = jload(GEN3, {}) or {}
    rows = []
    for bucket in ("closed", "open", "expired"):
        for t in d.get(bucket) or []:
            tt = dict(t)
            tt["_bucket"] = bucket
            rows.append(tt)
    return rows, d


def receipts_for(keys, min_ts=0):
    """(symbol, bar_ts) → received_at. keys: set[(sym, ts)]"""
    out = {}
    if not keys or not UPDB.exists():
        return out
    syms = sorted({k[0] for k in keys})
    c = sqlite3.connect("file:%s?mode=ro" % UPDB, uri=True, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    try:
        for i in range(0, len(syms), 200):
            chunk = syms[i:i + 200]
            q = ("select market, bar_ts, received_at from bar_receipts "
                 "where market in (%s) and bar_ts >= ?" % ",".join("?" * len(chunk)))
            for m, ts, ra in c.execute(q, chunk + [int(min_ts)]):
                out[(m, int(ts))] = int(ra)
    finally:
        c.close()
    return {k: v for k, v in out.items() if k in keys}


def enrich(rows):
    """측정 가능한 건만 남기고 gap·영수증 검증 상태를 붙인다."""
    keys = set()
    for r in rows:
        if r.get("symbol") and r.get("signal_bar_epoch"):
            keys.add((r["symbol"], int(r["signal_bar_epoch"])))
        if r.get("symbol") and r.get("entry_ts_epoch"):
            keys.add((r["symbol"], int(r["entry_ts_epoch"])))
    min_ts = min((k[1] for k in keys), default=0) - 3600
    rec = receipts_for(keys, min_ts=min_ts)
    out = []
    for r in rows:
        sym = r.get("symbol")
        sb = r.get("signal_bar_epoch")
        en = r.get("entry_ts_epoch")
        if not sym or not sb:
            continue
        sbc = r.get("signal_bar_close")
        ep = r.get("entry_price")
        if not sbc or not ep:
            r["_skip"] = "missing_price"
            out.append(r)
            continue
        r["gap_pct"] = (float(ep) / float(sbc) - 1.0) * 100.0
        r["cancel"] = r["gap_pct"] > GAP_CANCEL_PCT
        r["receipt_signal_bar"] = (sym, int(sb)) in rec
        r["receipt_entry_bar"] = ((sym, int(en)) in rec) if en else False
        r["receipt_verified"] = bool(r["receipt_signal_bar"] and r["receipt_entry_bar"])
        r["recv_lag_sec"] = (rec.get((sym, int(sb))) - int(sb)) if (sym, int(sb)) in rec else None
        r["day_kst"] = iso(r.get("entry_ts_epoch") or sb)[:10]
        r["matured"] = bool(r.get("exit_price") is not None and r.get("exit_ts_epoch"))
        out.append(r)
    return out


# ─────────────────────────────────────────────────────────── 저장소
STORE_FIELDS = ["id", "symbol", "signal_bar_close", "signal_bar_epoch", "decision_at", "decision_epoch",
                "entry_ts", "entry_ts_epoch", "entry_price", "gap_pct", "cancel", "receipt_verified",
                "pnl_pct", "matured", "exit_price", "exit_ts_epoch", "day_kst", "recv_lag_sec"]


def store_path(state):
    return Path(state) / "shadow_entry_gap.jsonl"


def load_store(state):
    rows = {}
    p = store_path(state)
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
            except Exception:
                continue
            if d.get("id"):
                rows[d["id"]] = d
    return rows


def save_store(state, rows):
    p = store_path(state)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".jsonl.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        for r in sorted(rows.values(), key=lambda x: (x.get("decision_epoch") or 0, str(x.get("id")))):
            fh.write(json.dumps({k: r.get(k) for k in STORE_FIELDS}, ensure_ascii=False) + "\n")
    tmp.replace(p)


def merge_store(store, live):
    merged = dict(store)
    for r in live:
        i = r.get("id")
        if not i:
            continue
        prev = dict(merged.get(i) or {})
        for k, v in r.items():
            if v is not None:            # 장부에서 사라진 값(예: 보존창 밖)을 None 으로 덮지 않는다
                prev[k] = v
        merged[i] = prev
    return merged


# ─────────────────────────────────────────────────────────── 팔 시뮬레이션
def simulate(rows, arm):
    """arm: A | B | C — 하루 예산 FIFO·30분 쿨다운. 취소 규칙은 B·C.

    슬롯 의미(SIM_SEMANTICS): 쿨다운으로 건너뛴 후보는 슬롯을 쓰지 않는다.
    A·B 는 '체결 20건'이 예산이고, C 는 '후보 슬롯 20개'(취소도 슬롯을 쓴다).
    """
    per_day = {}
    for r in rows:
        per_day.setdefault(r["day_kst"], []).append(r)
    picked = []
    for day in sorted(per_day):
        filled = 0           # 체결 수(예산)
        slots = 0            # C: 후보 슬롯
        last = {}
        for r in sorted(per_day[day], key=lambda x: (x.get("decision_epoch") or 0, str(x.get("id") or ""))):
            if arm == "C":
                if slots >= BUDGET_PER_DAY:
                    break
            elif filled >= BUDGET_PER_DAY:
                break
            sym = r.get("symbol")
            dec = int(r.get("decision_epoch") or 0)
            if sym in last and (dec - last[sym]) < COOLDOWN_MIN * 60:
                picked.append({"r": r, "arm": arm, "entered": False, "cancel": False, "cooldown": True})
                continue                     # 쿨다운은 어떤 팔에서도 슬롯을 쓰지 않는다
            cancel = bool(r.get("cancel")) and arm in ("B", "C")
            if cancel:
                picked.append({"r": r, "arm": arm, "entered": False, "cancel": True})
                if arm == "C":
                    slots += 1
                continue                     # B: 슬롯·예산을 비우고 다음 후보가 채운다
            picked.append({"r": r, "arm": arm, "entered": True, "cancel": False})
            last[sym] = dec
            filled += 1
            slots += 1
    return picked


def metrics(entries, block=10, iters=2000, seed=88):
    pnls = [float(e["r"].get("pnl_pct") or 0.0) for e in entries if e.get("entered") and e["r"].get("matured")]
    n = len(pnls)
    if not n:
        return {"n": 0}
    wins = sum(1 for p in pnls if p > 0)
    gains = sum(p for p in pnls if p > 0)
    losses = -sum(p for p in pnls if p <= 0)
    rnd = random.Random(seed)

    def boot(xs):
        if len(xs) < block * 2:
            return [None, None]
        nb = max(1, len(xs) // block)
        means = []
        for _ in range(iters):
            s = 0.0
            for _ in range(nb):
                i = rnd.randrange(0, max(1, len(xs) - block + 1))
                seg = xs[i:i + block]
                s += sum(seg)
            means.append(s / (nb * block))
        means.sort()
        return [round(means[int(0.025 * len(means))], 4), round(means[int(0.975 * len(means)) - 1], 4)]

    srt = sorted(pnls, reverse=True)
    return {"n": n, "mean_pct": round(sum(pnls) / n, 4), "sum_pct": round(sum(pnls), 3),
            "wins": wins, "win_rate": round(100.0 * wins / n, 2),
            "pf": (round(gains / losses, 3) if losses > 0 else None),
            "ci95_block": boot(pnls),
            "mean_excl_top1": round(sum(srt[1:]) / max(1, len(srt) - 1), 4) if n > 1 else None,
            "mean_excl_top3": round(sum(srt[3:]) / max(1, len(srt) - 3), 4) if n > 3 else None}


def blocks(entries):
    """독립 블록 = KST 일(성숙 체결 5건 이상)."""
    per = {}
    for e in entries:
        if e.get("entered") and e["r"].get("matured"):
            per.setdefault(e["r"]["day_kst"], []).append(e)
    return {d: len(v) for d, v in sorted(per.items()) if len(v) >= JUDGEMENT["block_min_trades"]}


def verdict(a, b, n_matured, n_blocks, days_elapsed):
    """사전 고정 규칙만 적용한다. 7일은 중간 점검."""
    res = {"n_matured": n_matured, "n_blocks": n_blocks, "days_elapsed": days_elapsed,
           "matured_target": JUDGEMENT["matured_target"],
           "min_blocks": JUDGEMENT["min_independent_blocks"], "verdict": "running",
           "interim_only": True, "reasons": []}
    _b_ci = (b.get("ci95_block") or [None, None])[1]        # 중단 판정은 실험팔(B) 기준
    stopped = bool(n_matured >= JUDGEMENT["stop"]["at_n"]
                   and ((_b_ci is not None and _b_ci < JUDGEMENT["stop"]["if_ci95_upper_lt"])
                        or (b.get("pf") is not None and b["pf"] < JUDGEMENT["stop"]["or_pf_lt"])))
    if stopped:
        res.update(verdict="stop_discard", interim_only=False,
                   reasons=["중단 규칙: 성숙 %d건에서 CI 상한<0 또는 PF<0.85" % n_matured])
        return res
    if n_matured < JUDGEMENT["matured_target"] or n_blocks < JUDGEMENT["min_independent_blocks"]:
        if days_elapsed >= JUDGEMENT["interim_days"]:
            res["reasons"].append("7일 중간 점검(판정 아님): 성숙 %d/%d, 블록 %d/%d"
                                  % (n_matured, JUDGEMENT["matured_target"], n_blocks,
                                     JUDGEMENT["min_independent_blocks"]))
        return res
    ci_lo = (b.get("ci95_block") or [None, None])[0]
    _pf_ok = ((b.get("pf") is None and b.get("n") and b.get("wins") == b.get("n"))   # 무손실 → PF ∞
              or (b.get("pf") or 0) > JUDGEMENT["primary"]["pf_gt"])
    ok = (ci_lo is not None and ci_lo > JUDGEMENT["primary"]["ci95_lower_gt"]
          and _pf_ok
          and (b.get("mean_excl_top3") if b.get("mean_excl_top3") is not None else -1)
          > JUDGEMENT["primary"]["top3_excluded_gt"])
    if b.get("mean_pct") is not None and a.get("mean_pct") is not None:
        delta = b["mean_pct"] - a["mean_pct"]
        res["delta_pp"] = round(delta, 4)
        ok = ok and delta > JUDGEMENT["secondary"]["delta_pp_gt"]
    res.update(verdict=("pass_candidate_promotion" if ok else "hold"), interim_only=False,
               reasons=["성숙 200·블록 10 충족 후 판정"])
    return res


def diagnose(n_signal_rows, elig, usable, entered_b, cancelled, ledger, now_ts):
    """후보 0건일 때 시장·데이터·조건 중 어디인지 코드로 남긴다(추정 금지)."""
    out = {"n_ledger_rows": n_signal_rows, "n_eligible": len(elig), "n_usable": len(usable),
           "n_entered_B": entered_b, "n_cancelled_B": cancelled}
    if not ledger:
        out.update(reason="data", detail="GEN3 장부를 읽지 못했다(파일 없음/파손)")
        return out
    last_run = ledger.get("last_run_at")
    last_scan = ledger.get("last_scan") or {}
    out["ledger_last_run_at"] = last_run
    out["ledger_new_signals_last_scan"] = last_scan.get("new_signals")
    if len(elig) == 0:
        if n_signal_rows == 0:
            out.update(reason="market",
                       detail="창 안에 GEN3 장부 행이 하나도 없다 — 신호 자체가 없거나(시장 조용) 채점 트랙이 멈춤")
        else:
            out.update(reason="data",
                       detail="창 안 장부 행은 있으나 decision_at 이 사전등록 시각 이전이거나 비어 있다")
    elif len(usable) == 0:
        unver = sum(1 for r in elig if not r.get("receipt_verified"))
        out.update(reason="data",
                   detail="후보 %d건 중 영수증 검증 0건(미검증 %d) — bar_receipts/가격 결측" % (len(elig), unver))
    elif entered_b == 0:
        out.update(reason="condition",
                   detail="후보 %d건 전부 취소(임계 +%.2f%% 초과 %d건) — 필터 조건이 전부 걸러냄"
                          % (len(usable), GAP_CANCEL_PCT, cancelled))
    else:
        out.update(reason="ok", detail="후보 %d건 → 모의 진입 %d건(취소 %d)" % (len(usable), entered_b, cancelled))
    return out


def measure(state, since=REGISTERED_AT, label="run"):
    state = Path(state)
    rows, ledger = load_gen3()
    elig = [r for r in rows if str(r.get("decision_at") or r.get("first_seen_at") or "") >= str(since)]
    enr = enrich(elig)
    live_ok = [r for r in enr if r.get("receipt_verified") and r.get("gap_pct") is not None]
    store = load_store(state)
    merged = merge_store(store, [r for r in enr if r.get("id")])
    usable = [r for r in merged.values() if r.get("receipt_verified") and r.get("gap_pct") is not None
              and str(r.get("decision_at") or "") >= str(since)]
    unverified = [r for r in enr if not r.get("receipt_verified")]
    now_ts = int(datetime.now(KST).timestamp())
    stale = [r for r in usable if not r.get("matured")
             and (r.get("entry_ts_epoch") or 0) + (HOLD_MIN + 15) * 60 < now_ts]
    arms = {arm: simulate(usable, arm) for arm in ("A", "B", "C")}
    mets = {arm: metrics(v) for arm, v in arms.items()}
    entered = {arm: sum(1 for e in arms[arm] if e.get("entered")) for arm in arms}
    cooldown = {arm: sum(1 for e in arms[arm] if e.get("cooldown")) for arm in arms}
    bl = blocks(arms["A"])
    n_matured = sum(1 for e in arms["A"] if e.get("entered") and e["r"].get("matured"))
    days = 0
    if usable:
        d0 = min(r["day_kst"] for r in usable)
        days = (datetime.strptime(datetime.now(KST).strftime("%Y-%m-%d"), "%Y-%m-%d")
                - datetime.strptime(d0, "%Y-%m-%d")).days + 1
    v = verdict(mets["A"], mets["B"], n_matured, len(bl), days)
    cancelled = [e for e in arms["B"] if e.get("cancel")]
    c_matured = [e for e in cancelled if e["r"].get("matured")]
    ctr = {"n_cancelled": len(cancelled), "n_cancelled_matured": len(c_matured),
           "counterfactual_mean_pct": (round(sum(float(e["r"].get("pnl_pct") or 0)
                                                for e in c_matured) / len(c_matured), 4)
                                       if c_matured else None),
           "cancel_gap_mean_pct": (round(sum(float(e["r"]["gap_pct"]) for e in cancelled) / len(cancelled), 3)
                                   if cancelled else None)}
    first_eval = None
    ent_times = [int(e["r"]["entry_ts_epoch"]) for e in arms["B"]
                 if e.get("entered") and e["r"].get("entry_ts_epoch")]
    if ent_times:
        first_eval = iso(min(ent_times) + HOLD_MIN * 60)
    at_now = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S")
    runs_p = state / "shadow_entry_gap_runs.jsonl"
    first_cycle = None
    if runs_p.exists():
        try:
            first_cycle = json.loads(runs_p.read_text(encoding="utf-8").splitlines()[0]).get("at_kst")
        except Exception:
            first_cycle = None
    out = {"label": label, "at_kst": at_now,
           "since": str(since), "registered_at": REGISTERED_AT,
           "input": {"gen3_rows": len(rows), "eligible_since_registered": len(elig),
                     "receipt_verified": len(live_ok), "n_unverified": len(unverified),
                     "store_rows": len(store), "usable_pool": len(usable),
                     "n_unmatured_stale": len(stale)},
           "arms": {a: dict(mets[a], entered=entered[a], cooldown_skipped=cooldown[a]) for a in mets},
           "blocks": {"n": len(bl), "per_day": bl, "rule": "KST 일, 성숙 체결 5건 이상"},
           "cancelled": ctr,
           "cycle": {"registered_at": REGISTERED_AT, "measurement_from": str(since),
                     "first_cycle_at": first_cycle or at_now,
                     "first_cycle_is_this_run": first_cycle is None,
                     "n_candidates": len(usable), "n_entered": entered, "n_cancelled": len(cancelled),
                     "n_matured": n_matured,
                     "first_eval_due_kst": first_eval,
                     "first_eval_basis": "가장 이른 모의 진입 + %d분(현행 만기)" % HOLD_MIN},
           "diagnosis": diagnose(len(rows), enr, usable, entered["B"], len(cancelled), ledger, now_ts),
           "sim_semantics": SIM_SEMANTICS,
           "judgement": v,
           "source_ledger": str(GEN3), "receipts_db": str(UPDB),
           "store": str(store_path(state)),
           "note": ("판정은 사전등록(17:10) 이후 신규 신호·영수증 검증분만. 표본은 자기 저장소에 남겨 "
                    "GEN3 보존창(600건) 절단과 무관하게 10일 블록 판정이 가능하다. 7일은 중간 점검.")}
    return out, merged


# ─────────────────────────────────────────────────────────── 자체검증
def selftest():
    """고정 픽스처로 팔·판정 기계를 검증한다(외부 데이터 없이)."""
    def mk(i, day, gap, pnl, matured=True):
        return {"id": "T%03d" % i, "symbol": "KRW-A%d" % (i % 3), "day_kst": day,
                "decision_epoch": 1000 + i * 60, "decision_at": iso(1795000000 + i * 60),
                "gap_pct": gap, "cancel": gap > GAP_CANCEL_PCT, "matured": matured,
                "pnl_pct": pnl, "receipt_verified": True, "entry_ts_epoch": 1795000000 + i * 60}
    rows = []
    for d in range(12):
        day = "2026-01-%02d" % (d + 1)
        for k in range(30):
            gap = 0.5 if k % 4 == 0 else 0.05
            pnl = -0.6 if k % 4 == 0 else 0.35
            r = mk(d * 30 + k, day, gap, pnl)
            r["symbol"] = "KRW-U%03d" % k            # 쿨다운 영향 제거(후보마다 다른 종목)
            rows.append(r)
    A = simulate(rows, "A"); B = simulate(rows, "B"); C = simulate(rows, "C")
    ok = {}
    ok["budget_A"] = sum(1 for e in A if e["entered"]) == 20 * 12
    ok["budget_B"] = sum(1 for e in B if e["entered"]) == 20 * 12       # 취소분은 다음 후보가 채운다
    ok["cancel_slots_C"] = sum(1 for e in C if e["cancel"]) > 0
    ok["C_fewer_than_B"] = sum(1 for e in C if e["entered"]) < sum(1 for e in B if e["entered"])
    mets = {a: metrics(v) for a, v in (("A", A), ("B", B), ("C", C))}
    ok["B_better_than_A"] = mets["B"]["mean_pct"] > mets["A"]["mean_pct"]
    v_running = verdict(mets["A"], mets["B"], 100, 5, 7)
    ok["interim_not_verdict"] = v_running["verdict"] == "running" and v_running["interim_only"]
    v_final = verdict(mets["A"], mets["B"], 240, 12, 20)
    ok["final_needs_200_and_10"] = v_final["interim_only"] is False
    ok["final_is_pass"] = v_final["verdict"] == "pass_candidate_promotion"
    # 쿨다운으로 건너뛴 후보는 슬롯을 쓰지 않는다(같은 종목 연속)
    cd_rows = [dict(rows[0], id="C%02d" % i, symbol="KRW-SAME", decision_epoch=1000 + i * 60,
                    day_kst="2026-02-01", cancel=False, gap_pct=0.0, pnl_pct=0.1) for i in range(30)]
    cd = simulate(cd_rows, "A")
    # 1분 간격 30건 → 첫 건만 체결, 나머지 29건은 30분 쿨다운으로 건너뛴다(슬롯·예산 소모 없음)
    ok["cooldown_no_slot"] = (sum(1 for e in cd if e["entered"]) == 1
                              and sum(1 for e in cd if e.get("cooldown")) == 29)
    print(json.dumps({"checks": ok, "means": {a: mets[a]["mean_pct"] for a in mets},
                      "verdict_running": v_running, "verdict_final": v_final},
                     ensure_ascii=False, indent=1))
    return 0 if all(ok.values()) else 1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--state", default=str(DEF_STATE))
    ap.add_argument("--since", default=REGISTERED_AT)
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    state = Path(a.state)
    if a.status:
        st = jload(state / "shadow_entry_gap_status.json")
        print(json.dumps(st or {"error": "status 없음 — 아직 --run 회차가 없다"}, ensure_ascii=False, indent=1)[:4000])
        return 0
    res, merged = measure(state, since=a.since, label=("dry" if a.dry_run else "run"))
    print(json.dumps(res, ensure_ascii=False, indent=1)[:4000])
    if a.run:
        state.mkdir(parents=True, exist_ok=True)
        save_store(state, merged)
        with open(state / "shadow_entry_gap_runs.jsonl", "a", encoding="utf-8") as fh:
            fh.write(json.dumps({k: res[k] for k in ("at_kst", "label", "input", "cycle",
                                                     "cancelled", "blocks", "judgement")},
                                ensure_ascii=False) + "\n")
        (state / "shadow_entry_gap_status.json").write_text(
            json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
        print("appended:", state / "shadow_entry_gap_runs.jsonl")
    return 0


if __name__ == "__main__":
    sys.exit(main())
