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

89차(#18983) 추가 2팔 — 같은 회차·같은 후보 풀·같은 예산/비용, 사전등록은 19:51:20 이후 신호만
  D_GAP_LE_0            갭 ≤ 0 일 때만 진입(현행 A 대비 갭 조건 단독 효과)
  E_LOW_TURNOVER_ONLY_R1 갭 ≤ 0 **그리고** 60분 거래대금 ≤ 8,886만원(D 대비 거래대금 조건의 순수 효과)
  판정은 R2 와 같은 게이트(성숙 200·블록 10·CI하한>0·PF>1.05·상위3 제외>0) + 기준 팔 대비 +0.10%p.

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

sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    import early_capture as EARLY          # 89차 후속 F팔 — 조기 포착 Shadow(별도 모듈)
except Exception:                          # 모듈이 없어도 A~E 는 그대로 돈다
    EARLY = None

ROOT = Path("/workspace")
KST = timezone(timedelta(hours=9))
GEN3 = ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
UPDB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
DEF_STATE = ROOT / "research" / "shadow"
PREREG = ROOT / "research" / ".p88_track_b" / "shadow_prereg_UP_GEN3_ENTRY_GAP_R2.json"
PREREG_LOW_TURNOVER = ROOT / "research" / ".p88_track_b" / "shadow_prereg_UP_GEN3_LOW_TURNOVER_ONLY_R1.json"

# ── 사전 고정 상수(이 값을 바꾸면 새 사전등록이다) ─────────────────────────────
REGISTERED_AT = "2026-11-26T17:10:00+09:00"     # 사전등록 확정 시각 — 이 이후 신호만 측정한다
GAP_CANCEL_PCT = 0.20                            # 진입 취소 임계(신호봉 종가 대비 +0.20%)
# ── 89차(#18983) 추가 2팔 — 사전 고정(2026-11-26 19:5x, 신규 표본 0건 상태에서 확정) ──────
#   D_GAP_LE_0          : 진입가가 신호봉 종가 **이하**(갭 ≤ 0, 안 밀림)일 때만 진입. 조건 없음 추가.
#   E_LOW_TURNOVER_ONLY : D + 신호 시점 **60분 거래대금 ≤ 88,860,000원(8,886만원)**.
#     8,886만원은 89차 P1 표본 1,232건의 60분 거래대금 **중앙값**이다.
#     같은 표본에서 고른 임계라는 점이 선택편향이므로 이 팔은 **독립 Shadow로만** 평가한다.
GAP_LE_PCT = 0.0                                 # D·E 공통: 갭 ≤ 0
TURNOVER_MAX_KRW = 88860000.0                     # E: 60분 거래대금 상한(8,886만원)
# D·E 는 **이 시각 이후 신호만** 측정한다(사전등록 시각 — 그 전 표본은 사후 선택이라 분모 제외).
#   R2 의 REGISTERED_AT(17:10) 과 다른 이유: 두 팔의 조건을 19:51 에 확정했기 때문.
CANDIDATE_SINCE = "2026-11-26T19:51:20+09:00"
CANDIDATE_ARMS = {
    "D_GAP_LE_0": {"gap_max_pct": GAP_LE_PCT, "turnover_max_krw": None},
    "E_LOW_TURNOVER_ONLY_R1": {"gap_max_pct": GAP_LE_PCT, "turnover_max_krw": TURNOVER_MAX_KRW},
}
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
    import time as _t
    out = {}
    if not keys or not UPDB.exists():
        return out
    syms = sorted({k[0] for k in keys})
    replica = UPDB.with_name("upbit_1m.replica.db")
    c = None
    last_err = None
    for attempt in range(4):
        try:
            c = sqlite3.connect("file:%s?mode=ro" % UPDB, uri=True, timeout=30)
            c.execute("PRAGMA busy_timeout=30000")
            c.execute("SELECT 1 FROM bar_receipts LIMIT 1").fetchone()
            break
        except sqlite3.OperationalError as e:
            last_err = e
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass
                c = None
            _t.sleep(0.5)
    if c is None and replica.exists():
        try:
            c = sqlite3.connect("file:%s?mode=ro" % replica, uri=True, timeout=30)
            c.execute("PRAGMA busy_timeout=30000")
        except sqlite3.OperationalError as e:
            last_err = e
            c = None
    if c is None:
        raise last_err if last_err else sqlite3.OperationalError("unable to open database file")
    try:
        key_list = sorted(keys)
        for i in range(0, len(key_list), 100):
            chunk = key_list[i:i + 100]
            cond = " OR ".join("(market=? AND bar_ts=?)" for _ in chunk)
            params = [x for pair in chunk for x in pair]
            q = "SELECT market, bar_ts, received_at FROM bar_receipts WHERE " + cond
            for m, ts, ra in c.execute(q, params):
                out[(m, int(ts))] = int(ra)
    finally:
        c.close()
    return out


def is_usable(r):
    """측정 대상 자격 — 수신 영수증이 검증되고 갭을 계산할 수 있는 건만. 미검증은 n_unverified 로만 센다."""
    return bool(r.get("receipt_verified")) and r.get("gap_pct") is not None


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
        # 89차: 60분 거래대금 — GEN3 장부 metrics 의 같은 필드(표본 중앙값 8,886만원의 원천).
        _tv = (r.get("metrics") or {}).get("turnover_60m_krw")
        r["turnover_60m_krw"] = float(_tv) if isinstance(_tv, (int, float)) else None
        r["receipt_signal_bar"] = (sym, int(sb)) in rec
        r["receipt_entry_bar"] = ((sym, int(en)) in rec) if en else False
        r["receipt_verified"] = bool(r["receipt_signal_bar"] and r["receipt_entry_bar"])
        r["recv_lag_sec"] = (rec.get((sym, int(sb))) - int(sb)) if (sym, int(sb)) in rec else None
        # 2026-11-26 #19217 — 판단 시점 예측 상승률은 GEN3 장부에 존재하지 않는다(미측정으로 고정).
        #   예측 기간은 사전등록 보유 120분(규칙 고정)이며 도달 예상시간(eta)이 아니다.
        r["expected_upside_pct"] = None
        r["expected_upside_state"] = "unmeasured"
        r["horizon_min"] = HOLD_MIN
        r["horizon_state"] = "rule_fixed"
        r["day_kst"] = iso(r.get("entry_ts_epoch") or sb)[:10]
        r["matured"] = bool(r.get("exit_price") is not None and r.get("exit_ts_epoch"))
        out.append(r)
    return out


# ─────────────────────────────────────────────────────────── 저장소
STORE_FIELDS = ["id", "symbol", "signal_bar_close", "signal_bar_epoch", "decision_at", "decision_epoch",
                "entry_ts", "entry_ts_epoch", "entry_price", "gap_pct", "cancel", "receipt_verified",
                "pnl_pct", "matured", "exit_price", "exit_ts_epoch", "day_kst", "recv_lag_sec",
                "turnover_60m_krw", "mfe_pct",
                "expected_upside_pct", "expected_upside_state", "horizon_min", "horizon_state"]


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


def _cmp_means(m_arm, m_base, arm_label, base_label):
    """두 팔의 건당 손익 차이(비짝) — 짝지은 값과 함께 둘 다 남긴다."""
    a, b = m_arm.get("mean_pct"), m_base.get("mean_pct")
    out = {"arm": arm_label, "base": base_label, "mean_arm_pct": a, "mean_base_pct": b,
           "delta_pp_unpaired": (round(a - b, 4) if (a is not None and b is not None) else None),
           "n_arm": m_arm.get("n"), "n_base": m_base.get("n")}
    return out


def simulate_filter(rows, arm_name):
    """89차 추가 팔(D_GAP_LE_0 · E_LOW_TURNOVER_ONLY_R1) — **B_refill 과 같은 슬롯 의미**.

    · 하루 예산 = **체결 20건**(B와 같다). 조건에 걸린 후보는 슬롯·예산을 쓰지 않고 **다음 후보가 채운다**.
    · 쿨다운(30분)으로 건너뛴 후보도 슬롯을 쓰지 않는다(B와 같은 SIM_SEMANTICS).
    · 거래대금이 **없는(None) 후보는 진입하지 않는다** — 조건 충족을 확인할 수 없으므로 추정하지 않는다.
    A/B/C 와 코드를 공유하지 않는 이유: 그 세 팔의 판정 기계는 사전등록으로 고정돼 있어
    한 줄도 바꾸지 않는다(바꾸면 새 사전등록). 그래서 같은 슬롯 의미를 이 함수에 따로 적었다.
    """
    rule = CANDIDATE_ARMS[arm_name]
    per_day = {}
    for r in rows:
        per_day.setdefault(r["day_kst"], []).append(r)
    picked = []
    for day in sorted(per_day):
        filled = 0
        last = {}
        for r in sorted(per_day[day], key=lambda x: (x.get("decision_epoch") or 0, str(x.get("id") or ""))):
            if filled >= BUDGET_PER_DAY:
                break
            sym = r.get("symbol")
            dec = int(r.get("decision_epoch") or 0)
            if sym in last and (dec - last[sym]) < COOLDOWN_MIN * 60:
                picked.append({"r": r, "arm": arm_name, "entered": False, "cooldown": True})
                continue
            gap = r.get("gap_pct")
            reason = None
            if gap is None:
                reason = "gap_missing"
            elif float(gap) > float(rule["gap_max_pct"]):
                reason = "gap_gt_%g" % rule["gap_max_pct"]
            elif rule["turnover_max_krw"] is not None:
                tv = r.get("turnover_60m_krw")
                if tv is None:
                    reason = "turnover_missing"
                elif float(tv) > float(rule["turnover_max_krw"]):
                    reason = "turnover_gt_max"
            if reason:
                picked.append({"r": r, "arm": arm_name, "entered": False, "blocked": reason})
                continue
            picked.append({"r": r, "arm": arm_name, "entered": True})
            last[sym] = dec
            filled += 1
    return picked


def block_counts(entries):
    out = {}
    for e in entries:
        b = e.get("blocked")
        if b:
            out[b] = out.get(b, 0) + 1
    return out


def verdict_candidate(arm_mets, base_mets, n_matured, n_blocks, days_elapsed, label):
    """89차 추가 팔의 판정 — R2 와 **같은 게이트**(성숙 200·블록 10·CI하한>0·PF>1.05·상위3 제외>0)에,
    2차 대조만 '기준 팔 대비 건당 +0.10%p & 델타 CI 하한 > 0'으로 둔다.
      D_GAP_LE_0            → 기준 팔 A_baseline(현행 GEN3)
      E_LOW_TURNOVER_ONLY_R1 → 기준 팔 D_GAP_LE_0 (거래대금 조건의 순수 효과)
    """
    res = {"arm": label, "n_matured": n_matured, "n_blocks": n_blocks, "days_elapsed": days_elapsed,
           "matured_target": JUDGEMENT["matured_target"], "min_blocks": JUDGEMENT["min_independent_blocks"],
           "verdict": "running", "interim_only": True, "reasons": []}
    ci = arm_mets.get("ci95_block") or [None, None]
    stopped = bool(n_matured >= JUDGEMENT["stop"]["at_n"]
                   and ((ci[1] is not None and ci[1] < JUDGEMENT["stop"]["if_ci95_upper_lt"])
                        or (arm_mets.get("pf") is not None and arm_mets["pf"] < JUDGEMENT["stop"]["or_pf_lt"])))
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
    pf_ok = ((arm_mets.get("pf") is None and arm_mets.get("n") and arm_mets.get("wins") == arm_mets.get("n"))
             or (arm_mets.get("pf") or 0) > JUDGEMENT["primary"]["pf_gt"])
    ok = (ci[0] is not None and ci[0] > JUDGEMENT["primary"]["ci95_lower_gt"] and pf_ok
          and (arm_mets.get("mean_excl_top3") if arm_mets.get("mean_excl_top3") is not None else -1)
          > JUDGEMENT["primary"]["top3_excluded_gt"])
    if arm_mets.get("mean_pct") is not None and base_mets.get("mean_pct") is not None:
        delta = arm_mets["mean_pct"] - base_mets["mean_pct"]
        res["delta_pp_vs_base"] = round(delta, 4)
        ok = ok and delta > JUDGEMENT["secondary"]["delta_pp_gt"]
    res.update(verdict=("pass_candidate_promotion" if ok else "hold"), interim_only=False,
               reasons=["성숙 200·블록 10 충족 후 판정(기준 팔 대비 델타 조건 포함)"])
    return res


def paired_delta(entries_arm, entries_base):
    """같은 후보(신호 id) 안에서 팔 − 기준 팔의 체결 손익 차이 — 델타와 블록 부트스트랩 CI."""
    base = {e["r"].get("id"): e for e in entries_base if e.get("entered") and e["r"].get("matured")}
    pairs = []
    for e in entries_arm:
        i = e["r"].get("id")
        if not (e.get("entered") and e["r"].get("matured")) or i not in base:
            continue
        pairs.append((float(e["r"].get("pnl_pct") or 0.0) - float(base[i]["r"].get("pnl_pct") or 0.0),
                      str(e["r"].get("day_kst"))))
    if not pairs:
        return {"n_pairs": 0, "delta_pp": None, "ci95_block": [None, None]}
    xs = [p[0] for p in pairs]
    rnd = random.Random(89)
    means = []
    if len(xs) >= 20:
        for _ in range(2000):
            s = 0.0
            nb = max(1, len(xs) // 10)
            for _ in range(nb):
                i = rnd.randrange(0, len(xs) - 10 + 1)
                s += sum(xs[i:i + 10])
            means.append(s / (nb * 10))
        means.sort()
    return {"n_pairs": len(pairs), "delta_pp": round(sum(xs) / len(xs), 4),
            "ci95_block": ([round(means[int(0.025 * len(means))], 4), round(means[int(0.975 * len(means)) - 1], 4)]
                           if means else [None, None]),
            "note": "짝지은 차이(같은 신호 id). 20쌍 미만이면 CI 는 null(추정 금지)."}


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


def measure(state, since=REGISTERED_AT, label="run", write=False):
    state = Path(state)
    rows, ledger = load_gen3()
    elig = [r for r in rows if str(r.get("decision_at") or r.get("first_seen_at") or "") >= str(since)]
    enr = enrich(elig)
    live_ok = [r for r in enr if is_usable(r)]
    store = load_store(state)
    merged = merge_store(store, [r for r in enr if r.get("id")])
    usable = [r for r in merged.values() if is_usable(r)
              and str(r.get("decision_at") or "") >= str(since)]
    unverified = [r for r in enr if not r.get("receipt_verified")]
    now_ts = int(datetime.now(KST).timestamp())
    stale = [r for r in usable if not r.get("matured")
             and (r.get("entry_ts_epoch") or 0) + (HOLD_MIN + 15) * 60 < now_ts]
    arms = {arm: simulate(usable, arm) for arm in ("A", "B", "C")}
    mets = {arm: metrics(v) for arm, v in arms.items()}
    # ── 89차 추가 팔 — R2 와 **같은 회차·같은 후보 풀·같은 예산/비용**, 다른 규칙만 2개 더 건다.
    #   단, D·E 의 분모는 **사전등록 시각(19:51:20) 이후 신호**만 — 그 전 후보는 사후 선택이므로 센다.
    usable_cand = [r for r in usable if str(r.get("decision_at") or "") >= CANDIDATE_SINCE]
    cand_arms = {name: simulate_filter(usable_cand, name) for name in CANDIDATE_ARMS}
    cand_mets = {name: dict(metrics(v), entered=sum(1 for e in v if e.get("entered")),
                            blocked=block_counts(v),
                            cooldown_skipped=sum(1 for e in v if e.get("cooldown")))
                 for name, v in cand_arms.items()}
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
    # 89차 추가 팔의 판정 — 성숙/블록은 각 팔의 체결 기준으로 따로 센다(같은 분모 금지).
    cand_days = 0
    if usable_cand:
        _d0 = min(r["day_kst"] for r in usable_cand)
        cand_days = (datetime.strptime(datetime.now(KST).strftime("%Y-%m-%d"), "%Y-%m-%d")
                     - datetime.strptime(_d0, "%Y-%m-%d")).days + 1
    cand_j = {}
    for name in ("D_GAP_LE_0", "E_LOW_TURNOVER_ONLY_R1"):
        _n = sum(1 for e in cand_arms[name] if e.get("entered") and e["r"].get("matured"))
        _bl = blocks(cand_arms[name])
        cand_j[name] = verdict_candidate(cand_mets[name],
                                         cand_mets["D_GAP_LE_0"] if name.startswith("E") else mets["A"],
                                         _n, len(_bl), cand_days, name)
        cand_j[name]["blocks_per_day"] = _bl
        cand_j[name]["baseline"] = ("D_GAP_LE_0" if name.startswith("E") else "A_baseline")
    turnover_effect = dict(paired_delta(cand_arms["E_LOW_TURNOVER_ONLY_R1"], cand_arms["D_GAP_LE_0"]),
                           **_cmp_means(cand_mets["E_LOW_TURNOVER_ONLY_R1"], cand_mets["D_GAP_LE_0"],
                                        "E_LOW_TURNOVER_ONLY_R1", "D_GAP_LE_0"))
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
    # ── 89차 후속 F팔(EARLY_CAPTURE_R1) — 같은 회차·같은 DB, 자기 저장소에 따로 쌓고 자기 규칙으로 판정한다.
    early = None
    timing_gen3 = None
    if EARLY is not None:
        try:
            a_rows = [{"symbol": e["r"].get("symbol"), "entry_ts_epoch": e["r"].get("entry_ts_epoch")}
                      for e in arms["A"] if e.get("entered") and e["r"].get("entry_ts_epoch")]
            _reg = EARLY.ep_of(EARLY.REGISTERED_AT) or 0
            a_rows = [x for x in a_rows if int(x["entry_ts_epoch"]) >= _reg]
            _c = sqlite3.connect("file:%s?mode=ro" % UPDB, uri=True, timeout=30)
            _c.execute("PRAGMA busy_timeout=30000")
            try:
                g3_cap = EARLY.capture_of_entries(a_rows, state, _c)
                early, _ = EARLY.measure(state, now_ts, gen3_metrics=mets["A"],
                                         gen3_capture=g3_cap, write=write, con=_c)
                # 2026-11-26 #19217: GEN3(A팔) 진입도 같은 정의로 ①급등 전/②급등 시점·이후/③수신확인 분해.
                _cache = EARLY._capture_cache_load(state)
                try:
                    _r2 = int(datetime.fromisoformat(str(since)[:19]).replace(tzinfo=KST).timestamp())
                except Exception:
                    _r2 = 0
                a_ent = [{"symbol": r.get("symbol"), "entry_ts_epoch": r.get("entry_ts_epoch"),
                          "pnl_pct": r.get("pnl_pct"), "matured": r.get("matured"),
                          "recv_verified": r.get("receipt_verified"),
                          "expected_upside_pct": r.get("expected_upside_pct"),
                          "expected_upside_state": r.get("expected_upside_state")}
                         for e in arms["A"] if e.get("entered") for r in [e["r"]]
                         if r.get("entry_ts_epoch") and int(r["entry_ts_epoch"]) >= _r2]
                timing_gen3 = EARLY.timing_of_entries(a_ent, state, _c, cache=_cache)
                timing_gen3["basis"] = "A_baseline(GEN3) 진입 중 R2 사전등록 이후"
            finally:
                _c.close()
        except Exception as exc:
            early = {"error": "%s:%s" % (type(exc).__name__, exc)}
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
           "candidates": {
               "prereg": str(PREREG_LOW_TURNOVER),
               "since": CANDIDATE_SINCE,
               "n_pool": len(usable_cand),
               "n_pre_registration_excluded": len(usable) - len(usable_cand),
               "rules": {"gap_le_pct": GAP_LE_PCT, "turnover_max_krw": TURNOVER_MAX_KRW,
                         "turnover_threshold_source": "89차 P1 표본 1,232건의 60분 거래대금 중앙값(8,886만원)"},
               "arms": cand_mets, "judgement": cand_j,
               "turnover_effect_vs_gap_le_0": turnover_effect,
               "budget_note": ("D·E 는 B_refill 과 같은 슬롯 의미(조건 탈락은 예산을 쓰지 않고 다음 후보가 채움). "
                               "두 팔 모두 하루 체결 20건 상한·30분 쿨다운·왕복 0.1999% 동일.")},
           "diagnosis": diagnose(len(rows), enr, usable, entered["B"], len(cancelled), ledger, now_ts),
           "sim_semantics": SIM_SEMANTICS,
           "judgement": v,
           "early_capture": early,
           "entry_timing": {"GEN3": timing_gen3,
                            "EARLY_CAPTURE_R1": (early or {}).get("entry_timing") if isinstance(early, dict) else None,
                            "definition": (EARLY.TIMING_DEF if EARLY is not None else None),
                            "note": ("①급등 시작 전 진입/②급등 시점·이후 진입/③수신시각 확인을 따로 센다. "
                                     "합은 전체 진입과 같고, 채점 전 진입은 unmeasured 로 둔다(0으로 계상하지 않음). "
                                     "판단 시점 예상 상승률은 이 장부에 없으므로 unmeasured(NULL)이다.")},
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

    # ── 89차 추가 팔(D_GAP_LE_0 · E_LOW_TURNOVER_ONLY_R1) 기계 검증 ───────────────
    def mk2(i, day, gap, tv, pnl, sym=None):
        return {"id": "U%03d" % i, "symbol": sym or ("KRW-V%03d" % i), "day_kst": day,
                "decision_epoch": 1000 + i * 60, "decision_at": iso(1795000000 + i * 60),
                "gap_pct": gap, "cancel": gap > GAP_CANCEL_PCT, "matured": True, "pnl_pct": pnl,
                "receipt_verified": True, "entry_ts_epoch": 1795000000 + i * 60,
                "turnover_60m_krw": tv, "mfe_pct": abs(pnl)}
    rows2 = []
    for d in range(12):
        day = "2026-03-%02d" % (d + 1)
        for k in range(20):
            gap = -0.10 if k % 2 == 0 else 0.10
            tv = 5e7 if (k // 2) % 2 == 0 else 5e8
            pnl = 1.0 if (gap <= 0 and tv <= TURNOVER_MAX_KRW) else -0.5
            rows2.append(mk2(d * 20 + k, day, gap, tv, pnl))
    rows2.append(mk2(9999, "2026-03-01", -0.10, None, 2.0))     # 거래대금 미측정
    D = simulate_filter(rows2, "D_GAP_LE_0")
    E = simulate_filter(rows2, "E_LOW_TURNOVER_ONLY_R1")
    d_ent = {e["r"]["id"] for e in D if e["entered"]}
    e_ent = {e["r"]["id"] for e in E if e["entered"]}
    ok["D_only_gap_le_0"] = all(float(e["r"]["gap_pct"]) <= 0 for e in D if e["entered"])
    ok["D_budget_20"] = all(sum(1 for e in D if e["entered"] and e["r"]["day_kst"] == dd) <= 20
                            for dd in {e["r"]["day_kst"] for e in D})
    ok["E_subset_of_D"] = e_ent <= d_ent
    ok["E_both_conditions"] = all(float(e["r"]["gap_pct"]) <= 0 and float(e["r"]["turnover_60m_krw"]) <= TURNOVER_MAX_KRW
                                  for e in E if e["entered"])
    ok["E_blocks_high_turnover"] = sum(1 for e in E if e.get("blocked") == "turnover_gt_max") > 0
    ok["E_missing_turnover_not_entered"] = "U999" not in e_ent and any(
        e.get("blocked") == "turnover_missing" for e in E)
    _mD, _mE = metrics(D), metrics(E)
    ok["E_mean_better_in_fixture"] = _mE["mean_pct"] > _mD["mean_pct"]
    _vD = verdict_candidate(_mD, mets["A"], _mD["n"], 10, 12, "D_GAP_LE_0")
    ok["candidate_needs_200_and_10"] = _vD["verdict"] in ("running", "hold") and _vD["n_matured"] < 200
    # 수신 영수증 검증 — 미검증·갭 결측은 측정 대상에서 빠진다
    ok["unverified_excluded"] = (is_usable({"receipt_verified": False, "gap_pct": 0.1}) is False
                                 and is_usable({"receipt_verified": True, "gap_pct": None}) is False
                                 and is_usable({"receipt_verified": True, "gap_pct": -0.1}) is True)

    # F팔(89차 후속 EARLY_CAPTURE_R1) 기계 검증 — 자격·판정 게이트
    if EARLY is not None:
        try:
            for k, v in EARLY.checks().items():
                ok["F_" + k] = v
            # 2026-11-26 #19217: ①/② 분해·예상 상승률 미측정 필드가 F모듈과 이 러너에 함께 존재
            ok["timing_api_present"] = (callable(getattr(EARLY, "entry_timing", None))
                                        and callable(getattr(EARLY, "timing_of_entries", None)))
            ok["upside_store_fields"] = all(k in STORE_FIELDS for k in
                                            ("expected_upside_pct", "expected_upside_state",
                                             "horizon_min", "horizon_state"))
            _t = EARLY.entry_timing([{"capture_hit": True, "capture_onset_ep": 900,
                                      "entry_ts_epoch": 600, "matured": False, "pnl_pct": None,
                                      "recv_verified": True}])
            ok["timing_split_counts"] = (_t["pre_onset"]["n"] == 1 and _t["n_entries"] == 1
                                         and _t["receipt"]["verified"] == 1)
        except Exception as exc:
            ok["F_selftest_error"] = False
            print("F selftest error:", type(exc).__name__, exc, file=sys.stderr)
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
    res, merged = measure(state, since=a.since, label=("dry" if a.dry_run else "run"), write=a.run)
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
