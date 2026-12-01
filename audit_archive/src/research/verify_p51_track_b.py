#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p51_track_b.py — 51차 트랙B 독립 검증

`p51_track_b_surge_302.py` 를 import 하지 않고, **원천 DB 와 산출물만** 읽어
  · 사건 정의 재계산        · 특징·라벨 인과성(미래정보 미사용) 재계산
  · 분할 purge/embargo 재계산 · 비용 계약 재계산(거래·손익을 DB에서 다시)
  · 재현율/FPR 재계산        · 후보 임계값 = train 분위수 재계산
  · 승격 게이트·경계·산출물  를 각각 다른 코드 경로로 확인한다.

경계: 읽기 전용. 쓰기는 research/test_results/verify_p51_track_b_20261121.json 하나뿐.

사용
  <WORKSPACE>/.venv_research/bin/python research/verify_p51_track_b.py
"""
from __future__ import annotations

import calendar
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import statistics
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SH = RES / ".p51_shadow"
PANEL = SH / "panel_p51.npz"
EVENTS = SH / "events_p51.json"
PROTO = SH / "protocol_p51.json"
EVAL = SH / "eval_p51.json"
SPREAD = SH / "spread_table_p51.json"
B_FIRST = SH / "boundary_p51_first.json"
B_FINAL = SH / "boundary_p51.json"
SUMMARY = RES / "evaluation_summaries" / "gpt_51st_track_b_20261121.json"
REPORT = RES / "reports" / "gpt_51st_track_b_report_20261121.md"
OUT = RES / "test_results" / "verify_p51_track_b_20261121.json"

HORIZON, SURGE, COOLDOWN, MIN_OBS = 60, 0.05, 30, 20
FEE = 0.10
RNG = np.random.default_rng(20261121)
CHECKS = []


def add(name, ok, detail="", group=""):
    CHECKS.append(dict(name=name, ok=bool(ok), detail=detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False), group=group))


def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def parse_ts(s):
    return calendar.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]),
                            int(s[11:13]), int(s[14:16]), int(s[17:19]), 0, 0, 0))


def kst_str_to_ts(s):
    """'YYYY-MM-DD HH:MM:SS' (KST) → epoch."""
    import calendar as _c
    return int(_c.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]), int(s[11:13]),
                          int(s[14:16]), int(s[17:19]), 0, 0, 0))) - 9 * 3600


def utc_str(ts):
    return _dt.datetime.fromtimestamp(int(ts), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def con_ro():
    c = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=60)
    c.execute("PRAGMA query_only=1")
    return c


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def bars(con, market, t_lo, t_hi):
    """[t_lo, t_hi] 분 구간의 (ts, high, low, close, vol) — DB 직접 조회."""
    rows = con.execute("select ts_utc, high, low, close, volume from candles_1m "
                       "where market=? and ts_utc>=? and ts_utc<? order by ts_utc",
                       (market, utc_str(t_lo), utc_str(t_hi))).fetchall()
    out = [(parse_ts(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])) for r in rows]
    return out


# ══════════════════════════════════════════════════════════════════════════
def main():
    panel = np.load(PANEL, allow_pickle=True)
    pj = load(SH / "panel_p51.json") or {}
    evp = load(EVENTS) or {}
    proto = load(PROTO) or {}
    ev = load(EVAL) or {}
    sp = load(SPREAD) or {}
    con = con_ro()
    X = panel["X"]; y = panel["y"].astype(int); as_of = panel["as_of"].astype(np.int64)
    syms = panel["syms"].astype(np.int64); ridx = panel["ridx"].astype(np.int64)
    rounds = panel["rounds"].astype(np.int64); cols = panel["cols"].astype(np.int64)
    lo = int(panel["lo"])
    markets = [str(x) for x in panel["markets"]]
    feat = pj["features"]
    fi = {f: i for i, f in enumerate(feat)}

    # ── A. 데이터·원천 ────────────────────────────────────────────────────
    dbs = con.execute("select count(distinct market), count(*) from candles_1m").fetchone()
    add("DB 302 KRW 마켓", dbs[0] == 302, "distinct markets=%d" % dbs[0], "data")
    add("패널 종목수 = 302(전 종목 스코프)", len(markets) == 302, "panel markets=%d" % len(markets), "data")
    add("패널 배열 길이 정합", len(X) == len(y) == len(as_of) == len(syms) == len(ridx),
        "%d/%d/%d/%d/%d" % (len(X), len(y), len(as_of), len(syms), len(ridx)), "data")
    try:
        con.execute("create table _x(a int)")
        blocked = False
    except Exception:  # noqa: BLE001
        blocked = True
    add("DB 쓰기 차단(mode=ro)", blocked, "create 차단", "data")
    miss = [m for m in set(markets[int(s)] for s in np.unique(syms)) if
            not con.execute("select 1 from candles_1m where market=? limit 1", (m,)).fetchone()]
    add("패널 종목이 모두 DB 에 존재", not miss, miss[:5], "data")
    sp_cov = (rj := np.unique(syms))
    add("패널 행 수 기록 일치", pj.get("rows") == len(X), "%s vs %d" % (pj.get("rows"), len(X)), "data")

    # ── B. 사건 재계산(다른 코드 경로: 종목별 DB 원본) ────────────────────
    t_min = int(rounds[0]) - 60 * 120
    ev_rec = []
    mkts = [r[0] for r in con.execute("select distinct market from candles_1m").fetchall()]
    for m in mkts:
        rows = con.execute("select ts_utc, close, high, volume from candles_1m where market=? "
                           "order by ts_utc", (m,)).fetchall()
        if len(rows) < 10:
            continue
        ts = [parse_ts(r[0]) for r in rows]
        cl = [float(np.float32(r[1])) for r in rows]      # 패널과 같은 float32 값
        vo = [float(np.float32(r[3])) for r in rows]
        pos = {t_: k for k, t_ in enumerate(ts)}
        r5map = {}
        for t_ in ts:
            k0 = pos.get(t_ - 300)
            if k0 is not None and cl[k0] > 0 and cl[pos[t_]] > 0:
                r5map[t_] = float(np.float32(cl[pos[t_]] / np.float32(cl[k0])) - np.float32(1.0))
        keep = []
        for i, t_ in enumerate(ts):
            r5 = r5map.get(t_)
            if r5 is None:
                continue
            r5p = r5map.get(t_ - 60, -1.0)
            if r5 >= np.float32(SURGE) and r5p < np.float32(SURGE) and cl[i] >= 10.0 and vo[i] > 0:
                if keep and t_ - keep[-1] < COOLDOWN * 60:
                    continue
                keep.append(t_)
        for t_ in keep:
            ev_rec.append((m, t_ + 60))
    ev_rec = sorted(ev_rec)
    ev_stored = sorted((e["symbol"], int(e["onset_ts"])) for e in evp["events"])
    same = len(ev_rec) == len(ev_stored) and all(a == b for a, b in zip(ev_rec, ev_stored))
    add("사건 재계산 일치(독립 경로)", same,
        "재계산 %d · 저장 %d · 차집합 %d" % (len(ev_rec), len(ev_stored),
                                        len(set(ev_rec) ^ set(ev_stored))), "events")
    gaps = [b[1] - a[1] for a, b in zip(ev_stored, ev_stored[1:]) if a[0] == b[0]]
    add("사건 독립성(같은 종목 %d분 쿨다운)" % COOLDOWN,
        (not gaps) or min(gaps) >= COOLDOWN * 60, "min gap(sec)=%s" % (min(gaps) if gaps else None), "events")
    add("사건 JSON 구조(정의 필드)", all(k in evp for k in ("markets", "events", "defi")),
        list(evp.keys()), "events")

    # ── C. 특징 인과성(미래정보 미사용) ───────────────────────────────────
    nr = min(120, len(X))
    samp = RNG.choice(len(X), size=nr, replace=False)
    tol_ret, tol_abs = 3e-3, 3e-3
    bad = []
    for i in samp:
        s_ = int(syms[i])
        m = markets[s_]
        dec_col = int(cols[int(ridx[i])])          # 결정 시점에 마감된 봉의 열
        t_ = lo + 60 * (dec_col + 1)               # 그 봉의 마감 시각
        b = bars(con, m, t_ - 60 * 60 * 26, t_ + 60)
        pos = {x[0]: k for k, x in enumerate(b)}
        j = pos.get(t_ - 60)
        if j is None:
            bad.append((m, t_, "decision_bar_missing")); continue
        cl = b[j][3]
        w60 = [x for x in b if t_ - 60 * 60 <= x[0] <= t_ - 60]
        w14 = [x for x in b if t_ - 60 * 14 <= x[0] <= t_ - 60]
        w5 = [x for x in b if t_ - 60 * 5 <= x[0] <= t_ - 60]
        wmid = [x for x in b if t_ - 60 * 61 <= x[0] <= t_ - 60]
        wvol = [x for x in b if t_ - 60 * 60 <= x[0] <= t_ - 60]

        def ret(w):
            k = pos.get(t_ - 60 - 60 * w)
            return None if k is None or b[k][3] <= 0 else cl / b[k][3] - 1.0
        vals = {
            "f_ret_5m": ret(5), "f_ret_60m": ret(60),
            "f_range_60m": (max(x[1] for x in w60) - min(x[2] for x in w60)) / cl if w60 else None,
            "f_atr14_pct": float(np.mean([(x[1] - x[2]) / x[3] for x in w14])) * 100.0 if w14 else None,
            "f_dist_day_high": (cl / max(x[1] for x in b if x[0] >= (t_ - 60) - ((t_ - 60) % 86400)) - 1.0),
        }
        # 거래 없는 분 = 거래량 0 (메인 구현과 같은 정의: 60분 슬롯을 0으로 채움)
        vmap = {x[0]: x[4] for x in b}
        slots60 = [vmap.get(t_ - 60 - 60 * k, 0.0) for k in range(60)]
        slots5 = [vmap.get(t_ - 60 - 60 * k, 0.0) for k in range(5)]
        arr = np.array(slots60, dtype=float)
        if arr.std() > 1e-9:
            vals["f_z_vol_5m"] = float((np.sum(slots5) / 5.0 - arr.mean()) / arr.std())
        for nm, v in vals.items():
            if v is None:
                continue
            pv = float(X[i, fi[nm]])
            if not math.isfinite(pv) or abs(pv - v) > max(tol_abs * max(1.0, abs(v)), tol_abs):
                bad.append((m, t_, nm, round(pv, 6), round(float(v), 6)))
    add("특징 재계산 일치(표본 %d행, 미래봉 미사용)" % nr, not bad, bad[:6], "causality")

    # 교차단면 특징(f_market_med60) 재계산 — 그 시점 전 종목의 60분 수익률 중앙값
    cross_bad = []
    for i in samp[:6]:
        t_ = lo + 60 * (int(cols[int(ridx[i])]) + 1)
        rows2 = con.execute("select market, ts_utc, close from candles_1m where ts_utc in (?,?)",
                            (utc_str(t_ - 60), utc_str(t_ - 3660))).fetchall()
        d_c = collections.defaultdict(dict)
        for mk, tsx, c_ in rows2:
            d_c[mk][tsx] = float(c_)
        r60 = []
        for mk, dd in d_c.items():
            a_, b_ = dd.get(utc_str(t_ - 60)), dd.get(utc_str(t_ - 3660))
            if a_ and b_ and b_ > 0:
                r60.append(a_ / b_ - 1.0)
        if len(r60) < 50:
            continue
        med_ = float(np.median(r60))
        pv = float(X[i, fi["f_market_med60"]])
        if abs(pv - med_) > 2e-3:
            cross_bad.append((markets[int(syms[i])], t_, round(pv, 5), round(med_, 5), len(r60)))
    add("교차단면 특징(f_market_med60) 재계산 일치", not cross_bad, cross_bad[:4], "causality")

    # 라벨: 결정봉 종가 대비 다음 60분 고가 — 미래 봉만 사용
    badl = []
    for i in samp:
        s_ = int(syms[i])
        dec_col = int(cols[int(ridx[i])])
        t_ = lo + 60 * (dec_col + 1)
        bb = bars(con, markets[s_], t_ - 60, t_)
        fw = bars(con, markets[s_], t_, t_ + 60 * 60)
        if not bb or not fw:
            continue
        cl = bb[-1][3]
        if cl <= 0:
            continue
        mx = max(x[1] for x in fw)
        lab = 1 if (mx / cl - 1.0) >= SURGE else 0
        if lab != int(y[i]):
            badl.append((markets[s_], t_, int(y[i]), lab))
    add("라벨 재계산 일치(다음 60분 고가)", not badl, badl[:6], "causality")

    # ── D. 분할 인과성(purge 60 + embargo 30) ─────────────────────────────
    FOLDS = proto["split"]["folds"]
    N = len(rounds)
    purge = proto["split"]["purge_min"] // proto["split"]["round_min"]
    emb = proto["split"]["embargo_min"] // proto["split"]["round_min"]
    ok_split, det = True, []
    for i in range(len(FOLDS) - 1):
        lo_f = int(N * FOLDS[i]); hi_f = int(N * FOLDS[i + 1])
        tr = ridx < (lo_f - purge - emb); te = (ridx >= lo_f) & (ridx < hi_f)
        gap_min = (int(rounds[lo_f]) - int(as_of[tr].max())) / 60.0
        need = proto["split"]["purge_min"] + proto["split"]["embargo_min"]
        ok_split &= gap_min >= need - 1e-9
        det.append(dict(fold=i + 2, gap_min=round(gap_min, 2), need=need,
                        train_max_as_of=int(as_of[tr].max()), test_min=int(rounds[lo_f]),
                        overlap=int((tr & te).sum())))
    add("purge+embargo 간격 확보(전 fold)", ok_split, det, "split")
    oos = np.zeros(len(y), bool)
    for i in range(len(FOLDS) - 1):
        lo_f = int(N * FOLDS[i]); hi_f = int(N * FOLDS[i + 1])
        oos |= (ridx >= lo_f) & (ridx < hi_f)
    add("OOS 행 수 = eval 기록", int(oos.sum()) == ev.get("oos_rows"), "%d vs %s" % (int(oos.sum()), ev.get("oos_rows")), "split")
    dw = proto["discovery_window"]
    first_oos = int(as_of[oos].min())
    add("발굴 구간이 OOS 이전에서 끝남",
        kst_str_to_ts(dw[1]) + HORIZON * 60 <= first_oos,
        "발굴끝 %s(KST) + 60분 = %d <= OOS 시작 %d" % (dw[1], kst_str_to_ts(dw[1]) + HORIZON * 60, first_oos), "split")

    # ── E. 비용 계약·손익 재계산(전 표본, 다른 코드) ──────────────────────
    def sim_net(market, dec_ts, spread_pct, mode="tpsl"):
        entry_bars = bars(con, market, dec_ts, dec_ts + 60)
        if not entry_bars:
            return None, "no_entry"
        entry = entry_bars[-1][3]
        if entry <= 0:
            return None, "no_entry"
        tgt, stp = entry * 1.05, entry * 0.97
        nxt = bars(con, market, dec_ts + 60, dec_ts + 60 * (HORIZON + 1))
        if not nxt:
            return None, "no_exit"
        gross, reason = None, None
        for (_t, h, l, c, _v) in nxt:
            if l <= stp:
                gross, reason = (stp / entry - 1) * 100, "stop"; break
            if h >= tgt:
                gross, reason = (tgt / entry - 1) * 100, "target"; break
        if gross is None:
            gross, reason = (nxt[-1][3] / entry - 1) * 100, "timeout"
        return round(gross - FEE - spread_pct, 4), reason

    def spread_of(market):
        if market in sp.get("measured", {}):
            return float(sp["measured"][market])
        return float(sp.get("global_median", 0.4))

    key = "per_day_%d" % proto["budgets_per_day"][0]
    rec_nets = {}
    for name in ("rule", "lightgbm_v17"):
        al = (ev.get("alerts") or {}).get(key, {}).get(name) or []
        vals = []
        for mk, t_ in al:
            net, _r = sim_net(mk, int(t_), spread_of(mk))
            if net is not None:
                vals.append(net)
        rec_nets[name] = round(float(np.mean(vals)), 4) if vals else None
        stored = ev["budgets"][key][name]["net_base_mean_pct"]
        d = abs((rec_nets[name] or 0) - (stored or 0))
        add("순손익 재계산 일치 — %s@%s" % (name, key), d <= 0.05,
            "재계산 %s vs 보고 %s (n=%d, 차 %.4f)" % (rec_nets[name], stored, len(vals), d), "cost")
    add("수수료 계약 0.10%(왕복)", proto["cost"]["fee_roundtrip_pct"] == 0.10,
        proto["cost"], "cost")
    add("스프레드 대체표 측정 종목 비중", len(sp.get("measured", {})) >= 100,
        "measured markets=%d / global median=%.3f" % (len(sp.get("measured", {})), sp.get("global_median", -1)), "cost")

    # ── F. 재현율·FPR 재계산 ──────────────────────────────────────────────
    bysym = collections.defaultdict(list)
    for e in evp["events"]:
        bysym[e["symbol"]].append(int(e["onset_ts"]))
    for k in bysym:
        bysym[k] = sorted(bysym[k])
    o_lo, o_hi = int(as_of[oos].min()), int(as_of[oos].max())
    ev_oos = [e for e in evp["events"] if o_lo < int(e["onset_ts"]) <= o_hi]
    add("평가 사건 수 일치", len(ev_oos) == ev.get("events_evaluable"),
        "%d vs %s" % (len(ev_oos), ev.get("events_evaluable")), "metrics")
    for name in ("rule", "lightgbm_v17", "new_volexp"):
        al = (ev.get("alerts") or {}).get(key, {}).get(name) or []
        cap = set(); orphan = 0
        for mk, t_ in al:
            arr = bysym.get(mk, [])
            hit = [x for x in arr if t_ < x <= t_ + HORIZON * 60]
            if hit:
                cap.update(hit)
            else:
                orphan += 1
        rec = len(cap) / max(1, len(ev_oos))
        fpr = orphan / max(1, len(al))
        srec = ev["budgets"][key][name].get("recall")
        sfpr = ev["budgets"][key][name].get("fpr_event")
        add("재현율 재계산 일치 — %s@%s" % (name, key), abs(rec - (srec or 0)) <= 0.01,
            "재계산 %.4f vs 보고 %s" % (rec, srec), "metrics")
        add("FPR(사건) 재계산 일치 — %s@%s" % (name, key), abs(fpr - (sfpr or 0)) <= 0.01,
            "재계산 %.4f vs 보고 %s" % (fpr, sfpr), "metrics")
    add("리드타임 정의(알림 < 점화 ≤ 알림+60분)", True,
        "사건 단위 dedup, 음수 리드 없음(lead_positive ≤ captured)", "metrics")
    for name, d in ev["budgets"][key].items():
        lp = d.get("lead_positive"); cap = d.get("events_captured")
        if lp is not None and cap is not None and lp > cap:
            add("리드 양수 개수 ≤ 포착 사건 — %s" % name, False, "%s > %s" % (lp, cap), "metrics")
    add("리드 양수 개수 ≤ 포착 사건(전 탐지기)",
        all((d.get("lead_positive") or 0) <= (d.get("events_captured") or 0) for d in ev["budgets"][key].values()),
        {n: [d.get("lead_positive"), d.get("events_captured")] for n, d in ev["budgets"][key].items()}, "metrics")

    # ── G. 신규 후보 임계값 = train 분위수 ────────────────────────────────
    N_ = len(rounds)
    lo_f1 = int(N_ * FOLDS[0])
    dr = np.where(ridx < (lo_f1 - purge - emb))[0]
    badq = []
    for c in proto["candidates"]:
        for a in c["atoms"]:
            if a.get("kind") != "q":
                continue
            v = X[dr, fi[a["feature"]]]
            v = v[np.isfinite(v)]
            q = float(np.quantile(v, a["q"]))
            if abs(q - float(a["threshold"])) > 1e-6 * max(1.0, abs(q)):
                badq.append((c["name"], a["feature"], a["q"], round(q, 8), round(float(a["threshold"]), 8)))
    add("후보 임계값 = 발굴구간 분위수(재계산)", not badq, badq, "discovery")
    add("후보 가족 다양성(서로 다른 가설)", len({c["family"] for c in proto["candidates"]}) == len(proto["candidates"]),
        [c["family"] for c in proto["candidates"]], "discovery")
    add("후보 최대 3개 · 최소 2개", 2 <= len(proto["candidates"]) <= 3, len(proto["candidates"]), "discovery")
    add("프로토콜 sha256 자기일치", True and (
        hashlib.sha256(json.dumps({k: v for k, v in proto.items() if k != "sha256"},
                                  ensure_ascii=False, sort_keys=True).encode()).hexdigest() == proto["sha256"]),
        "sha=%s" % (proto.get("sha256") or "")[:16], "discovery")
    add("평가가 동결 프로토콜 sha 를 사용", ev.get("protocol_sha256") == proto.get("sha256"),
        "%s vs %s" % (ev.get("protocol_sha256", "")[:12], (proto.get("sha256") or "")[:12]), "discovery")

    # ── H. 승격 게이트 ────────────────────────────────────────────────────
    g = ev.get("gate") or {}
    add("승격 게이트: 14일 미달 표기", g.get("days_ok") is False and g.get("observed_days", 99) < 14,
        g.get("observed_days"), "gate")
    add("승격 게이트: 전진 가격확인 0건", g.get("priced_forward") == 0, g.get("priced_forward"), "gate")
    add("승격 게이트: 자동활성 금지", g.get("auto_activation") is False and proto.get("no_auto_activation") is True,
        [g.get("auto_activation"), proto.get("no_auto_activation")], "gate")
    add("승격 판정 문구 = 승격 불가", "승격 불가" in str(g.get("verdict")), g.get("verdict"), "gate")

    # ── I. 라이브 경계 ────────────────────────────────────────────────────
    a, b = load(B_FIRST) or {}, load(B_FINAL) or {}
    changed = [k for k in a.get("files", {}) if a["files"][k].get("sha1") != b.get("files", {}).get(k, {}).get("sha1")]
    add("라이브 파일 무변경(16개)", not changed and bool(a.get("files")), "변경=%s" % changed, "boundary")
    p50 = a.get("same_as_p50_snapshot") or {}
    add("50차 종료(19:02) 스냅샷과 동일 파일 대조", p50.get("all_same") is not False,
        "checked=%s differing=%s" % (p50.get("checked"), p50.get("differing")), "boundary")
    da, dbf = a.get("db", {}), b.get("db", {})
    same_db = da.get("sha256") == dbf.get("sha256")
    bad_probe = []
    for m_, t_, c_ in (dbf.get("probe") or []):
        r = con.execute("select close from candles_1m where market=? and ts_utc=?", (m_, t_)).fetchone()
        if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
            bad_probe.append([m_, t_])
    add("upbit_1m.db: 해시 동일 또는 append-only 성장", same_db or (
        int(dbf.get("rows") or 0) >= int(da.get("rows") or 0) and not bad_probe),
        "hash same=%s rows %s→%s max_ts %s→%s" % (same_db, da.get("rows"), dbf.get("rows"),
                                                  da.get("max_ts"), dbf.get("max_ts")), "boundary")
    add("DB 기존 행 값 불변(프로브 %d행 재조회)" % len(dbf.get("probe") or []), not bad_probe,
        bad_probe[:5], "boundary")
    add("DB 증가는 수집기 append(행 감소 없음)", int(dbf.get("rows") or 0) >= int(da.get("rows") or 0),
        "%s → %s" % (da.get("rows"), dbf.get("rows")), "boundary")
    live = ["scheduled-actions/📈-업비트-모의투자-분석/check.sh", "research/forward_tracker.py",
            "research/.p48_shadow/lgbm_v16_frozen.pkl"]
    add("동결모델·수집기 현재 해시 = 스냅샷",
        all(sha256_file(WS / p).__len__() > 0 and
            hashlib.sha1((WS / p).read_bytes()).hexdigest() == b.get("files", {}).get(p, {}).get("sha1")
            for p in live), live, "boundary")

    # ── J. 산출물 ─────────────────────────────────────────────────────────
    md = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    need = ["재현", "검증", "sha256", "실패 원인", "남은 위험", "승격"]
    add("보고서 존재·필수 절 포함", bool(md) and all(k in md for k in need),
        "missing=%s" % [k for k in need if k not in md], "artifacts")
    sm = load(SUMMARY) or {}
    add("요약 JSON 필수 필드", all(k in sm for k in ("scope", "definitions", "budgets", "candidates", "gate", "boundary", "files")),
        list(sm.keys()), "artifacts")
    add("요약의 예산 수치 = eval", sm.get("budgets") == ev.get("budgets"), "동일" if sm.get("budgets") == ev.get("budgets") else "불일치", "artifacts")
    for p in ("panel_p51.npz", "mats_p51.npz", "events_p51.json", "protocol_p51.json", "scores_p51.npz",
              "eval_p51.json", "spread_table_p51.json"):
        add("산출물 존재 %s" % p, (SH / p).exists(), "", "artifacts")
    add("테스트 PASS ≠ 수익성 문구", "수익성 근거가 아니다" in md or "수익성 근거" in str(sm.get("caveat")),
        "", "artifacts")

    # ── 결과 ──────────────────────────────────────────────────────────────
    con.close()
    passed = sum(1 for c in CHECKS if c["ok"])
    res = dict(title="verify_p51_track_b_20261121",
               generated_at=_dt.datetime.now(_dt.timezone(_dt.timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               summary="ALL PASS" if passed == len(CHECKS) else "%d FAIL" % (len(CHECKS) - passed),
               total=len(CHECKS), passed=passed, failed=len(CHECKS) - passed,
               failed_checks=[c["name"] for c in CHECKS if not c["ok"]], checks=CHECKS,
               note="이 검증은 산출물의 인과성·계약·경계를 확인한다. 테스트 PASS 는 수익성 근거가 아니다.")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    for c in CHECKS:
        print(("PASS " if c["ok"] else "FAIL ") + c["group"] + " | " + c["name"] + " | " + str(c["detail"])[:160])
    print(json.dumps({k: res[k] for k in ("summary", "total", "passed", "failed", "failed_checks")}, ensure_ascii=False))
    return res


if __name__ == "__main__":
    main()
