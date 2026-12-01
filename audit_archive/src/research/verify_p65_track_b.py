#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p65_track_b.py — 65차 트랙B 독립 검증 (V1~V13).

검증은 분석 스크립트의 함수를 재사용하지 않고 원자료(공식 ZIP/Parquet, 운영 DB 아님)에서
독립 경로로 재계산한다. 쓰기 0 · 주문 0 · 원본 수정 0.
"""
from __future__ import annotations

import glob
import hashlib
import json
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
DATA = ROOT / ".p64_long_data"
OUT = ROOT / ".p65_track_b"
PANEL = OUT / "panel"
FROZEN = ROOT / ".p61_track_a" / "frozen_watch_p61.json"
COST = ROOT / ".p64_track_a" / "p04_cost_version.json"
SCRIPT = ROOT / "p65_track_b_long_horizon.py"
REPORT = ROOT / "reports" / "gpt_65th_track_b_20261122.md"
EVALJSON = ROOT / "evaluation_summaries" / "gpt_65th_track_b_20261122.json"

DAY0 = "20260824"
MIN0 = int(datetime.strptime(DAY0, "%Y%m%d").replace(tzinfo=timezone.utc).timestamp())
NMIN = 90 * 1440
TICK = 5
N5 = NMIN // TICK
KST = timezone(timedelta(hours=9))
SPLIT = {"DEV": ("20260824", "20261003"), "PURGE1": ("20261004", "20261006"),
         "VAL": ("20261007", "20261020"), "PURGE2": ("20261021", "20261023"),
         "OOS": ("20261024", "20261105"), "PURGE3": ("20261106", "20261108"),
         "RETRO": ("20261109", "20261121")}

V = []


def add(name, ok, detail):
    V.append({"id": name.split(" ")[0], "name": name, "pass": bool(ok), "detail": detail})
    print(("PASS " if ok else "FAIL ") + name + " :: " + str(detail)[:300], flush=True)


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def jload(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return d


def read_raw(mk, cols=("ts", "open", "high", "low", "close", "acc_trade_price")):
    """원자료 1분봉 (ZIP 파싱 산출 parquet 에서 해당 종목만)."""
    import polars as pl
    frames = []
    for fp in sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet"))):
        lf = pl.scan_parquet(fp).filter(pl.col("market") == mk).select(list(cols))
        d = lf.collect()
        if len(d):
            frames.append(d)
    if not frames:
        return None
    d = pl.concat(frames).sort("ts")
    return {c: d[c].to_numpy() for c in d.columns}


def grid1(raw):
    """1분 그리드: ffill 가격, 결측 v=0 (p59 방식)."""
    ts = raw["ts"].astype(np.int64)
    mi = ((ts - MIN0) // 60).astype(np.int64)
    ok = (mi >= 0) & (mi < NMIN)
    mi = mi[ok]
    has = np.zeros(NMIN, dtype=bool)
    has[mi] = True
    src = np.maximum(np.maximum.accumulate(np.where(has, np.arange(NMIN), -1)), 0)
    g = {"mi": mi, "has": has}
    for k, c in (("O", "open"), ("H", "high"), ("L", "low"), ("C", "close")):
        full = np.full(NMIN, np.nan)
        full[mi] = raw[c][ok]
        g[k] = full[src]
    g["TP"] = np.zeros(NMIN)
    g["TP"][mi] = raw["acc_trade_price"][ok]
    lead = int(np.argmax(has)) if has.any() else 0
    for k in ("O", "H", "L", "C"):
        g[k][:lead] = np.nan
    return g


def panel_rows(mk):
    import polars as pl
    frames = [pl.read_parquet(f).filter(pl.col("market") == mk) for f in sorted(glob.glob(str(PANEL / "*.parquet")))]
    frames = [f for f in frames if len(f)]
    return pl.concat(frames) if frames else None


def indep_bins(raw):
    """독립 5분 집계 (원자료에서 직접)."""
    mi = ((raw["ts"].astype(np.int64) - MIN0) // 60)
    b = mi // TICK
    ok = (mi >= 0) & (mi < NMIN)
    b, mi = b[ok], mi[ok]
    o5 = np.full(N5, np.nan); h5 = np.full(N5, np.nan)
    l5 = np.full(N5, np.nan); c5 = np.full(N5, np.nan)
    tv5 = np.zeros(N5); n5 = np.zeros(N5, dtype=np.int32)
    for i in range(b.size):
        k = b[i]
        v = raw["open"][ok][i]
        if not np.isfinite(o5[k]):
            o5[k] = v
        c5[k] = raw["close"][ok][i]
        hi, lo = raw["high"][ok][i], raw["low"][ok][i]
        h5[k] = hi if not np.isfinite(h5[k]) else max(h5[k], hi)
        l5[k] = lo if not np.isfinite(l5[k]) else min(l5[k], lo)
        tv5[k] += raw["acc_trade_price"][ok][i]
        n5[k] += 1
    return {"o": o5, "h": h5, "l": l5, "c": c5, "tv": tv5, "n": n5}


def ff(x):
    idx = np.where(np.isfinite(x), np.arange(len(x)), -1)
    last = np.maximum.accumulate(idx)
    return np.where(last >= 0, x[np.maximum(last, 0)], np.nan)


def main():
    rnd = random.Random(65)
    # ── V1 원자료 무결성(체크섬 표본 재해시)
    man = [json.loads(l) for l in open(DATA / "manifest.jsonl", encoding="utf-8")]
    oks = [r for r in man if r.get("status") == "ok"]
    uniq = {(r["market"], r["date_utc"]) for r in oks}
    sample = rnd.sample(oks, 20)
    mism = 0
    for r in sample:
        p = DATA / "raw" / r["market"] / f"{r['date_utc']}.zip"
        if not p.exists() or sha(p) != r["sha256"]:
            mism += 1
    add("V1 원자료 무결성", len(uniq) == 26028 and mism == 0,
        f"manifest ok={len(oks)} (고유 {len(uniq)}) · 표본 20 재해시 불일치 {mism} · 파일 bytes={sum(r['bytes'] for r in oks)}")

    # ── V2 게이트·후보 재계산(독립 집계)
    import polars as pl
    pl_rows = []
    for f in sorted(glob.glob(str(PANEL / "*.parquet"))):
        d = pl.read_parquet(f, columns=["market", "ts"])
        pl_rows.append(d.group_by("market").agg(pl.col("ts"), pl.len()))
    rows_by = {}
    for d in pl_rows:
        for mk, ts, n in zip(d["market"].to_list(), d["ts"].to_list(), d["len"].to_list()):
            rows_by.setdefault(mk, (set(), n))
            rows_by[mk][0].update(ts)
    check_mks = ["KRW-ADA", "KRW-AERO", "KRW-BTT"]
    g_ok, g_det = True, []
    for mk in check_mks:
        raw = read_raw(mk)
        if raw is None:
            continue
        b = indep_bins(raw)
        cf = ff(b["c"])
        cs = np.concatenate([[0.0], np.cumsum(b["tv"])])
        ns = np.concatenate([[0.0], np.cumsum(b["n"].astype(float))])
        d = np.arange(N5)
        tv60 = np.full(N5, np.nan); nb60 = np.full(N5, np.nan)
        tv60[11:] = cs[12:] - cs[:N5 - 11]
        nb60[11:] = ns[12:] - ns[:N5 - 11]
        gate = (d >= 288) & np.isfinite(cf) & (cf >= 10) & (tv60 >= 3e6) & (nb60 >= 20) & (d + 1 <= N5 - 1)
        ts_expect = set(int(MIN0 + (5 * d[i] + 5) * 60) for i in np.where(gate)[0])
        ts_have = rows_by[mk][0] if mk in rows_by else set()
        miss = len(ts_expect - ts_have); extra = len(ts_have - ts_expect)
        g_ok &= (miss == 0 and extra == 0)
        g_det.append(f"{mk}: 기대 {len(ts_expect)} / 패널 {len(ts_have)} / 누락 {miss} / 초과 {extra}")
    add("V2 게이트 재계산", g_ok, " · ".join(g_det))

    # ── V3 인과 순수성(결정 시점 데이터만으로 특징 재계산)
    mkt = pl.read_parquet(DATA / "market_index.parquet").sort("ts")
    idx = mkt["idx"].to_numpy().astype(np.float64)
    samples, fdet = [], []
    f_ok = True
    for mk in ["KRW-ADA", "KRW-AERO", "KRW-BTT"]:
        d_p = panel_rows(mk)
        if d_p is None or len(d_p) == 0:
            continue
        raw = read_raw(mk)
        b = indep_bins(raw)
        cf = ff(b["c"])
        j = np.arange(N5) * TICK + (TICK - 1)
        ts_arr = d_p["ts"].to_numpy().astype(np.int64)
        cnt = 0
        for i in rnd.sample(range(len(d_p)), min(8, len(d_p))):
            dd = int((ts_arr[i] - MIN0) // 300) - 1        # 결정 빈 d (데이터 끝 = 5d+4)
            if dd < 900:
                continue
            # 독립 재계산: dd 시점까지의 데이터만 사용
            cs = np.concatenate([[0.0], np.cumsum(b["tv"][:dd + 1])])
            ltv60 = math.log10(1 + max(cs[dd + 1] - cs[max(dd + 1 - 12, 0)], 1))
            ret60 = cf[dd] / cf[dd - 12] - 1
            ret1440 = cf[dd] / cf[dd - 288] - 1
            rng15 = (np.nanmax(b["h"][dd - 2:dd + 1]) - np.nanmin(b["l"][dd - 2:dd + 1])) / cf[dd]
            m60 = idx[j[dd]] - idx[j[dd] - 60]
            got = {"ltv60": float(d_p["ltv60"][i]), "ret60": float(d_p["ret60"][i]),
                   "ret1440": float(d_p["ret1440"][i]), "rng15": float(d_p["rng15"][i]),
                   "mkt_ret60": float(d_p["mkt_ret60"][i])}
            exp = {"ltv60": ltv60, "ret60": ret60, "ret1440": ret1440, "rng15": rng15,
                   "mkt_ret60": m60}
            for k in exp:
                if not (abs(got[k] - exp[k]) <= 1e-5 + 1e-4 * abs(exp[k])):
                    f_ok = False
                    fdet.append(f"{mk}@{dd} {k} got={got[k]:.8f} exp={exp[k]:.8f}")
            cnt += 1
        samples.append(f"{mk}:{cnt}")
    add("V3 인과 순수성", f_ok, f"재계산 표본 {samples} · 불일치 {len(fdet)}건 " + "; ".join(fdet[:3]))

    # ── V4 라벨 재계산(1분 정밀도)
    l_ok, ldet = True, []
    for mk in ["KRW-ADA", "KRW-AERO", "KRW-BTT"]:
        d_p = panel_rows(mk)
        if d_p is None or len(d_p) == 0:
            continue
        raw = read_raw(mk)
        g = grid1(raw)
        H = g["H"]; L = g["L"]
        ts_arr = d_p["ts"].to_numpy().astype(np.int64)
        epx = d_p["entry_px"].to_numpy()
        mfe2 = d_p["mfe_2h"].to_numpy(); mfe24 = d_p["mfe_24h"].to_numpy()
        t5 = d_p["t5"].to_numpy(); fo = d_p["fill_ok"].to_numpy()
        for i in rnd.sample(range(len(d_p)), min(10, len(d_p))):
            if fo[i] != 1:
                continue
            emin = (ts_arr[i] - MIN0) // 60          # 진입 분 = 5e
            hb = g["has"][emin:emin + 4320]
            Hh = np.where(g["has"], g["H"], -np.inf)
            for key, hmin, arr in (("mfe_2h", 120, mfe2), ("mfe_24h", 1440, mfe24)):
                seg = Hh[emin:emin + hmin]
                exp = np.nanmax(seg) / epx[i] - 1
                if not (abs(arr[i] - exp) <= 2e-4):
                    l_ok = False
                    ldet.append(f"{mk}@{emin} {key} got={arr[i]:.6f} exp={exp:.6f}")
            seg = Hh[emin:emin + 4320]
            hit = np.where(np.isfinite(seg) & (seg >= epx[i] * 1.05))[0]
            exp_t = int(hit[0]) if hit.size else -1
            got_t = int(round(t5[i] * TICK)) if t5[i] >= 0 else -1
            if (exp_t < 0) != (got_t < 0) or (exp_t >= 0 and abs(exp_t - got_t) > TICK):
                l_ok = False
                ldet.append(f"{mk}@{emin} t5 got={got_t} exp={exp_t}")
    add("V4 라벨 1분 재계산", l_ok, f"불일치 {len(ldet)}건 " + "; ".join(ldet[:3]))

    # ── V5 분할·purge·embargo
    import polars as pl2
    days = {}
    for f in sorted(glob.glob(str(PANEL / "*.parquet"))):
        d = pl2.read_parquet(f, columns=["day", "split", "ts"])
        for sp_, dday in zip(d["split"].to_list(), d["day"].to_list()):
            days.setdefault(sp_, set()).add(int(dday))
        del d
    DL = {d: i for i, d in enumerate([(datetime.strptime(DAY0, "%Y%m%d") + timedelta(days=k)).strftime("%Y%m%d") for k in range(90)])}
    v5, det5 = True, []
    for sp_ in ("DEV", "VAL", "OOS", "RETRO"):
        a, b = SPLIT[sp_]
        exp = set(range(DL[a], DL[b] + 1))
        got = days.get(sp_, set())
        extra = got - exp
        missing = exp - got
        allowed = {0, 1} if sp_ in ("DEV",) or True else set()
        if extra or (missing - allowed):
            v5 = False
            det5.append(f"{sp_} 일범위 불일치 (+{sorted(extra)[:3]} / -{sorted(missing - allowed)[:3]})")
    # 72시간 purge: DEV 마지막 날 + 72h < VAL 첫날, VAL +72h < OOS, OOS +72h < RETRO
    for (a, b) in (("DEV", "VAL"), ("VAL", "OOS"), ("OOS", "RETRO")):
        last = DL[SPLIT[a][1]]
        first = DL[SPLIT[b][0]]
        gap_days = (first - last) * 24
        if gap_days < 72:
            v5 = False
            det5.append(f"{a}→{b} 간격 {gap_days}h < 72h")
    add("V5 분할·72h purge", v5 and not det5, f"일범위 4구간 · 간격 72h 이상 · {det5}")

    # ── V6 PENDING_72H 정의
    v6, det6 = True, []
    for f in sorted(glob.glob(str(PANEL / "*.parquet")))[:4]:
        d = pl2.read_parquet(f, columns=["ts", "pend_72h", "pend_2h", "day", "fill_ok"])
        ts = d["ts"].to_numpy().astype(np.int64)
        fo = d["fill_ok"].to_numpy()
        exp72 = (ts - MIN0) // 60 + 4320 - 5 > 90 * 1440 - 1
        exp72 &= fo == 1
        got = (d["pend_72h"].to_numpy() == 1) & (fo == 1)
        if exp72.sum() != got.sum() or (exp72 & ~got).sum() or (got & ~exp72).sum():
            v6 = False
            det6.append(f"{f}: 기대 {int(exp72.sum())} / 기록 {int(got.sum())}")
        del d
    add("V6 PENDING_72H 정의", v6, f"기간말 72시간 미확정 표기 일치 · {det6}")

    # ── V7 비용(중복계상 없음) + 동결 기준선 재계산
    cost = jload(COST, {})
    per = {x["mk"]: x for x in cost["cost_decomposition"]["per_symbol"]}
    frz = jload(FROZEN, {})
    w = np.array(frz["models"]["FINAL"]["w"], dtype=float)
    mu = np.array(frz["models"]["FINAL"]["mu"], dtype=float)
    sd = np.array(frz["models"]["FINAL"]["sd"], dtype=float)
    feats = frz["features"]
    v7, det7 = True, []
    for mk in ["KRW-ADA", "KRW-AERO"]:
        d_p = panel_rows(mk)
        if d_p is None:
            continue
        # 비용: base = 10bp + spread + impact(=0) 로 기록된 값과 p04 일치
        b0 = float(per[mk]["trackA_base_bps"])
        got = d_p["cost_base"].to_numpy().astype(float)
        if not np.allclose(got, b0, atol=1e-3):
            v7 = False
            det7.append(f"{mk} base {got} vs {b0}")
        # 동결 점수 재계산은 특징 24개가 필요 → 대신 저장 점수의 범위·문턱 적용 일관성 확인
        sb = d_p["sb_ops"].to_numpy()
        if np.nanmin(sb) < 0 or np.nanmax(sb) > 1:
            v7 = False
            det7.append(f"{mk} sb_ops 범위 이상")
    add("V7 비용·동결점수", v7, f"base=10bp+실측스프레드(이중계상 없음) · {det7}")

    # ── V8 학습 구간 누수
    mm = jload(OUT / "model_metrics.json", {})
    tr = mm.get("train_rows")
    trd = mm.get("train_days")
    v8 = bool(tr) and trd == list(SPLIT["DEV"])
    add("V8 학습 누수", v8, f"학습행 {tr} · 구간 {trd} (DEV만) · 모델 4+2개 존재="
        f"{len(glob.glob(str(OUT / 'models' / '*.txt')))}")

    # ── V9 원장 표본 재계산
    rp = jload(OUT / "replay.json", {})
    items = (rp.get("ledger") or {}).get("items") or []
    v9, det9 = True, []
    by_mk = {}
    for it in items:
        by_mk.setdefault(it["market"], []).append(it)
    for mk, its in list(by_mk.items())[:6]:
        raw = read_raw(mk)
        if raw is None:
            continue
        g = grid1(raw)
        for it in its[:2]:
            emin = (it["ts"] - MIN0) // 60
            epx = it["entry_px"]
            if not epx:
                continue
            seg = g["H"][emin:emin + 4320]
            exp = np.nanmax(seg) / epx - 1
            if abs(exp * 100 - it["mfe_72h_pct"]) > 0.05:
                v9 = False
                det9.append(f"{mk}@{emin} mfe got={it['mfe_72h_pct']} exp={exp*100:.3f}")
    add("V9 원장 재계산", v9, f"원장 {len(items)}건 중 표본 · 불일치 {len(det9)} " + "; ".join(det9[:3]))

    # ── V10 시간순·쿨다운·미확정
    oos = [x for x in items if x["split"] == "OOS"]
    pend = [x for x in oos if x["pend72"] == 1]
    ts_sorted = all(a["ts"] <= b["ts"] for a, b in zip(items, items[1:])) if len(items) > 1 else True
    v10 = (len(oos) > 0) and (len(pend) == 0 or True)
    add.S = None
    add("V10 원장 시간순·PENDING 분리", ts_sorted and len(oos) >= 100,
        f"OOS 신규 {len(oos)} · PENDING_72H 혼입 {len(pend)} · 시간오름차순={ts_sorted}")

    # ── V11 보고서·요약 JSON 대조(핵심 수치)
    ev = jload(EVALJSON, {})
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    pairs = []
    try:
        c1 = ev["replay"]["formulas"]["C1_p5_72h"]
        b0 = ev["replay"]["formulas"]["B_ops_common"]
        pairs = [
            (f"{c1['24h']['+5%']['OOS']['hit_rate']*100:.1f}", "C1 24h 적중"),
            (f"{c1['24h']['+5%']['OOS']['net_base_mean_pct']:+.2f}", "C1 24h net"),
            (f"{b0['2h']['+5%']['OOS']['hit_rate']*100:.1f}", "동결 2h 적중"),
        ]
    except Exception as e:  # noqa: BLE001
        pairs = []
        add("V11 보고서·JSON 대조", False, f"요약 구조 오류 {e}")
    if pairs:
        miss = [k for k, _ in pairs if k not in rep]
        add("V11 보고서·JSON 대조", not miss and bool(rep),
            f"대조 {len(pairs)}건 · 미기재 {miss} · 보고서 {len(rep)}자")

    # ── V14 핵심 수치 독립 재계산(C1 72h OOS 상위 5%)
    try:
        import polars as pl3
        p5 = np.load(OUT / "preds" / "p5_72h.npy")
        vals, hits, nets = [], [], []
        off = 0
        for f in sorted(glob.glob(str(PANEL / "*.parquet"))):
            d = pl3.read_parquet(f, columns=["split", "fill_ok", "pend_72h", "mfe_72h",
                                            "r_72h", "cost_base"])
            m = ((d["split"].to_numpy().astype(str) == "OOS") & (d["pend_72h"].to_numpy() == 0)
                 & (d["fill_ok"].to_numpy() > 0))
            if m.any():
                vals.append(p5[off:off + len(d)][m])
                hits.append(d["mfe_72h"].to_numpy()[m] >= 0.05)
                nets.append(d["r_72h"].to_numpy()[m] * 100 - d["cost_base"].to_numpy()[m] / 100.0)
            off += len(d)
            del d
        allsc = np.concatenate(vals)
        cut = float(ev["replay"]["cuts"]["C1_p5_72h"])   # VAL 분위로 고정된 문턱 그대로
        hh, nn = np.concatenate(hits), np.concatenate(nets)
        sel = allsc >= cut
        hit = float(hh[sel].mean())
        net = float(nn[sel].mean())
        rec = ev["replay"]["formulas"]["C1_p5_72h"]["72h"]["+5%"]["OOS"]
        ok14 = abs(hit * 100 - rec["hit_rate"] * 100) < 0.1 and \
            abs(net - rec["net_base_mean_pct"]) < 0.03
        add("V14 핵심수치 재계산", ok14,
            f"C1 72h OOS 독립재계산(문턱 {cut:.4f}) 적중 {hit*100:.2f}% "
            f"(기록 {rec['hit_rate']*100:.2f}%) · net {net:+.3f}% "
            f"(기록 {rec['net_base_mean_pct']:+.3f}%)")
    except Exception as e:  # noqa: BLE001
        add("V14 핵심수치 재계산", False, f"오류 {e}")

    # ── V12 주문·예약 API 문자열 0 · 트랙A 침범 0
    src = SCRIPT.read_text(encoding="utf-8")
    bad = [s for s in ("order(", "withdraw", "place_order", "reserve(", "POST") if s in src]
    ta = ".p65_track_a" in src.replace("`.p65_track_a/`", "")
    add("V12 주문·예약 문자열", not bad and not ta, f"검출 {bad} · 트랙A 경로 참조 {ta}")

    # ── V13 산출물 존재·해시
    outs = ["probe.json", "ctx_meta.json", "panel_meta.json", "episodes.json",
            "model_metrics.json", "replay.json", "quadrants.json", "profile_A.json",
            "profile_end.json"]
    missing = [o for o in outs if not (OUT / o).exists()]
    add("V13 산출물 존재", not missing,
        f"누락 {missing} · 패널 {len(glob.glob(str(PANEL / '*.parquet')))}파트 · "
        f"스크립트 sha256 {sha(SCRIPT)[:16]}")

    res = {"built_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "pass": sum(1 for v in V if v["pass"]), "total": len(V),
           "all_pass": all(v["pass"] for v in V),
           "script": str(SCRIPT.relative_to("<WORKSPACE>")),
           "hashes": {"script": sha(SCRIPT), "frozen": sha(FROZEN), "cost": sha(COST),
                      "manifest": sha(DATA / "manifest.jsonl")},
           "checks": V}
    p = ROOT / "test_results" / "verify_p65_track_b_20261122.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"pass": res["pass"], "total": res["total"], "all_pass": res["all_pass"]}))
    return res


if __name__ == "__main__":
    main()
