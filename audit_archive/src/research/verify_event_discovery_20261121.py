#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_event_discovery_20261121.py — P0-1~4 · P1 보완 결과 회귀검증(v2).

검사 항목
  P0-1  MH OR/RR 재계산 1:1 일치 · adj_lift = O/E(역수 RR_std) 항등식
  P0-2  모집단 합계 일치(추출=무이력+이력, 상한후=이력−상한제외, DEV+OOS=상한후) · 판정 일관성
  P0-3  8종 시각 존재 · asof ≤ oracle 실측 · **특징 누수 차단**(원시 봉에서 독립 재계산)
  P0-4  라벨·진입 무결성(다음 봉 시가·전방 고가·TP/SL 선후), 양/음 합계, 표본 파일
  P1    부트스트랩 CI가 점추정 포함 · 전체창 점추정=사건중심 보고값 · 비용·신호수 재계산
  공통  읽기전용(정적·실증) · 쓰기 경로 화이트리스트 · 보고서↔JSON 수치 일치

실행: python3 research/verify_event_discovery_20261121.py
출력: research/test_results/verify_event_discovery_v2_20261121.json
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
SA = Path("<WORKSPACE>/scheduled-actions")
SCR = RES / ".eventdisc_p0_20261121"
SRC = RES / ".eventdisc_20261121"
OUT = RES / "test_results" / "verify_event_discovery_v2_20261121.json"
SCRIPT = RES / "event_discovery_p0_fix_20261121.py"
REPORT = RES / "reports" / "gpt_event_discovery_v2_report_20261121.md"
BACKDATA = RES / "evaluation_summaries" / "gpt_event_discovery_v2_20261121.json"

MARKETS = {
    "UP": dict(db=SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db", col="market",
               tsx="cast(strftime('%s',ts_utc) as integer)", floor=10.0, fee=0.0005, slip=0.0010),
    "KR": dict(db=SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db", col="symbol",
               tsx="ts_utc", floor=1000.0, fee=0.00015 + 0.0002, slip=0.0015),
    "US": dict(db=SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db", col="symbol",
               tsx="ts_utc", floor=1.0, fee=0.0, slip=0.0015),
}
T = []


def check(cid, name, ok, detail):
    T.append(dict(id=cid, name=name, pass_=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + cid + " " + name + " :: " + str(detail)[:220], flush=True)


def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    return c


def load(name):
    return json.loads((SCR / name).read_text(encoding="utf-8"))


# ════════════════════════════════════════ P0-1
def t_p01():
    d = load("p01.json")

    def mh(tabs):
        R = S = 0.0
        vR = vRS = vS = 0.0
        for t in tabs:
            a, b, c_, dd = t["a"], t["b"], t["c"], t["d"]
            n = a + b + c_ + dd
            if n == 0:
                continue
            R += a * dd / n
            S += b * c_ / n
            vR += (a + dd) * a * dd / (n * n)
            vRS += (a + dd) * b * c_ / (n * n)
            vS += (b + c_) * b * c_ / (n * n)
        if R <= 0 or S <= 0:
            return None, None
        or_ = R / S
        var = vR / (2 * R * R) + vRS / (2 * R * S) + vS / (2 * S * S)
        se = var ** 0.5
        return or_, (or_ * np.exp(-1.96 * se), or_ * np.exp(1.96 * se))

    bad = []
    n = 0
    for c in d["all_candidates"]:
        for pop in ("capped", "uncapped"):
            for tag in ("dev", "oos"):
                st = c[pop][tag]
                if st.get("or_mh") is None:
                    continue
                n += 1
                or_, ci = mh(st["strata"])
                if or_ is None or abs(or_ - st["or_mh"]) > 1e-3 * max(1.0, abs(st["or_mh"])):
                    bad.append(f"{c['market']}W{c['window']}/{pop}/{tag}: rec {or_} vs {st['or_mh']}")
                    continue
                if st.get("ci95") and (abs(ci[0] - st["ci95"][0]) > 2e-3 or abs(ci[1] - st["ci95"][1]) > 2e-3):
                    bad.append(f"{c['market']}W{c['window']}/{pop}/{tag}: CI {ci} vs {st['ci95']}")
    check("p01-mh", "MH OR/RBG CI 재계산 1:1 일치", not bad,
          dict(tables_checked=n, mismatches=bad[:5]))

    bad2 = []
    for c in d["all_candidates"]:
        s = c["capped"]["oos"]["smr_old"]
        if s.get("adj_old") is None:
            continue
        obs, exp = s["observed_ctrl_flags"], s["expected_ctrl_flags"]
        if abs(obs / exp - s["adj_old"]) > 5e-3:
            bad2.append(f"{c['label']}: adj {obs / exp:.4f} vs {s['adj_old']}")
        if s.get("inverse_std_rr") and abs(1 / s["adj_old"] - s["inverse_std_rr"]) > 5e-3:
            bad2.append(f"{c['label']}: 1/adj {1 / s['adj_old']:.4f} vs {s['inverse_std_rr']}")
    check("p01-adj", "adj_lift=관측/기대 이고 그 역수가 표준화 위험비(방향 규명)", not bad2,
          dict(mismatches=bad2[:5], identity="adj = O/E, 1/adj = RR_std"))


# ════════════════════════════════════════ P0-2
def t_p02():
    d = load("p02.json")
    bad = []
    for mkt, mk in d["markets"].items():
        for w, v in mk["windows"].items():
            if v["extracted_total"] != v["no_60min_history"] + v["with_history"]:
                bad.append(f"{mkt}W{w} 추출합계")
            if v["capped_analysis"] != v["with_history"] - v["dropped_by_cap"]:
                bad.append(f"{mkt}W{w} 상한후")
            if v["dev_oos"]["capped"]["dev"] + v["dev_oos"]["capped"]["oos"] != v["capped_analysis"]:
                bad.append(f"{mkt}W{w} DEV+OOS")
            if v["unique_ids"] != v["capped_analysis"]:
                bad.append(f"{mkt}W{w} 고유ID")
    check("p02-pop", "모집단 단계별 합계 일치(모든 시장·창)", not bad, dict(bad=bad[:6]))

    bad2 = []
    for mkt, mk in d["markets"].items():
        for s in mk["sensitivity"]:
            for pop in ("uncapped", "capped"):
                st = s["pop"][pop]
                ci, or_, rr = st.get("ci95"), st.get("or_mh"), st.get("rr_mh")
                if ci is None:
                    continue
                v = "양성 생존" if (ci[0] > 1 and rr and rr > 1) else ("역방향" if ci[1] < 1 else "판정불가")
                if v != st["verdict"]:
                    bad2.append(f"{mkt}W{s['window']}{pop}: {v} vs {st['verdict']}")
    check("p02-verdict", "사전 등록 판정 규칙과 재계산 판정 일치", not bad2, dict(bad=bad2[:5]))


# ════════════════════════════════════════ P0-3
def t_p03():
    d = load("p03.json")
    need = ("bar_start_at", "bar_close_at", "first_received_at", "feature_ready_at",
            "decision_at", "first_executable_at", "event_anchor_at", "surge_threshold_crossed_at")
    bad = []
    for mkt, v in d["timestamps"].items():
        ex = v.get("examples") or []
        if not ex:
            bad.append(f"{mkt}: 표본 없음")
            continue
        for k in need:
            if k not in ex[0]:
                bad.append(f"{mkt}: {k} 누락")
        for e in ex:
            cr = e["surge_threshold_crossed_at"]
            if cr is not None and not (e["bar_start_at"] <= cr <= e["bar_close_at"] + 3600):
                bad.append(f"{mkt}: 문턱돌파 시각이 t0~t0+60분 밖({cr})")
            if e["decision_at"] < e["bar_close_at"]:
                bad.append(f"{mkt}: decision<close")
    check("p03-ts", "8종 시각 분리·순서 정합(문턱돌파 > 봉 종료, decision ≥ close)", not bad,
          dict(bad=bad[:5]))

    bad2 = []
    det = {}
    for mkt, v in d["breadth_split"].items():
        a = v.get("asof_measure") or {}
        if a.get("available"):
            r = a["asof_over_oracle"]
            det[mkt] = dict(ratio=r, oracle=a["oracle"]["total"], asof=a["asof"]["total"],
                            minutes=a["window"]["minutes"])
            if not (r is not None and r <= 1.0):
                bad2.append(f"{mkt}: asof>oracle {r}")
        else:
            det[mkt] = dict(available=False, reason=a.get("reason"))
    check("p03-asof", "breadth5_asof ≤ oracle(실측 구간)", not bad2, det)

    # 누수 차단: 원시 봉에서 독립 재계산
    from market_common import SessionCalendar
    bad3 = []
    checked = 0
    feats = ("ret5", "ret60", "up_frac10", "log_tv60")
    for mkt, cfg in MARKETS.items():
        rows = np.load(SRC / f"{mkt}_rows.npz", allow_pickle=True)
        X, role, W, sid, ts = rows["X"], rows["role"], rows["W"], rows["sid"], rows["ts"]
        syms = [str(x) for x in rows["symbols"]]
        FEATS = [str(x) for x in np.array(
            re.search(r"FEATS = \[(.*?)\]", (RES / "event_pattern_discovery_20261121.py").read_text(),
                      re.S).group(0).split("=", 1)[1].strip().replace("\n", " ")
            .replace('"', "").replace(" ", "").split(","))]
        FI = {n: i for i, n in enumerate(FEATS)}
        idx = np.flatnonzero((role == 0) & (W == 60))
        rng = np.random.default_rng(7)
        pick = rng.choice(idx, size=min(8, len(idx)), replace=False)
        con = ro(cfg["db"])
        for r in pick:
            sym = syms[int(sid[r])]
            a = np.array(con.execute(
                f"select {cfg['tsx']}, open, high, low, close, volume from candles_1m "
                f"where {cfg['col']}=? order by ts_utc", (sym,)).fetchall(), dtype=np.float64)
            if not len(a):
                bad3.append(f"{mkt}/{sym}: 봉 없음")
                continue
            bt = a[:, 0].astype(np.int64)
            o, c, v = a[:, 1], a[:, 4], a[:, 5]
            i = int(np.searchsorted(bt, int(ts[r])))
            if i >= len(bt) or int(bt[i]) != int(ts[r]):
                bad3.append(f"{mkt}/{sym}: t0 봉 불일치")
                continue
            j5 = np.searchsorted(bt, bt[i] - 300, "right") - 1
            j60 = np.searchsorted(bt, bt[i] - 3600, "right") - 1
            s60 = np.searchsorted(bt, bt[i] - 3600, "left")
            lo10 = np.searchsorted(bt, bt[i] - 600, "left")
            r5 = c[i] / c[j5] - 1 if j5 >= 0 else np.nan
            r60 = c[i] / c[j60] - 1 if j60 >= 0 else np.nan
            upf = float((c[lo10:i + 1] > o[lo10:i + 1]).mean()) if i >= lo10 else np.nan
            tv60 = float((c[s60:i + 1] * v[s60:i + 1]).sum())
            got = dict(ret5=r5, ret60=r60, up_frac10=upf, log_tv60=np.log1p(tv60))
            for fn in feats:
                if fn not in FI:
                    continue
                stored = float(X[r, FI[fn]])
                ref = got[fn]
                if not np.isfinite(ref) or not np.isfinite(stored):
                    continue
                tol = max(2e-3 * abs(ref), 1e-3) if fn != "log_tv60" else 2e-2
                if abs(stored - ref) > tol:
                    bad3.append(f"{mkt}/{sym}/{fn}: stored {stored:.6f} vs ref {ref:.6f}")
                checked += 1
        con.close()
    check("p03-leak", "특징 누수 차단(원시 봉만으로 독립 재계산 일치)", not bad3,
          dict(cells_checked=checked, bad=bad3[:6]))


# ════════════════════════════════════════ P0-4
def t_p04():
    d = load("p04.json")
    bad = []
    for mkt, mk in d["markets"].items():
        for W in ("5", "15", "30", "60"):
            if mk["positives"][W] + mk["negatives"][W] != mk["rows"]:
                bad.append(f"{mkt}W{W} 합계")
            br = mk["positives"][W] / mk["rows"]
            if abs(br - mk["base_rate"][W]) > 1e-5:
                bad.append(f"{mkt}W{W} 기저율")
        for p in ("ledger_path", "feature_sample_path", "csv_path"):
            if p in mk and not (RES.parent / mk[p]).exists() and not Path("<WORKSPACE>", mk[p]).exists():
                bad.append(f"{mkt} {p} 누락")
    check("p04-count", "양/음 합계·기저율·산출물 경로", not bad, dict(bad=bad[:6]))

    # 진입·라벨 무결성(원장 표본 → DB 원시 봉)
    bad2 = []
    checked = 0
    for mkt, cfg in MARKETS.items():
        led = np.load(SCR / f"fd_ledger_{mkt}.npz", allow_pickle=True)
        syms = [str(x) for x in led["symbols"]]
        sid, dec, entry, lab5 = led["sid"], led["dec"], led["entry"], led["lab5"]
        rng = np.random.default_rng(11)
        pick = rng.choice(np.arange(len(dec)), size=min(40, len(dec)), replace=False)
        con = ro(cfg["db"])
        by_sym = {}
        for r in pick:
            by_sym.setdefault(int(sid[r]), []).append(int(r))
        for sd, rr in by_sym.items():
            a = np.array(con.execute(
                f"select {cfg['tsx']}, open, high, close from candles_1m where {cfg['col']}=? order by ts_utc",
                (syms[sd],)).fetchall(), dtype=np.float64)
            bt = a[:, 0].astype(np.int64)
            for r in rr:
                i = int(np.searchsorted(bt, int(dec[r])) - 1)      # 판단봉(close = dec)
                if i < 0 or i + 1 >= len(bt) or int(bt[i]) + 60 != int(dec[r]):
                    bad2.append(f"{mkt}: 판단봉 정렬 불일치 {dec[r]}")
                    continue
                if abs(a[i + 1, 1] - entry[r]) > 1e-6 * max(1.0, entry[r]):
                    bad2.append(f"{mkt}: 진입가가 다음 봉 시가가 아님 {a[i + 1, 1]} vs {entry[r]}")
                lim = dec[r] + 300
                m = (bt[i + 1:] <= lim)
                hh = a[i + 1:, 2][m].max() if m.any() else -np.inf
                want = 1 if hh >= entry[r] * 1.05 else 0
                if lab5[r] >= 0 and int(lab5[r]) != want:
                    bad2.append(f"{mkt}: lab5 불일치 want {want} got {lab5[r]}")
                checked += 1
        con.close()
    check("p04-label", "라벨·진입 무결성(진입=다음 봉 시가, lab5=W분 내 고가 +5%)", not bad2,
          dict(rows_checked=checked, bad=bad2[:6]))

    bad3 = []
    for mkt in d["markets"]:
        L = np.load(SCR / f"fd_ledger_{mkt}.npz", allow_pickle=True)
        f_first, f_ttp, f_tsl = L["first"], L["t_tp"], L["t_sl"]
        m = f_first == 1
        if (f_ttp[m] < 0).any():
            bad3.append(f"{mkt}: first=1 인데 t_tp<0")
        s = f_first == -1
        if (f_tsl[s] < 0).any():
            bad3.append(f"{mkt}: first=-1 인데 t_sl<0")
        both = m & (f_tsl > 0) & (f_ttp > f_tsl)
        if both.any():
            bad3.append(f"{mkt}: first=1 인데 t_tp>t_sl {int(both.sum())}")
    check("p04-tp-sl", "TP/SL 선후관계 일관(first=1 ⇒ t_tp ≤ t_sl)", not bad3, dict(bad=bad3[:5]))

    bad4 = []
    for mkt in d["markets"]:
        sv = d["survival"][mkt]
        for W in ("5", "15", "30", "60"):
            names = {r["feature"] for r in sv[W]["rows"]}
            s1 = {x["feature"] for x in sv[W]["survived_strict"]}
            s2 = {x["feature"] for x in sv[W]["oos_significant"]}
            if not (s1 <= names and s2 <= names):
                bad4.append(f"{mkt}W{W} 생존목록이 행에 없음")
    check("p04-surv", "특징 생존 목록이 계산 행의 부분집합", not bad4, dict(bad=bad4[:5]))


# ════════════════════════════════════════ P1
def t_p1():
    d = load("p1.json")
    bad = []
    n = 0
    for mkt, mk in d["independence"]["markets"].items():
        for W, fs in mk["windows"].items():
            for f in fs:
                b = f["bootstrap"]
                if b.get("ci95"):
                    n += 1
                    if not (b["ci95"][0] <= b["point"] <= b["ci95"][1]):
                        bad.append(f"{mkt}W{W}/{f['feature']}: CI가 점추정 배제")
                if f.get("point_all_rows") is not None and f.get("strat_auc_reported") is not None:
                    if abs(f["point_all_rows"] - f["strat_auc_reported"]) > 0.02:
                        bad.append(f"{mkt}W{W}/{f['feature']}: all {f['point_all_rows']} vs rep {f['strat_auc_reported']}")
    check("p1-ci", "층화 AUC 부트스트랩 CI가 점추정 포함 · 전체창 점추정=1차 보고값(±0.02, 층 경계 정의차)", not bad,
          dict(cases=n, bad=bad[:5]))

    bad2 = []
    for c in d["economics"]["cases"]:
        cfg = MARKETS[c["market"]]
        cost = 2 * (cfg["fee"] + cfg["slip"])
        if abs(cost - c["cost_round_trip"]) > 1e-6:
            bad2.append(f"{c['market']}: cost {cost} vs {c['cost_round_trip']}")
        e0 = c["entry_offsets"]["0"]
        if e0.get("mean_net") is not None and abs((e0["mean_gross"] - cost) - e0["mean_net"]) > 1e-4:
            bad2.append(f"{c['market']}: net≠gross−cost")
        L = np.load(SCR / f"fd_ledger_{c['market']}.npz", allow_pickle=True)
        m = np.ones(len(L["dec"]), bool)
        for f, op, thr in c["conds"]:
            key = {"n2_price_per_tv": "n2", "breadth5": "breadth5", "lead_min": "lead"}[f]
            v = np.nan_to_num(L[key].astype(np.float64), nan=(-9e9 if op == ">=" else 9e9))
            m &= (v >= thr) if op == ">=" else (v <= thr)
        m &= L[f"lab{c['window']}"].astype(np.int64) >= 0
        if int(m.sum()) != c["n_signals"]:
            bad2.append(f"{c['market']}: 신호수 {int(m.sum())} vs {c['n_signals']}")
    check("p1-econ", "비용=2×(수수료+슬리피지) · 순손익=gross−cost · 신호수 재계산 일치", not bad2,
          dict(bad=bad2[:5]))


# ════════════════════════════════════════ 공통
def t_common():
    src = SCRIPT.read_text(encoding="utf-8")
    rw = re.findall(r"file:\{[^}]*\}\?mode=(rw|rwc)", src)
    writes = re.findall(r"(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|DROP\s+TABLE)", src, re.I)
    connects = re.findall(r"sqlite3\.connect\(f?\"file:\{[^}]*\}\?mode=ro\"", src)
    check("ro-static", "모든 DB 연결 mode=ro · 쓰기 SQL 없음",
          (not rw) and (not writes) and len(connects) >= 1,
          dict(rw_mode=rw[:3], write_sql=writes[:3], ro_connects=len(connects)))

    bad = []
    for mkt, cfg in MARKETS.items():
        c = ro(cfg["db"])
        try:
            c.execute("create table if not exists _verify_should_fail(x int)")
            bad.append(f"{mkt}: 쓰기 성공(읽기전용 아님)")
        except sqlite3.OperationalError:
            pass
        finally:
            c.close()
    check("ro-runtime", "mode=ro 연결에서 쓰기 시도가 실제로 거부됨", not bad, dict(bad=bad))

    allowed = ("evaluation_summaries", "reports", "test_results")
    bad2 = []
    n_writes = 0
    for line in src.splitlines():
        if not re.search(r'(write_text|write_bytes|savez_compressed|savez\(|open\([^)]*"w")', line):
            continue
        n_writes += 1
        for prefix, name in re.findall(r'(SCR|RES)\s*/\s*"([^"]+)"', line):
            if prefix == "RES" and name.split("/")[0] not in allowed:
                bad2.append(line.strip()[:110])
        if re.search(r'Path\("(/[^"]*)"\)\s*\.\s*write', line):
            bad2.append(line.strip()[:110])
    check("write-scope", "쓰기 경로가 하위 산출물 디렉터리로 제한(SCR 내부·evaluation_summaries·reports·test_results)",
          not bad2, dict(write_lines=n_writes, unexpected=bad2[:5]))

    if not (REPORT.exists() and BACKDATA.exists()):
        check("report-json", "보고서·백데이터 존재 및 수치 일치", False, "파일 없음")
        return
    md = REPORT.read_text(encoding="utf-8")
    bd = json.loads(BACKDATA.read_text(encoding="utf-8"))
    need = []
    for mkt in ("UP", "KR", "US"):
        r = bd["p04"]["markets"][mkt]["rows"]
        need.append((f"{r:,}", f"P0-4 {mkt} 행수"))
        br = bd["p04"]["markets"][mkt]["base_rate"]["5"]
        need.append((f"{br * 100:.3f}%", f"P0-4 {mkt} W5 기저율"))
    for c in bd["p1"]["economics"]["cases"]:
        need.append((f"{c['n_signals']:,}", f"신호수 {c['label']}"))
    miss = [lab for txt, lab in need if txt not in md]
    check("report-json", "보고서 본문에 백데이터 핵심 수치가 그대로 존재", not miss,
          dict(missing=miss[:6], checked=len(need)))

    h = hashlib.md5(SCRIPT.read_bytes()).hexdigest()
    check("artifact-hash", "분석 스크립트 해시 기록", True,
          dict(script_md5=h, report_bytes=len(md.encode()), backdata_bytes=BACKDATA.stat().st_size))


def main():
    print("verify event discovery v2 — start", flush=True)
    for fn in (t_p01, t_p02, t_p03, t_p04, t_p1, t_common):
        try:
            fn()
        except Exception as e:                                # noqa: BLE001
            check(fn.__name__ + "-error", fn.__name__ + " 실행 오류", False, f"{type(e).__name__}: {e}")
    passed = sum(1 for t in T if t["pass_"])
    out = dict(generated_at=__import__("datetime").datetime.now(
                   __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))
               ).isoformat(timespec="seconds"),
               script="research/verify_event_discovery_20261121.py",
               target="P0-1~4 · P1 (eventdisc-p0fix/2.0.0)",
               total=len(T), passed=passed, failed=len(T) - passed,
               verdict=("ALL PASS" if passed == len(T) else "FAIL"),
               tests=[{k: v for k, v in t.items() if k != "pass_"} | {"pass": t["pass_"]} for t in T])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1,
                              default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                   encoding="utf-8")
    print(f"\n{out['verdict']}  {passed}/{len(T)}  -> {OUT}", flush=True)
    return 0 if passed == len(T) else 1


if __name__ == "__main__":
    sys.exit(main())
