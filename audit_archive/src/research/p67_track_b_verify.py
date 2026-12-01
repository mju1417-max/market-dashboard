#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_verify.py — 제67차 트랙B 독립 재계산 검증.

원칙: p67 산출 JSON 을 믿지 않고 패널·원자료·p65/p66 원장에서 **다시 계산**해 대조한다.
산출: research/test_results/verify_p67_track_b_20261123.json
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p67_track_b_common as P   # noqa: E402
import p66_track_b_tracker as T  # noqa: E402
import p66_track_b_c1_portfolio as PP  # noqa: E402  (66차 공식 엔진, 읽기 전용)

ROOT = P.ROOT
OUT = P.OUT67
REPORT = ROOT / "reports" / "gpt_67th_track_b_20261123.md"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_67th_track_b_20261123.json"
VERIFY = ROOT / "test_results" / "verify_p67_track_b_20261123.json"
START = "2026-11-23 06:45:00"      # 이번 작업 착수 시각(로컬)

# 66차 검증에 기록된 원본 해시(무수정 증거)
P65_HASHES = {
    "research/p65_multi_horizon_tracker.py": "9f48008d51c4284d25e58713ccd711414c6b4fbb8e77c4b4df1563897c36d395",
    "research/p65_causal_fix.py": "818bd38bef3c28a4f8e0975a4d71c1e644ffa012203ea871860e94f9d3e7f55d",
    "research/p64_common_engine.py": "dea3c1c16c308c7312967c331df260107d5baeb75506653c97c12d67f06b457d",
    "research/p65_track_b_long_horizon.py": "6cf5bcfed386b52613ca25507f441f4c92c192f4cee7e59d79932e6362abce00",
    "research/.p61_track_a/frozen_watch_p61.json": "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43",
}
checks = []


def add(cid, name, ok, detail):
    checks.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:240], flush=True)


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def c1_independent(S, split, cut=P.CUT):
    """p66 함수를 쓰지 않는 독립 구현: 점수문턱 + 종목별 360분 쿨다운 NEW."""
    m = S["split"] == split
    ts = S["ts"][m].astype(np.int64)
    mk = S["market"][m]
    sc = S["p5_72h"][m]
    order = np.lexsort((ts,))
    ts, mk, sc = ts[order], mk[order], sc[order]
    last = {}
    n = 0
    for i in range(ts.size):
        s = sc[i]
        if not np.isfinite(s) or s < cut:
            continue
        k = mk[i]
        if k in last and ts[i] - last[k] < P.COOLDOWN_MIN * 60:
            continue
        last[k] = ts[i]
        n += 1
    return n


def main():
    pd = jload(OUT / "pending_diagnosis.json") or {}
    eq = jload(OUT / "equity_v67.json") or {}
    st = jload(OUT / "studies7.json") or {}
    ev = jload(OUT / "events_all.json") or {}
    bd = jload(BACKDATA) or {}

    # ── V1 무수정 경계
    bad = []
    for rel, want in P65_HASHES.items():
        p = ROOT.parent / rel
        got = sha(p) if p.exists() else "MISSING"
        if got != want:
            bad.append({"file": rel, "want": want[:12], "got": got[:12]})
    # p64/p65/p66 스크립트·p66 산출물이 착수 이후 수정되지 않았는지(mtime)
    import datetime as _dt
    t0 = _dt.datetime.strptime(START, "%Y-%m-%d %H:%M:%S").timestamp()
    touched = []
    for pat in ("p64_*.py", "p65_*.py", "p66_*.py"):
        for f in ROOT.glob(pat):
            if f.stat().st_mtime > t0:
                touched.append(str(f.relative_to(ROOT)))
    for d in (".p66_track_b", ".p65_track_b", ".p65_track_a"):
        for f in (ROOT / d).rglob("*"):
            # WAL -shm/-wal 은 읽기 전용 접속에서도 커널이 갱신한다(데이터 파일 아님)
            if f.is_file() and f.suffix not in (".db-shm", ".db-wal") and f.stat().st_mtime > t0:
                touched.append(str(f.relative_to(ROOT)))
    add("V1", "V1 p64/p65/p66·패널·원장·동결파일 무수정", not bad and not touched,
        f"해시 불일치 {len(bad)} · 착수 후 수정 {len(touched)} {bad + touched}")

    # ── V2 사건 수 독립 재현
    S = P.load_panel(splits=P.SPLITS, feats=False)
    cnt = {sp: c1_independent(S, sp) for sp in ("VAL", "OOS", "RETRO")}
    want = {sp: len(ev.get(sp, [])) for sp in ("VAL", "OOS", "RETRO")}
    add("V2", "V2 C1 고유사건 수 독립 재현", cnt == want, f"독립 {cnt} vs 산출 {want}")

    # ── V3 PENDING 59 = 진입 5분봉 무거래
    oos = ev.get("OOS", [])
    delayed = [x for x in oos if x.get("fill_status") == "DELAYED"]
    bars = P.read_bars(sorted({x["market"] for x in delayed}),
                       min(x["ts"] for x in delayed) - 600, min(x["ts"] for x in delayed) + 600) if False else None
    zero_bins = 0
    nxt = []
    for x in delayed:
        b = P.read_bars([x["market"]], x["ts"] - 300, x["ts"] + 3600).get(x["market"])
        if b is None:
            continue
        inbin = np.sum((b["ts"] >= x["ts"]) & (b["ts"] < x["ts"] + 300))
        if inbin == 0:
            zero_bins += 1
        after = np.where(b["ts"] >= x["ts"])[0]
        if after.size:
            nxt.append(float(b["ts"][after[0]] - x["ts"]) / 60)
    pend_flags = sum(1 for x in oos if x["pend24"] or x["pend72"])
    add("V3", "V3 59건 = 진입 5분봉 무거래",
        len(delayed) == 59 and zero_bins == 59 and pend_flags == 0 and max(nxt) <= 30,
        f"지연체결 {len(delayed)} · 진입빈 거래0 {zero_bins} · pend플래그 {pend_flags} · 첫거래 최대 {max(nxt):.0f}분")

    # ── V4 지연체결 가격·시각 재현(무작위 10건)
    rng = np.random.default_rng(67)
    pick = [delayed[i] for i in rng.choice(len(delayed), size=min(10, len(delayed)), replace=False)]
    ok4, det4 = 0, []
    for x in pick:
        b = P.read_bars([x["market"]], x["ts"] - 300, x["ts"] + 7200).get(x["market"])
        after = np.where(b["ts"] >= x["ts"])[0]
        k = int(after[0])
        px = float(b["open"][k])
        bin_ = (int(b["ts"][k]) - T.MIN0) // 300
        same = abs(px - float(x["entry_px"])) < 1e-9 and int(bin_) == int(x["entry_bin"])
        ok4 += int(same)
        det4.append({"market": x["market"], "kst": P.kst(x["ts"]), "px": px,
                     "stored": x["entry_px"], "bin": int(bin_), "stored_bin": x["entry_bin"], "same": same})
    add("V4", "V4 지연체결 가격·시각 재현", ok4 == len(pick), f"{ok4}/{len(pick)} 일치")

    # ── V5 66차 사건단위 수치 재현
    def _orig(x, k):
        o = x.get("orig_" + k) or x[k]
        return o.get("ret_pct")
    v24 = [x["s24"]["ret_pct"] - x["cost_bps"] / 100 for x in oos if _orig(x, "s24") is not None]
    v72 = [x["s72"]["ret_pct"] - x["cost_bps"] / 100 for x in oos if _orig(x, "s72") is not None]
    a24 = float(np.mean(v24))
    a72 = float(np.mean(v72))
    b24 = float(np.mean([x["s24"]["ret_pct"] - x["cost_bps"] / 100 for x in oos]))
    b72 = float(np.mean([x["s72"]["ret_pct"] - x["cost_bps"] / 100 for x in oos]))
    imp = pd["impact_three_treatments"]
    add("V5", "V5 66차·67차 사건단위 수치 재현",
        abs(a24 - 0.6048) < 5e-4 and abs(a72 - 0.2973) < 5e-4
        and abs(b24 - imp["s24"]["b_67_include_delayed"]["net_mean_pct"]) < 5e-4,
        f"66 {a24:.4f}/{a72:.4f} (기록 0.6048/0.2973) · 67 {b24:.4f}/{b72:.4f}")

    # ── V6 66차 공식 엔진 재현
    C, mks = P.load_close5()
    slot_of = {m: i for i, m in enumerate(mks)}
    ev66 = jload(P.P66 / "c1_events_cache.json")
    a = PP.simulate(ev66["OOS"], C, slot_of, "24h_close", 20)
    rec = eq["splits"]["OOS"]["A_66_official"]["20"]["24h_close"]
    add("V6", "V6 66차 공식 엔진 수치 재현",
        abs(a["total_net_pct"] - rec["total_net_pct"]) < 1e-3 and abs(a["mdd_pct"] - rec["mdd_pct"]) < 1e-3,
        f"재계산 {a['total_net_pct']}/{a['mdd_pct']} vs 기록 {rec['total_net_pct']}/{rec['mdd_pct']}")

    # ── V7 5분 곡선 회계 일치
    cur = jload(OUT / "equity_curves.json")
    key = "OOS|24h_close|20"
    c0 = cur[key]
    c = P.simulate_5m(ev["OOS"], C, slot_of, "24h_close", 20, return_curve=True)
    eqv = np.array(c["curve"]["equity"], float)
    mdd_curve = P._mdd(eqv)
    # 기말 = 자본 + 실현손익 합 (마지막 값)
    add("V7", "V7 5분 곡선 저장·회계 일치",
        len(c0["kst"]) == len(c0["equity"]) and abs(c0["equity"][-1] - c["final_equity"]) < 1e-3
        and abs(mdd_curve - c["mdd_mtm_pct"]) < 0.02,
        f"점 {len(c0['equity'])} · 기말 {c0['equity'][-1]} vs {c['final_equity']} · MDD {mdd_curve:.3f} vs {c['mdd_mtm_pct']}")

    # ── V8 MTM MDD ≥ 실현 MDD (모든 설정)
    bad8 = []
    for sp in ("OOS", "RETRO"):
        for stg in P.STRATS:
            for slots in (20, 100):
                z = eq["splits"][sp][stg][str(slots)]["C_67_all_orders_5m"]
                if z["mdd_mtm_pct"] > z["mdd_realized_pct"] + 1e-9:
                    bad8.append([sp, stg, slots, z["mdd_mtm_pct"], z["mdd_realized_pct"]])
    add("V8", "V8 MTM MDD ≥ 실현 MDD", not bad8, f"위반 {len(bad8)} {bad8}")

    # ── V9 미해결 포지션·주문 회계
    bad9 = []
    for sp in ("OOS", "RETRO"):
        for stg in P.STRATS:
            for slots in (20, 100):
                z = eq["splits"][sp][stg][str(slots)]["C_67_all_orders_5m"]
                tot = z["n_taken"] + z["n_skipped_slot"] + z["n_skipped_dup"] + z["n_skipped_cash"] + z["n_unfilled_cancelled"]
                if tot != z["n_orders"]:
                    bad9.append([sp, stg, slots, tot, z["n_orders"]])
    retro72 = eq["splits"]["RETRO"]["72h_tp10sl5"]["100"]["C_67_all_orders_5m"]["n_unresolved"]
    add("V9", "V9 주문·미해결 회계 일치", not bad9 and retro72 > 0,
        f"불일치 {len(bad9)} {bad9} · RETRO 72h 미해결 {retro72}")

    # ── V10 7대 연구 수치 재현
    s1 = st["study1_success_vs_failure"]
    s3 = st["study3_score_burst"]
    s4 = st["study4_price_vs_trade"]
    burst_sum = sum(s3["net24"]["burst"][b]["n"] for b in ("1", "2", "3", "4+"))
    q_sum = sum(s3["net24"]["quartiles"][q]["n"] for q in ("Q1", "Q2", "Q3", "Q4"))
    hit5 = int(np.sum(np.array([x["mfe72_pct"] for x in oos if x["mfe72_pct"] is not None], float) >= 5))
    add("V10", "V10 7대 연구 수치 재현",
        s1["n"] == len(oos) and burst_sum == len(oos) and q_sum == len(oos)
        and s4["decomposition"]["n_hit5"] == hit5,
        f"S1 n={s1['n']} · 버스트합={burst_sum} · 분위합={q_sum} · hit5={s4['decomposition']['n_hit5']} vs 재계산 {hit5}")

    # ── V11 승격 불가
    anypos = []
    for sp in ("OOS", "RETRO"):
        for stg in P.STRATS:
            for slots in ("20", "100"):
                x = eq["verdict"]["comparison"][sp][stg][slots]
                if x["ci_lower_gt0"]:
                    anypos.append([sp, stg, slots, x["C_ci95"]])
    add("V11", "V11 12개 설정 CI 하한 ≤ 0", not anypos, f"CI 하한>0 설정 {len(anypos)} {anypos}")

    # ── V12 금지행위 0
    txts = "\n".join(f.read_text(encoding="utf-8") for f in ROOT.glob("p67_track_b_*.py")
                      if f.name != "p67_track_b_verify.py")
    forbidden_tokens = ["urlopen(\"https://api.upbit.com", "order(", "place_order", "requests.post(\"https://api.upbit",
                        "git push", "subprocess.run(\"git push"]
    hits = [t for t in forbidden_tokens if t in txts]
    net_calls = [t for t in ("urlopen", "requests.") if t in txts]
    add("V12", "V12 금지행위 0(주문·유료·예약·push)",
        not hits and len(net_calls) == 0,
        f"금지 토큰 {hits} · p67 스크립트 직접 네트워크 호출 {len(net_calls)}건(텔레그램은 p66 send_telegram 임포트 경유)")

    # ── V13 텔레그램 1회·중복가드
    tg = jload(OUT / "telegram_sent.json", {}) or {}
    tg2 = jload(OUT / "telegram.txt", {}) or {}
    add("V13", "V13 텔레그램 1회·중복가드",
        bool(tg.get("sent")) and bool(tg.get("duplicate_guard")) and bool(tg.get("text_sha256")),
        f"sent={tg.get('sent')} · at={tg.get('at')} · sha={str(tg.get('text_sha256'))[:12]} · chars={tg.get('chars')}")

    # ── V14 산출물 완비·대조
    ok14 = REPORT.exists() and BACKDATA.exists()
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    bd_ok = bool(bd) and bd.get("p0_pending", {}).get("scope", {}).get("n_events") == len(oos)
    nums = [f"{imp['s24']['a_66_exclude']['net_mean_pct']:.2f}", f"{imp['s24']['b_67_include_delayed']['net_mean_pct']:.2f}",
            f"{eq['verdict']['comparison']['OOS']['24h_close']['20']['C_total_net_pct']:.2f}"]
    inrep = [x in rep for x in nums]
    add("V14", "V14 산출물 완비·수치 대조", ok14 and bd_ok and all(inrep),
        f"보고서 {len(rep)}자 · 백데이터 {'ok' if bd_ok else 'X'} · 본문 수치 일치 {inrep}")

    out = {"built_kst": P.now_kst(), "round": 67, "track": "B",
           "total": len(checks), "pass": sum(1 for c in checks if c["pass"]),
           "checks": checks,
           "artifacts": {"report": str(REPORT.relative_to(ROOT)),
                         "backdata": str(BACKDATA.relative_to(ROOT))},
           "reads_only": ["research/.p64_long_data", "research/.p65_track_b", "research/.p65_track_a",
                          "research/.p66_track_b", "research/p64_*.py", "research/p65_*.py", "research/p66_*.py"]}
    P.jsave(VERIFY, out)
    print(json.dumps({"stage": "verify", "pass": out["pass"], "total": out["total"],
                      "failed": [c["id"] for c in checks if not c["pass"]]}, ensure_ascii=False))
    return 0 if out["pass"] == out["total"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
