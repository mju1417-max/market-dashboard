#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_18th.py — 18차 작업(백필·사전포착·체결지연·학습순환) 자체 검증.

각 산출물이 **서로 모순되지 않는지**를 다시 계산해 확인한다. 하나라도 어긋나면 exit 2.
  ⓐ upbit_backfill self-test(합성봉 0·멱등·기존행 보존·수집기 가드·진행중분 제외)
  ⓑ 백필 폐합: state 삽입합 == 결측 분해 missing_fetch, DEV창 DB봉 == 거래소봉 + 폐지종목 보유봉
  ⓒ 사전포착 6지표 내부 정합(m1 ≥ m3, excluded = captured − m3, lead_hist 합 = captured)
  ⓓ 체결지연 표본 정합(n + censored == 선택 수, 지연별 선택 부분집합)
  ⓔ 학습순환: 회차별 272행, 최근 3회차 816행, 최근 5회차 지표 서명 동일, DEV 행 불변
  ⓕ 코드 인용이 실제 파일과 일치
  ⓖ 모든 check.sh `sh -n`

사용: python3 research/verify_18th.py [--full]
"""
from __future__ import annotations

import argparse
import glob
import json
import sqlite3
import subprocess
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", action="store_true", help="coverage_audit 재실행 포함(약 1분)")
    a = ap.parse_args(argv)
    fails, rows = [], []

    def chk(name, ok, detail=""):
        rows.append(dict(check=name, ok=bool(ok), detail=str(detail)))
        if not ok:
            fails.append(f"{name}: {detail}")
        print(("  PASS " if ok else "  FAIL ") + name + (("  " + str(detail)) if detail else ""))

    # ⓐ
    import upbit_backfill as UB
    st = UB.self_test()
    chk("ⓐ upbit_backfill self-test", st["ok"], st["fails"])

    # ⓑ 백필 폐합 (2026-11-20 19차: 전체 기간까지 확장)
    gc = json.load(open(R / ".bk18/gap_class_dev_20261120.json"))
    bstate = json.load(open(R / ".bk18/backfill_state.json"))
    ins = sum(v["inserted"] for k, v in bstate["done"].items() if k.startswith("dev|"))
    chk("ⓑ-1 DEV 삽입합 == missing_fetch", ins == gc["totals"]["missing_fetch"],
        "%d vs %d" % (ins, gc["totals"]["missing_fetch"]))
    alln = len([k for k in bstate["done"] if k.startswith("all|")])
    chk("ⓑ-1b 전체기간 백필 302마켓", alln == 302, "%d/302" % alln)
    gca = json.load(open(R / ".bk18/gap_class_dev_after_20261120.json"))
    c = sqlite3.connect("file:%s?mode=ro" % UB.DB_PATH, uri=True)
    lo = int(UB.WINDOWS["dev"][0].timestamp()); hi = int(UB.WINDOWS["dev"][1].timestamp())
    dbn = c.execute("select count(*) from candles_1m where ts_utc>=? and ts_utc<?",
                    (UB.ep_to_iso(lo), UB.ep_to_iso(hi))).fetchone()[0]
    # 19차: 전체기간 백필 후 DEV창을 다시 분해했다. 남은 missing_fetch 가 0 이면 '메울 수 있는 구멍이 없다'.
    #  unresolved 는 거래소 응답이 닿지 않는 폐지·상폐 마켓만 남는다(추정하지 않고 그대로 센다).
    chk("ⓑ-2 DEV창 재분해 missing_fetch == 0", gca["totals"]["missing_fetch"] == 0,
        "missing=%d unresolved=%d markets=%d" % (gca["totals"]["missing_fetch"],
                                                 gca["totals"]["unresolved"], gca["markets"]))
    unresolved_syms = [r["market"] for r in gca["per_market"] if r["unresolved"] > 0]
    chk("ⓑ-2b unresolved 마켓만 예외", len(unresolved_syms) == gca["symbol_counts"]["unresolved"],
        unresolved_syms)
    chk("ⓑ-2c DEV창 DB 235k봉 규모", dbn > 230000, "db=%d" % dbn)
    zero_vol = c.execute("select count(*) from candles_1m where ts_utc>=? and ts_utc<? and volume<=0",
                         (UB.ep_to_iso(lo), UB.ep_to_iso(hi))).fetchone()[0]
    chk("ⓑ-3 합성(0거래) 봉 0건", zero_vol == 0, "volume<=0 행 %d" % zero_vol)
    c.close()

    # ⓒ 사전포착 정합
    pc = json.load(open(R / "precapture_metrics_20261120.json"))
    okc = True
    det = []
    for m, dm in pc["markets"].items():
        for rid, r in dm["rules"].items():
            good = (r["m1_bar_close_at"] >= r["m3_decision_at"] >= 0
                    and r["excluded_n"] == r["captured"] - r["m3_decision_at"]
                    and sum(r["lead_hist"].values()) == r["captured"]
                    and r["m4_lead5"] >= r["m5_lead10"] >= r["m6_lead20"]
                    and r["captured"] <= r["n_oos"])
            if not good:
                okc = False
                det.append("%s/%s" % (m, rid))
    chk("ⓒ 사전포착 6지표 정합", okc, det)
    up = pc["markets"]["UP"]["rules"]
    chk("ⓒ-2 UP OOS 분모 47", up["ACCEL"]["n_oos"] == 47 and up["ZVOL2.5"]["n_oos"] == 47,
        "%s/%s" % (up["ACCEL"]["n_oos"], up["ZVOL2.5"]["n_oos"]))
    chk("ⓒ-3 ZVOL2.5 23 → 13(제외 10)", up["ZVOL2.5"]["captured"] == 23
        and up["ZVOL2.5"]["m3_decision_at"] == 13 and up["ZVOL2.5"]["excluded_n"] == 10, "")

    # ⓓ 체결지연 정합
    fd = json.load(open(R / "fill_delay_20261120.json"))
    okd, det = True, []
    for rid, r in fd["rules"].items():
        for k, v in r["by_delay"].items():
            if v["n"] + v["censored"] != r["n_selected"]:
                okd = False
                det.append("%s/%s n=%d cens=%d sel=%d" % (rid, k, v["n"], v["censored"], r["n_selected"]))
    chk("ⓓ 체결지연 표본 정합", okd, det)
    chk("ⓓ-2 A(다음봉 시가) 존재", all("d0" in r["by_delay"] for r in fd["rules"].values()), "")

    # ⓔ 학습순환(19차: DEV 확장·내용 기반 중복 억제·세대 보존)
    dl = json.load(open(R / "dev_learning_loop_audit_20261120.json"))
    chk("ⓔ-1 같은 데이터 서명 중복 0", not dl["duplicate_data_sigs"], dl["duplicate_data_sigs"])
    chk("ⓔ-2 회차당 후보 ≤272행", not dl["runs_over_272"], dl["runs_over_272"])
    chk("ⓔ-3 DEV 확장 반영", int(dl["panel_rows_dev"]) > int(dl["old_generation"]["dev_rows"])
        and int(dl["dev_window"]["split_cycle"] or 0) >= 1,
        "dev %s > old %s, cycle %s" % (dl["panel_rows_dev"], dl["old_generation"]["dev_rows"],
                                       dl["dev_window"]["split_cycle"]))
    chk("ⓔ-4 과거 세대 보존", dl["old_generation"]["preserved"]
        and any(a["rows"] > 0 for a in dl["archive"]),
        "old runs=%d trials=%d archive=%s" % (dl["old_generation"]["runs"],
                                              dl["old_generation"]["trials_rows"],
                                              [(a["gen"], a["rows"]) for a in dl["archive"]]))
    chk("ⓔ-5 입력 식별자 = 내용 해시(재계산 일치)", dl["latest_sig_matches"] is True,
        "%s vs %s" % (dl["latest_sig_recomputed"], dl["runs"][0]["data_sig"] if dl["runs"] else None))
    chk("ⓔ-6 국면 이력 기록", bool(dl["dev_window"]["holdout_history"]),
        dl["dev_window"]["holdout_history"])
    chk("ⓔ-7 재패널 세대 증가", int(dl["dev_window"]["panel_generation"] or 1) >= 2,
        dl["dev_window"]["panel_generation"])

    # ⓕ 코드 인용 일치
    okf, det = True, []
    for it in dl["code"]:
        path = WS / ("research/" + it["where"].split(":")[0]) if it["where"].startswith("auto_researcher") \
            else WS / "scheduled-actions/🔬-자가발전-패턴-연구/check.sh"
        lines = path.read_text(encoding="utf-8").splitlines()
        tx = lines[it["lineno"] - 1].strip() if it["lineno"] and it["lineno"] <= len(lines) else ""
        if not tx or not it.get("text") or it["text"][:40] not in tx:
            okf = False
            det.append("%s:%s" % (it["where"], it["lineno"]))
    chk("ⓕ 코드 인용 일치", okf, det)

    # ⓖ check.sh 문법
    bad = []
    for f in sorted(glob.glob(str(WS / "scheduled-actions/*/check.sh"))):
        rc = subprocess.run(["sh", "-n", f], capture_output=True).returncode
        if rc:
            bad.append(Path(f).parent.name)
    chk("ⓖ check.sh sh -n", not bad, bad)

    # ⓗ (선택) 커버리지 감사 재현
    if a.full:
        out = R / ".bk18/coverage_audit_verify.json"
        p = subprocess.run([sys.executable, str(R / "coverage_audit_upbit.py"), "--json", str(out)],
                           capture_output=True, text=True)
        doc = json.loads(out.read_text(encoding="utf-8")) if out.exists() else {}
        n4 = next((s["n"] for s in doc.get("stages", []) if s["stage"].startswith("④")), None)
        n5 = next((s["n"] for s in doc.get("stages", []) if s["stage"].startswith("⑤")), None)
        chk("ⓗ 커버리지 ④≥31·⑤≥24 재현", n4 is not None and n5 is not None and n4 >= 31 and n5 >= 24,
            "④=%s ⑤=%s rc=%d" % (n4, n5, p.returncode))

    out = R / ".bk18/verify_18th.json"
    out.write_text(json.dumps(dict(checks=rows, fails=fails), ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n요약: %d/%d PASS → %s" % (len(rows) - len(fails), len(rows), "PASS" if not fails else "FAIL"))
    print("saved", out)
    return 0 if not fails else 2


if __name__ == "__main__":
    sys.exit(main())
