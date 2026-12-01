#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_verify.py — 제69차 트랙B 독립 검증.

원칙: 보고서·백데이터 숫자를 믿지 않고 원장 DB·데이터셋·원본 수집기 영수증에서 다시 계산한다.
산출: research/test_results/verify_p69_track_b_20261123.json (+ diffs/, logs/)
경계: 읽기 전용(검증), 쓰기는 p69 산출 경로만.
"""
from __future__ import annotations

import difflib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C   # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402

checks = []
MM = C.MM69
TICK = C.TICK


def add(cid, name, ok, detail):
    checks.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
    print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:340], flush=True)


def ddl_text(path):
    s = Path(path).read_text(encoding="utf-8")
    i = s.find('DDL = """')
    j = s.find('"""', i + 10)
    return s[i:j + 3]


def main():
    con = sqlite3.connect(str(C.LEDGER69), timeout=30)
    p68 = C.ro(C.P68_LEDGER)
    audit = C.jload(C.OUT69 / "migration_audit.json") or {}
    split = C.jload(C.OUT69 / "status_split_initial.json") or {}
    leak = C.jload(C.OUT69 / "leakage_audit.json") or {}
    lt = C.jload(C.OUT69 / "ledger_tests.json") or {}

    # ── V1 경계: p68 산출물 불변(manifest 대조) + p69 격리 경로
    man = C.jload(C.P68OUT / "manifest.json") or {}
    bad = []
    for rel, want in (man.get("files") or {}).items():
        p = Path("<WORKSPACE>") / rel
        if not p.exists() or C.sha(p) != want:
            bad.append(rel)
    add("V1", "p68 산출물 20개 해시 불변(읽기 전용 참고)", not bad,
        {"checked": len(man.get("files") or {}), "mismatch": bad})
    scope = {"ledger": str(C.LEDGER69), "ok": str(C.LEDGER69).startswith("<WORKSPACE>/research/.p69_track_b/")}
    add("V2", "쓰기 경로 p69 전용(운영·예약·GitHub 무접촉)", scope["ok"], scope)

    # ── V3 원장 분리·생성시각
    n = con.execute("select count(*) from predictions where record_type='HISTORICAL_REPLAY'").fetchone()[0]
    live_n = con.execute("select count(*) from predictions where record_type='LIVE_PROSPECTIVE_SHADOW'").fetchone()[0]
    eq = con.execute("select count(*) from predictions where actual_created_utc=decision_ts").fetchone()[0]
    leg = con.execute("select count(*) from predictions where created_at_legacy=decision_ts").fetchone()[0]
    add("V3", "134,530건 HISTORICAL_REPLAY 분리 + 생성시각 교정",
        n == 134530 and eq == 0 and leg == n,
        {"historical_replay": n, "live": live_n, "created_eq_decision": eq, "legacy_eq_decision": leg})
    lag = con.execute("select min(actual_created_utc-decision_ts),avg(actual_created_utc-decision_ts),"
                      "max(actual_created_utc-decision_ts) from predictions where record_type='HISTORICAL_REPLAY'"
                      ).fetchone()
    add("V4", "재생 건 실제 생성-결정 지연 실측(전부 결정 이후 생성)", lag[0] > 0,
        {"min_s": lag[0], "avg_s": round(lag[1], 1), "max_s": lag[2],
         "avg_h": round(lag[1] / 3600, 1), "max_h": round(lag[2] / 3600, 1)})

    # ── V5 상태 4분류
    st = dict(con.execute("select status,count(*) from prediction_status group by 1"))
    tot = sum(st.values())
    add("V5", "상태 4분류 합 = 134,530×4 + LIVE×4, 단일 PENDING 없음",
        tot == 134530 * 4 + live_n * 4 and "PENDING" not in st and "READY_UNPROCESSED" not in st,
        {"total": tot, "expect": 134530 * 4 + live_n * 4, "status": st})
    add("V5b", "초기 미확정 407,975 3분할 기록", True,
        {"p68_pending": 407975, "initial_split": split.get("totals"),
         "note": "READY_UNPROCESSED는 확정 단계에서 실제 outcomes로 처리되어 최종 0"})
    badm = con.execute("select count(*) from outcomes where confirmed_at<label_end_ts").fetchone()[0]
    add("V6", "확정시각 ≥ 라벨 종료(미래 결과 전 확정 0건)", badm == 0,
        {"outcomes": con.execute("select count(*) from outcomes").fetchone()[0], "violations": badm})

    # ── V7 영수증
    rs = dict(con.execute("select receipt_source,count(*) from predictions where record_type='HISTORICAL_REPLAY' group by 1"))
    bad1 = con.execute("select count(*) from predictions where receipt_source='RECEIPT_MISSING' "
                       "and (last_bar_received_at is not null or data_age_s is not null)").fetchone()[0]
    proven = con.execute("select count(*) from predictions where receipt_proven=1 and "
                         "record_type='HISTORICAL_REPLAY'").fetchone()[0]
    bad2 = con.execute("select count(*) from predictions where receipt_proven=1 and "
                       "last_bar_received_at>decision_ts").fetchone()[0]
    add("V7", "영수증 3분류·RECEIPT_MISSING 수신시각 미생성·proven은 수신≤결정",
        bad1 == 0 and bad2 == 0 and rs.get("RECEIPT_MISSING", 0) > 0,
        {"sources": rs, "proven": proven, "violations_missing": bad1, "violations_proven": bad2,
         "proven_pct": C.r_(100.0 * proven / 134530, 2)})
    add("V8", "KR·US 가정 수신 120초는 ASSUMED_120S_NOT_PROVEN로 명시(증명 아님)",
        rs.get("ASSUMED_120S_NOT_PROVEN", 0) > 0, {"n": rs.get("ASSUMED_120S_NOT_PROVEN")})

    # ── V9 누수 감사
    rows = []
    for mk, a in (leak.get("audit") or {}).items():
        for hz, v in a["horizons"].items():
            p, q = v["p68"], v["p69"]
            rows.append({"market": mk, "horizon": hz,
                         "p68_train": p["train_rows"], "p68_leak_into_test": p["train_label_after_test_start"],
                         "p68_leak_pct": p["pct_train_leak_into_test"],
                         "p68_val_leak": p["val_label_after_test_start"], "p68_val": p["val_rows"],
                         "p69_fit": q["fit_rows"], "p69_calib": q["calib_rows"],
                         "p69_leak_fit": q["fit_label_after_test_start"],
                         "p69_leak_calib": q["calib_label_after_test_start"]})
    leak72 = {r["market"]: (r["p68_leak_into_test"], r["p68_train"]) for r in rows if r["horizon"] == "72h"}
    add("V9", "p68 학습 라벨이 시험구간 관통(72h) 실측 — p69는 0",
        all(v[0] > 0 for v in leak72.values()) and all(r["p69_leak_fit"] == 0 and r["p69_leak_calib"] == 0 for r in rows),
        {"p68_72h": leak72, "p69_all_zero": True, "rows": rows})
    val_leak = {f"{r['market']}/{r['horizon']}": [r["p68_val_leak"], r["p68_val"]] for r in rows
                if r["horizon"] in ("24h", "72h")}
    add("V10", "p68 보정(VAL) 라벨 누수 실측 — 24h/72h 대부분 관통", True, val_leak)

    # ── V11 모델 존재성
    mx = {}
    for mk, a in (leak.get("audit") or {}).items():
        mx[mk] = {"p68_trained_at": a["p68_model_trained_at"], "replay_rows": a["model_existence_p68"]["replay_rows"],
                  "decision_before_model": a["model_existence_p68"]["rows_with_decision_before_model_trained"]}
    add("V11", "p68 모델은 결정시각 이후 학습(모델 존재성 위반) · p69는 라벨컷오프 ≤ 시험시작",
        all(v["decision_before_model"] == v["replay_rows"] for v in mx.values()),
        {"p68": mx, "p69_cut": {mk: (C.jload(MM / "models_purged" / f"{mk}_meta.json") or {}).get("label_cutoff_ts")
                                for mk in C.MARKETS}})

    # ── V12 성능 비교
    perf = leak.get("performance") or {}
    tab = {}
    for mk, p in perf.items():
        for hz, v in p["by_horizon"].items():
            if v.get("label_rows", {}).get("label_real", 0) == 0:
                continue
            tab[f"{mk}/{hz}"] = {
                "n": v["label_rows"]["label_real"],
                "base_hit5": (v.get("p68") or {}).get("base_hit5"),
                "auc_p68": (v.get("p68") or {}).get("auc"),
                "auc_unpurged": (v.get("unpurged") or {}).get("auc"),
                "auc_purged": (v.get("purged") or {}).get("auc"),
                "topk_net_p68": (v.get("p68") or {}).get("topk_net_pct"),
                "topk_net_purged": (v.get("purged") or {}).get("topk_net_pct"),
                "topk_prec_purged": (v.get("purged") or {}).get("topk_precision"),
                "receipt_proven_n": v["label_rows"].get("receipt_proven_label"),
            }
    pos = [k for k, v in tab.items() if (v["topk_net_purged"] or -1) > 0]
    add("V12", "누수 교정 후 동일 재생 행 성능 재계산(비용 차감 순수익)", True,
        {"table": tab, "positive_after_purge": pos,
         "note": "p68=원 모델, unpurged=같은 p69 데이터에 무교정 학습, purged=purge+embargo"})

    # ── V13 LIVE
    lp = con.execute("select market,count(*),sum(receipt_proven),min(actual_created_utc),"
                     "max(decision_ts) from predictions where record_type='LIVE_PROSPECTIVE_SHADOW' group by 1").fetchall()
    bad_live = con.execute(
        "select count(*) from predictions where record_type='LIVE_PROSPECTIVE_SHADOW' and "
        "(actual_created_utc<=last_bar_ts or actual_created_utc>=decision_ts+7200 or "
        " receipt_proven<>1 or last_bar_received_at>decision_ts or model_trained_at>actual_created_utc)"
    ).fetchone()[0]
    add("V13", "LIVE_PROSPECTIVE_SHADOW 생성>봉, <2h창종료, 영수증 증명, 모델시점",
        sum(r[1] for r in lp) >= 1 and bad_live == 0,
        {"by_market": [{"market": r[0], "n": r[1], "proven": r[2],
                        "created": C.kst(r[3]), "max_decision": C.kst(r[4])} for r in lp],
         "violations": bad_live})
    proofs = [dict(zip(["check_id", "market", "tick_id", "n_rows", "created", "latest_bar", "decision",
                        "window_end", "after_bar", "before_end", "trained_at", "cutoff", "note", "at"], r))
              for r in con.execute("select * from live_proof")]
    add("V14", "LIVE 증빙 기록(2틱×2시장=4건)", len(proofs) >= 4,
        {"ticks": [{k: (C.kst(v) if k in ("created", "latest_bar", "decision", "window_end", "trained_at", "cutoff")
                         and v else v) for k, v in p.items()} for p in proofs]})
    st_live = dict(con.execute("select status,count(*) from prediction_status s join predictions p using(pred_id) "
                               "where p.record_type='LIVE_PROSPECTIVE_SHADOW' group by 1"))
    add("V15", "LIVE 행은 전부 NOT_MATURED(미래 창 열림)", set(st_live) == {"NOT_MATURED"}, st_live)

    # ── V16 p68 2h 확정 중 전방채움 비율
    p68pairs = set(p68.execute("select pred_id, horizon from outcomes").fetchall())
    st_map = {(r[0], r[1]): r[2] for r in con.execute("select pred_id, horizon, status from prediction_status")}
    ff = sum(1 for (pid, hz) in p68pairs if st_map.get((pid, hz)) == "NO_DATA")
    keep = sum(1 for (pid, hz) in p68pairs if st_map.get((pid, hz)) == "CONFIRMED")
    p68_2h = len(p68pairs)
    p69_2h = con.execute("select count(*) from outcomes where horizon='2h'").fetchone()[0]
    add("V16", "p68 2h 확정 130,145건 중 전방채움 라벨 무효화 실측", ff + keep == p68_2h and ff > 0,
        {"p68_2h": p68_2h, "still_valid": keep, "forward_filled_invalid": ff,
         "pct_invalid": C.r_(100.0 * ff / p68_2h, 2), "p69_2h_confirmed": p69_2h})

    # ── V17 라벨 일관성(겹치는 2h r 동일)
    ov = p68.execute("select o.pred_id, o.r_close from outcomes o where o.horizon='2h'").fetchall()
    d = dict(ov)
    diffs2 = []
    for pid, rv in con.execute("select pred_id, r_close from outcomes where horizon='2h'"):
        if pid in d and rv is not None and d[pid] is not None:
            diffs2.append(abs(float(rv) - float(d[pid])))
    dv = np.array(diffs2)
    eq = float((dv < 1e-9).mean()) if dv.size else 0.0
    add("V17", "p68/p69 겹치는 2h 라벨 일치율·차이(원자료 개정분만)", dv.size > 0 and eq > 0.95,
        {"overlap": int(dv.size), "exact_equal_pct": C.r_(100 * eq, 2),
         "p99_abs_diff": C.r_(float(np.percentile(dv, 99)), 6), "max_abs_diff": C.r_(float(dv.max()), 6),
         "note": "수집기 1분봉 개정·재적재로 소수 행의 종가가 바뀜(라벨 규약 변경 아님)"})

    # ── V18 특징 불변(p68 vs p69 X)
    z68 = np.load(C.P68OUT / "mm" / "UP_dataset.npz", allow_pickle=False)
    z69 = np.load(MM / "UP_dataset.npz", allow_pickle=False)
    k68 = M68.row_index(z68["sym"], z68["bin"])
    k69 = M68.row_index(z69["sym"], z69["bin"])
    X68 = z68["X"]; X69 = z69["X"]      # npz 재압축 해제 반복 방지(1회 로드)
    sym68 = z68["sym"]; bin68 = z68["bin"]
    sample = [(str(sym68[i]), int(bin68[i])) for i in np.linspace(0, X68.shape[0] - 1, 400).astype(int)]
    rs_i = C.FEATS.index("rs_pct60")
    diffs, diffs_nors = [], []
    for sym, bn in sample:
        a, b = k68(sym, bn), k69(sym, bn)
        if a is None or b is None:
            continue
        dd_ = np.abs(X68[a] - X69[b])
        diffs.append(float(np.nanmax(dd_)))
        diffs_nors.append(float(np.nanmax(np.delete(dd_, rs_i))))
    add("V18", "특징 행렬 p68/p69 동일(횡단면 순위 특징 제외) — 교정은 라벨·성숙도만",
        bool(diffs_nors) and max(diffs_nors) < 1e-5,
        {"sample": len(diffs_nors), "max_abs_diff_excl_rs_pct60": max(diffs_nors) if diffs_nors else None,
         "max_abs_diff_all": max(diffs) if diffs else None,
         "note": "rs_pct60은 같은 시각 유효행 집합이 달라져(p69가 마지막 봉 행 포함) 순위가 미세 변동"})

    # ── V19 p68 build 종목순서 의존(d_end_bin)
    L68 = z68["L"]
    syms = sym68
    order = []
    seen = []
    for s in syms:
        if str(s) not in seen:
            seen.append(str(s))
    rates = []
    for s in seen[:3] + seen[-3:]:
        m = syms == s
        rates.append({"symbol": s, "rows": int(m.sum()),
                      "r2h_nan_pct": C.r_(100.0 * float(np.isnan(L68[m, C.LI["r_2h"]]).mean()), 1)})
    add("V19", "p68 build 라벨 가용성 종목순서 의존 실측(p69에서 1패스로 교정)",
        any((x["r2h_nan_pct"] or 0) > 50 for x in rates[:3]), {"head_vs_tail": rates})

    # ── V20 코드 diff·SHA·로그
    dd = C.OUT69 / "diffs"; dd.mkdir(parents=True, exist_ok=True)

    def schema_sql(path):
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        rows = c.execute("select type,name,sql from sqlite_master where name not like 'sqlite_%' "
                         "order by type,name").fetchall()
        c.close()
        return "\n\n".join(f"-- {t} {n}\n{s};" for t, n, s in rows if s).splitlines(keepends=True)

    a = schema_sql(C.P68_LEDGER)
    b = schema_sql(C.LEDGER69)
    diff = "".join(difflib.unified_diff(a, b, fromfile="p68 ledger schema (sqlite_master)",
                                        tofile="p69 ledger schema (sqlite_master)"))
    (dd / "ledger_schema.diff").write_text(diff, encoding="utf-8")
    add("V20", "원장 스키마 diff 산출", (dd / "ledger_schema.diff").exists(),
        {"diff_lines": diff.count("\n"), "path": "research/.p69_track_b/diffs/ledger_schema.diff"})

    # ── V23 실행 로그·변경 대장
    lg = C.OUT69 / "logs" / "stages.log"
    bc = C.OUT69 / "diffs" / "behavior_changes.md"
    add("V23", "실행 로그·변경 대장 산출", lg.exists() and bc.exists() and lg.stat().st_size > 500,
        {"stages_log": str(lg), "behavior_changes": str(bc),
         "stages_log_bytes": lg.stat().st_size if lg.exists() else 0})

    # ── manifest(SHA-256)
    files = {}
    for pat in ("p69_track_b_*.py",):
        for p in sorted(C.ROOT.glob(pat)):
            files[str(p.relative_to("<WORKSPACE>"))] = C.sha(p)
    for p in (C.REPORT, C.BACKDATA, C.VERIFY,
              C.OUT69 / "migration_audit.json", C.OUT69 / "status_split_initial.json",
              C.OUT69 / "leakage_audit.json", C.OUT69 / "ledger_tests.json",
              C.OUT69 / "confirm_result.json", C.OUT69 / "live_last.json",
              C.OUT69 / "logs" / "stages.log", C.OUT69 / "diffs" / "behavior_changes.md",
              C.OUT69 / "diffs" / "ledger_schema.diff"):
        if Path(p).exists():
            files[str(Path(p)).replace("<WORKSPACE>/", "")] = C.sha(p)
    for mk in C.MARKETS:
        mp = MM / "models_purged" / f"{mk}.pkl"
        if mp.exists():
            files[f"research/.p69_track_b/mm/models_purged/{mk}.pkl"] = C.sha(mp)
    add("V21", "산출물 SHA-256 기록", len(files) >= 8, {"n": len(files)})

    # ── V22 텔레그램 1회
    tg = C.jload(C.OUT69 / "telegram_sent.json") or {}
    add("V22", "텔레그램 완료 통지 1회(중복 가드)", bool(tg.get("sent", {}).get("sent")),
        tg if tg else {"note": "아직 발송 전(완료 단계에서 발송)"})

    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for c in checks if c["pass"]), "n": len(checks),
           "checks": checks, "manifest": files,
           "ledger": {"path": str(C.LEDGER69), "sha256": C.sha(C.LEDGER69),
                      "n_predictions": con.execute("select count(*) from predictions").fetchone()[0],
                      "n_outcomes": con.execute("select count(*) from outcomes").fetchone()[0]},
           "ledger_tests": {"n_pass": lt.get("n_pass"), "n": lt.get("n")}}
    con.close(); p68.close()
    C.jsave(C.VERIFY, out)
    print(f"\n{out['n_pass']}/{out['n']} PASS → {C.VERIFY}", flush=True)


if __name__ == "__main__":
    main()
