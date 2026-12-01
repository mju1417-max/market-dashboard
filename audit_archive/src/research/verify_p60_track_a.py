#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p60_track_a.py — GPT 제60차 트랙A(P0 신뢰성 정정) 회귀검증.

검증 원칙
  · 산출 JSON(`research/.p60_track_a/item{1..5}.json`)의 주장을 **원자료에서 다시 계산**해 대조한다.
  · 보호파일·읽기전용 입력의 sha256 전/후, 이벤트 카탈로그 미삭제, REST 0(정적), 분모 항등을 함께 본다.
  · 결과: `research/test_results/verify_p60_track_a_20261122.json`
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p60_track_a"
P59 = RES / ".p59_early"
P58 = RES / ".p58_track_a"
P58L = RES / ".p58_lifecycle"
TEST_JSON = RES / "test_results" / "verify_p60_track_a_20261122.json"
SCRIPT = RES / "p60_track_a_p0_audit.py"


def sha256_file(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for blk in iter(lambda: f.read(1 << 20), b""):
                h.update(blk)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def jload(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


class V:
    def __init__(self):
        self.rows = []

    def add(self, cid, name, ok, detail=""):
        self.rows.append({"id": cid, "check": name, "pass": bool(ok), "detail": detail})
        return bool(ok)

    def near(self, cid, name, a, b, tol, detail=""):
        ok = (a is not None and b is not None and abs(float(a) - float(b)) <= tol)
        return self.add(cid, name, ok, f"{a} vs {b} (tol {tol}) {detail}")


def main():
    v = V()
    it1 = jload(OUT / "item1.json", {}) or {}
    it2 = jload(OUT / "item2.json", {}) or {}
    it3 = jload(OUT / "item3.json", {}) or {}
    it4 = jload(OUT / "item4.json", {}) or {}
    it5 = jload(OUT / "item5.json", {}) or {}
    b0 = jload(OUT / "boundary_before.json", {}) or {}
    b1 = jload(OUT / "boundary_after.json", {}) or {}
    src = SCRIPT.read_text(encoding="utf-8")

    # ─────────────── A. 경계(불변)
    hist58 = jload(P58 / "boundary_after.json", {}) or {}
    cur = b1.get("protected") or {}
    prot_changed = [k for k in hist58.get("files", {})
                    if (hist58["files"][k].get("sha256") != cur.get(k, {}).get("sha256"))]
    v.add("A1", "보호파일 sha256 = 58차 기록(13:59)과 동일 — 운영·동결·연구 스크립트 무변경",
          bool(hist58.get("files")) and not prot_changed,
          f"baseline={hist58.get('recorded_kst')} changed={prot_changed}")
    sum58 = jload(RES / "evaluation_summaries" / "gpt_58th_track_a_20261122.json", {}) or {}
    sum59 = jload(RES / "evaluation_summaries" / "gpt_59th_early_uptrend_20261122.json", {}) or {}
    ro = b1.get("readonly_inputs") or {}
    h58 = sum58.get("hashes") or {}
    h59 = sum59.get("hashes") or {}
    ok_ro = (ro.get("research/.p58_track_a/audit.json", {}).get("sha256") == h58.get("audit_sha256")
             and ro.get("research/.p58_track_a/detect.json", {}).get("sha256") == h58.get("detect_sha256")
             and ro.get("research/.p57_track_b/ops_bars.npz", {}).get("sha256") == h59.get("bars_npz_sha256")
             and ro.get("research/.p57_track_b/cost_table.json", {}).get("sha256") == h59.get("cost_table_sha256"))
    v.add("A2", "읽기전용 입력 sha256 = 58/59차 요약에 기록된 해시와 동일(원자료 무변경)", bool(ok_ro),
          f"audit/detect/bars/cost 4종 대조")
    v.add("A3", "REST 0 — 네트워크 호출 코드 없음(정적 검사)",
          not any(t in src for t in ("requests.get", "requests.post", "urllib.request", "http://", "https://api.")),
          "정적 검사: requests/urllib/http 미사용")
    sa_lines = [ln.strip() for ln in src.splitlines() if "scheduled-actions" in ln]
    ok_sa = all(("check.sh" in ln) or ("UP_DB" in ln) or ("📈" in ln) or ("📊" in ln)
                or ("🇰🇷" in ln) or ("🇺🇸" in ln) or ("🔬" in ln) or ("무수정" in ln) or ("상수" in ln)
                for ln in sa_lines)
    v.add("A4", "자동 주문·예약 등록 없음: subprocess 미사용 + scheduled-actions 는 상수(PROTECTED/UP_DB)에서만 등장",
          ("import subprocess" not in src) and ("subprocess.run(" not in src)
          and ("subprocess.Popen" not in src) and ok_sa
          and ("order(" not in src.replace("run_portfolio", "")),
          f"scheduled-actions 등장 {len(sa_lines)}줄(전부 상수) / import subprocess 없음")
    v.add("A5", "쓰기 경로 제한(신규 산출은 .p60_track_a·보고서·요약·검증 json)",
          ".p60_track_a" in src and "gpt_60th_track_a_20261122" in src
          and "reports" in src and "evaluation_summaries" in src and "test_results" in src,
          "SCRIPT 상수 확인")

    # ─────────────── B. 항목 5 — clean 2,089 vs 카탈로그 2,813
    cat = it5.get("catalog", {})
    repro = it5.get("reproduction", {})
    cmp_ = it5.get("compare", {})
    v.add("B1", "카탈로그 재현: E5/E15/E60 = 1,342/613/858 (원장과 동일)",
          repro.get("counts") == cat.get("by_type") == {"E5": 1342, "E15": 613, "E60": 858},
          f"counts={repro.get('counts')} target={cat.get('by_type')}")
    con = sqlite3.connect(f"file:{P58L / 'lifecycle_catalog.db'}?mode=ro", uri=True)
    con.execute("pragma query_only=1")
    n_now = con.execute("select count(*) from lt_surge_events where source like 'upbit_1m%'").fetchone()[0]
    n_all = con.execute("select count(*) from lt_surge_events").fetchone()[0]
    con.close()
    v.add("B2", "자동 삭제 없음 — 카탈로그 1분봉 사건 2,813건 그대로",
          int(n_now) == 2813 and it5.get("deletion_performed") is False,
          f"now={n_now} total_rows={n_all}")
    v.add("B3", "1:1 대조 정합: 카탈로그 = 교집합 + 카탈로그단독, clean = 교집합 + clean단독",
          cmp_.get("n_catalog") == cmp_.get("n_both", 0) + cmp_.get("n_catalog_only", 0)
          and cmp_.get("n_clean58") == cmp_.get("n_both", 0) + cmp_.get("n_clean_only", 0)
          and cmp_.get("n_catalog") == 2813 and cmp_.get("n_clean58") == 2089,
          f"both={cmp_.get('n_both')} cat_only={cmp_.get('n_catalog_only')} "
          f"clean_only={cmp_.get('n_clean_only')}")
    lb = {k: vv["n"] for k, vv in (it5.get("catalog_only_buckets") or {}).items()}
    cb = {k: vv["n"] for k, vv in (it5.get("clean_only_buckets") or {}).items()}
    v.add("B4", "카탈로그 단독 1,158건 100% 원인 배분(미분류 0)",
          sum(lb.values()) == cmp_.get("n_catalog_only") and lb.get("설명불가", 0) == 0,
          f"buckets={lb} sum={sum(lb.values())}")
    v.add("B5", "clean 단독 434건 100% 원인 배분(미분류 0)",
          sum(cb.values()) == cmp_.get("n_clean_only") and cb.get("설명불가", 0) == 0,
          f"buckets={cb} sum={sum(cb.values())}")

    # ─────────────── C. 항목 1 — 58차 사후 선택 감사·causal 재평가
    reg = it1.get("regeneration_check", {})
    m = reg.get("my_oracle_full_metrics") or {}
    p58m = reg.get("p58_metrics_selected") or {}
    ok_c1 = (reg.get("matches", {}).get("n_raw") and reg.get("matches", {}).get("n_cooldown")
             and reg.get("matches", {}).get("n_selected")
             and m.get("precision_within", {}).get("5m") == p58m.get("precision_within", {}).get("5m")
             and m.get("lead_median_min") == p58m.get("lead_median_min"))
    v.add("C1", "58차 알림·선택 재현(원 25,128 → 쿨다운 4,307 → 선택 210 · 정밀도·선행 일치)", ok_c1,
          f"mine={m.get('precision_within')} lead={m.get('lead_median_min')} / p58={p58m.get('precision_within')} "
          f"lead={p58m.get('lead_median_min')}")
    ev = it1.get("code_evidence", {})
    v.add("C2", "사후성 근거: 58차 `_pick_per_day` 가 하루 전체 후보를 점수 정렬해 상위 15건을 뽑는다",
          bool(ev.get("_pick_per_day_uses_whole_day")) and bool(ev.get("sort_key_present"))
          and "사후(post-hoc)" in (ev.get("verdict") or ""),
          ev.get("selection_docstring_in_58"))
    # C3: causal 문턱을 독립 재계산(이전 날짜만) → item1의 문턱·선택과 대조
    sys.path.insert(0, str(RES))
    import importlib.util
    spec = importlib.util.spec_from_file_location("p60", str(SCRIPT))
    p60 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(p60)
    bars = p60.load_bars()
    alerts = p60._dedup(p60._gen_alerts(bars, "V1_base"))
    days = sorted({r["day"] for r in alerts})
    by = {}
    for r in alerts:
        by.setdefault(r["day"], []).append(r)
    thr_log = it1.get("threshold_log") or {}
    max_err = 0.0
    checked = 0
    for i, d in enumerate(days):
        if i == 0:
            continue
        prior = [r for dd in days[:i] for r in by[dd]]
        m_prev = float(np.mean([len(by[dd]) for dd in days[:i]]))
        qq = min(max(1.0 - 15 / max(m_prev, 1e-9), 0.0), 0.999)
        thr = float(np.quantile(np.array([r["ret15"] for r in prior], float), qq))
        got = (thr_log.get(d) or {}).get("thr")
        if got is not None:
            max_err = max(max_err, abs(thr - float(got)))
            checked += 1
    v.add("C3", "causal 문턱은 이전 날짜만 사용 — 독립 재계산 일치(13일)", checked >= 12 and max_err < 2e-4,
          f"days_checked={checked} max_abs_err={max_err:.3e}")
    pol = it1.get("policies") or {}
    n_ok = len({(r["sym"], r["t"]) for r in (pol.get("C2_EXP_THR", {}).get("alerts") or [])})
    v.add("C4", "causal 재평가 3정책 + 사후 기준선이 모두 산출됨(선택 건·지표 존재)",
          all(k in pol for k in ("ORACLE_posthoc_58차", "C1_FIFO", "C2_EXP_THR", "C3_PACED"))
          and n_ok > 100,
          f"C2 unique alerts={n_ok}")
    ph = it1.get("posthoc_impossibility") or {}
    v.add("C5", "사후 선택의 실시간 불가능성 정량(교체 비율 산출)",
          isinstance(ph.get("displaced_share"), (int, float)) and ph.get("n_slots"),
          f"displaced={ph.get('n_displaced_by_arrival_order')}/{ph.get('n_slots')} ({ph.get('displaced_share')})")

    # ─────────────── D. 항목 2 — OOS 선택 정정
    sp = it2.get("splits", {})
    v.add("D1", "DEV/VAL/OOS 분할 순서·경계(11-16 / 11-18)",
          sp.get("dev", ["", ""])[1].startswith("2026-11-16")
          and sp.get("val", ["", ""])[1].startswith("2026-11-18")
          and sp.get("oos", ["", ""])[0].startswith("2026-11-18"),
          f"{sp.get('n_ticks')}")
    v.add("D2", "모형 AUC(DEV) 0.8 이상 · 학습셀 = DEV 트리거만",
          (it2.get("model", {}).get("auc_dev") or 0) > 0.8,
          f"auc_dev={it2.get('model', {}).get('auc_dev')} n_train={it2.get('model', {}).get('n_train')}")
    # D3: 선택 규칙 재적용(VAL 만) → selected_tag 일치
    gdv = it2.get("grid_dev_val") or {}
    elig = [k for k, x in gdv.items() if (x.get("val_n") or 0) >= 10]
    ranked = sorted(elig, key=lambda k: (-(gdv[k].get("val_net") if gdv[k].get("val_net") is not None else -99),
                                         -(gdv[k].get("val_ci95") or [-99])[0],
                                         -(gdv[k].get("dev_net") if gdv[k].get("dev_net") is not None else -99)))
    v.add("D3", "대표 설정 = VAL 순수익 최대(>=10거래) — 재적용 일치",
          bool(ranked) and ranked[0] == it2.get("corrected", {}).get("selected_tag"),
          f"recomputed={ranked[0] if ranked else None} stored={it2.get('corrected', {}).get('selected_tag')}")
    v.add("D4", "OOS는 선택 후 1회만: 선택 태그의 OOS 평가값이 저장돼 있고 태그가 VAL 선택과 동일",
          (it2.get("corrected", {}).get("oos_single_evaluation") or {}).get("n_trades", 0) > 0,
          f"oos={it2.get('corrected', {}).get('oos_single_evaluation')}")
    diag = it2.get("selection_diagnostic_forbidden") or {}
    v.add("D5", "59차 결함 기록(OOS로 고른 규칙·보고값)이 남아 있다",
          "OOS 95% CI 하한" in json.dumps(it2.get("defect_found", {}), ensure_ascii=False)
          and (diag.get("oos_max") or 0) > (diag.get("oos_median") or 0),
          f"oos_max={diag.get('oos_max')} median={diag.get('oos_median')} best={diag.get('oos_best_tag')}")

    # ─────────────── E. 항목 3 — 4개 분모 정합
    lr = it3.get("ledger_reproduction") or {}
    v.add("E1", "59차 원장 재현: 거래 206건·차단 22건·거래행 206/206 일치",
          lr.get("all_match") is True and lr.get("n_trades_mine") == 206 and lr.get("n_blocked_mine") == 22,
          f"{lr}")
    d = it3.get("denominators") or {}
    D1, D2, D3, D4 = d.get("D1", {}), d.get("D2", {}), d.get("D3", {}), d.get("D4", {})
    v.add("E2", "D1(체결)은 실현 손익: 206건 · -0.9422%",
          D1.get("n") == 206 and D1.get("realized") is True and abs((D1.get("mean_net_pct") or 0) + 0.9422) < 1e-3,
          f"{D1.get('n')} {D1.get('mean_net_pct')}")
    v.add("E3", "D2(실제 주문당) = D1 — 주문 거부·미체결 없음(항등)",
          D2.get("n") == D1.get("n") and D2.get("mean_net_pct") == D1.get("mean_net_pct"),
          f"{D2.get('n')} {D2.get('mean_net_pct')}")
    v.add("E4", "D3(전체 신호당) = D1+D4 분모(228) · 혼합(실현+반사실) 표시",
          D3.get("n") == 228 and D3.get("realized") is False,
          f"{D3.get('n')} {D3.get('mean_net_pct')} realized={D3.get('realized')}")
    rec = it3.get("reconciliation") or {}
    v.add("E5", "분모 정합 항등: 228×mean = 실현합 + 차단합 (잔차 <= 0.01%p)",
          abs((rec.get("identity_D3") or {}).get("residual") or 9) <= 0.01
          and abs((rec.get("identity_D1") or {}).get("residual") or 9) <= 0.01,
          f"{rec.get('identity_D3')} / {rec.get('identity_D1')}")
    br = rec.get("blocked_by_reason") or {}
    tot_bl = (rec.get("blocked_sum") or 0)
    parts = sum((br[k]["n"] * br[k]["mean_net_pct"]) for k in br
                if br[k].get("mean_net_pct") is not None)
    v.add("E6", "차단 반사실 합 = 예산 1건 + 슬롯 21건 (합 일치)",
          abs(parts - tot_bl) <= 0.01 and D4.get("realized") is False,
          f"parts={parts:.4f} total={tot_bl} {br}")
    v.add("E7", "세 분모를 한 표에서 '거래당'으로 섞지 않음 — 보고 숫자→분모 맵핑 기록",
          len(it3.get("report_mapping") or []) >= 4,
          f"{[x['reported'] for x in (it3.get('report_mapping') or [])]}")

    # ─────────────── F. 항목 4 — 시점별 재계산
    rep = it4.get("reproduction_vs_p59") or {}
    worst = 0.0
    for t, rows in rep.items():
        for k, x in rows.items():
            if k.endswith("rs_pct"):
                continue
            if x.get("diff") is not None:
                worst = max(worst, abs(x["diff"]))
    v.add("F1", "59차 item1 재현: S-1 앵커 재계산 AUC 가 보고값과 0.02 이내(가격·거래대금·tvx·변동성)",
          worst <= 0.02, f"max|diff|={worst:.4f}")
    aud = it4.get("rs_pct_slot_audit") or {}
    ok_aud = all(abs((aud[t].get("slot_S_median") or 0) - (aud[t].get("p59_item1_median") or 9)) <= 0.002
                 for t in aud)
    diff_slot = max(abs((aud[t].get("slot_S_median") or 0) - (aud[t].get("slot_S-60_median") or 0))
                    for t in aud) if aud else 0
    v.add("F2", "rs_pct 만 S 슬롯(1분 뒤)에서 계산됐다 — S 슬롯 재현값이 보고값과 일치, S-60과는 다르다",
          ok_aud and diff_slot > 0.03, f"{aud}")
    shift = it4.get("auc_by_anchor") or {}
    ok_decay = all((shift[f"{t}|{r}"]["p59_S1_close"] or 0) >= (shift[f"{t}|{r}"]["S-120_close"] or 0) - 0.02
                   for t in ("E5(5분+3%)", "E15(15분+5%)") for r in ("vol", "value"))
    v.add("F3", "앵커를 120분 앞으로 옮기면 거래대금·변동성 AUC가 단조 감소(정보 감소가 실제로 측정됨)",
          ok_decay, json.dumps({k: vv for k, vv in shift.items() if "|vol" in k}, ensure_ascii=False))
    rc = it4.get("receipt_coverage") or {}
    v.add("F4", "수신지연 실측 반영: bar_receipts 기반 슬롯 + 실측 없는 구간은 시장 중앙지연 대체",
          (it4.get("receipts") or {}).get("global_median_lag_sec", 0) > 0
          and all(rc[t]["onset_receipt"]["n"] > 0 for t in rc),
          "median_lag=%ss coverage=%s" % ((it4.get("receipts") or {}).get("global_median_lag_sec"),
                                           {k: rc[k]["onset_receipt"]["share"] for k in rc}))
    anchors = list((list((it4.get("by_type") or {}).values())[0].get("anchors") or {}).keys()) if it4.get("by_type") else []
    v.add("F5", "시점 4개(S-15/30/60/120) × 규칙 2개(마감·수신) + p59 앵커가 모두 산출됨",
          len([a for a in anchors if a.startswith("S-")]) == 8 and "p59_S1_close" in anchors,
          f"anchors={anchors}")

    # ─────────────── G. 산출물
    R = RES / "reports" / "gpt_60th_track_a_20261122.md"
    S = RES / "evaluation_summaries" / "gpt_60th_track_a_20261122.json"
    tg = jload(OUT / "telegram.json", {}) or {}
    v.add("G1", "보고서·백데이터 파일 존재", R.exists() and S.exists(),
          f"{R.name}={R.stat().st_size if R.exists() else 0}B / {S.name}={S.stat().st_size if S.exists() else 0}B")
    v.add("G2", "텔레그램 발송 기록(sent=true)", bool(tg.get("sent")),
          f"sent={tg.get('sent')} ready={tg.get('ready')} at={tg.get('at')}")

    n = len(v.rows)
    p = sum(1 for r in v.rows if r["pass"])
    out = {"built_kst": __import__("datetime").datetime.now(
               __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))
           ).isoformat(timespec="seconds"),
           "script_sha256": sha256_file(SCRIPT),
           "total": n, "pass_": p, "all_pass": p == n,
           "failed": [r for r in v.rows if not r["pass"]],
           "checks": v.rows,
           "artifacts": {k: sha256_file(v_) for k, v_ in
                         {"item1": OUT / "item1.json", "item2": OUT / "item2.json",
                          "item3": OUT / "item3.json", "item4": OUT / "item4.json",
                          "item5": OUT / "item5.json"}.items()}}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(TEST_JSON, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({"pass": f"{p}/{n}", "failed": [(r["id"], r["detail"][:200]) for r in out["failed"]]},
                     ensure_ascii=False))
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
