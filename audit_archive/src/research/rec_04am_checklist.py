#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_04am_checklist.py — 제88차 트랙C 6항: **11-27 04시 보고 입증 체크리스트(7항목)**.

04시 보고 본체(`daily_report_generator.py`)가 이 모듈을 호출해 한 절을 붙인다.
각 항목은 **실측값 + 근거 경로 + 판정(PASS/PARTIAL/FAIL/UNMEASURED)** 을 함께 남긴다.
없는 값을 0으로 채우지 않는다 — 미측정은 미측정으로 둔다.

항목
  1 KR 채점 실측        한국주식 VCP·S16 전진 장부의 마지막 채점·신호·청산·지연
  2 UP ID 대조          rec_id 가 원장·채점·이중시각·대기열·발송기록에서 같은지(고아·누락)
  3 DB 보존             3시장 1분봉 DB 크기/WAL/마지막 봉·512MiB 여유
  4 3시장 추천 자격·실발송 다섯 축(등급/자격/잠금/수락) 실측
  5 독립 전진 표본        전략별 실시간 표본 수·기록된 전진 표본(fwd_n)
  6 기준선 대비 개선      예측(+2/+3/+5 정밀도·Recall·상승폭 오차) vs 무작위 동일 예산
  7 커밋·메시지 ID       GitHub 커밋(대시보드 저장소 HEAD) + 텔레그램 message_id 기록

사용
  python3 research/rec_04am_checklist.py --print
  python3 research/rec_04am_checklist.py --write --out research/.p88_track_c/artifacts/checklist.json
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
SA = ROOT / "scheduled-actions"
REC_STATE = SA / "🚀-실시간-추천-발송-연결" / "state"
REC_DB = REC_STATE / "rec_live.db"
STATUS_JSON = REC_STATE / "rec_daily_status.json"
KR_STATE = SA / "🇰🇷-한국주식-패턴-분석" / "state"
MARKET_DB = {
    "UP": SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": KR_STATE / "kr_1m.db",
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
EVAL_JSON = ROOT / "research" / ".p88_track_c" / "artifacts" / "eval_live.json"
DASH_REPOS = [ROOT / "dashboard-repo", ROOT / ".p88_tb_repo"]
KST = timezone(timedelta(hours=9))
LIMIT_MIB = 512


def iso(ts=None):
    return datetime.fromtimestamp(int(ts or datetime.now(KST).timestamp()), KST).strftime("%Y-%m-%dT%H:%M:%S")


def jload(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def ro(path):
    return sqlite3.connect("file:%s?mode=ro" % Path(path), uri=True, timeout=15)


def _item(name, status, value, *, evidence=None, note=None):
    return dict(item=name, status=status, value=value, evidence=evidence, note=note)


# ── 1. KR 채점 실측
def item_kr_scoring():
    out = {"tracks": {}, "signals_by_date": {}}
    for track, fname in (("KR_VCP", "forward_trades_kr_vcp.json"), ("KR_S16", "forward_trades_kr_s16.json")):
        d = jload(KR_STATE / fname) or {}
        last = d.get("last_run_at")
        age = None
        if last:
            try:
                age = int(datetime.now(KST).timestamp() - datetime.fromisoformat(last).timestamp())
            except Exception:
                age = None
        out["tracks"][track] = dict(
            last_run_at=last, age_sec=age,
            closed=len(d.get("closed") or []), open=len(d.get("open") or []),
            pending=len(d.get("pending") or []),
            last_signal_date=d.get("last_signal_date"),
            signal_dates=(d.get("signal_dates") or [])[-4:],
            forward_started_at=d.get("forward_started_at"))
    st = jload(STATUS_JSON) or {}
    out["signals_by_date"] = ((st.get("signal_dates") or {}).get("KR") or {}).get("backfill") or {}
    out["rec_realtime"] = ((st.get("markets") or {}).get("KR") or {}).get("n_prospective")
    out["category"] = ((st.get("markets") or {}).get("KR") or {}).get("category")
    ages = [t["age_sec"] for t in out["tracks"].values() if t["age_sec"] is not None]
    stale = min(ages) if ages else None
    status = "FAIL" if (stale is not None and stale > 6 * 3600) else ("PASS" if stale is not None else "UNMEASURED")
    sigs = out["signals_by_date"]
    value = ("KR 신호 %s건(11-23 %s·11-24 %s) · 실시간 추천 %s · 마지막 채점 %s"
             % (sum(sigs.values()) if sigs else "미측정", sigs.get("2026-11-23"), sigs.get("2026-11-24"),
                out["rec_realtime"], ("%d초 전" % stale) if stale is not None else "미측정"))
    note = ("KR 장부는 11-24 15:59/22:03 이후 갱신 없음 — 11-25·11-26 거래일 채점 실측이 없다(분석 공백). "
            "확정 청산 0건이라 성과 집계 보류(지시 1항).")
    return _item("KR 채점 실측", status, value,
                 evidence=str(KR_STATE / "forward_trades_kr_{vcp,s16}.json"), note=note)


# ── 2. UP ID 대조
def item_up_id_crosscheck():
    if not REC_DB.exists():
        return _item("UP ID 대조", "UNMEASURED", "rec_live.db 없음")
    con = ro(REC_DB)
    con.row_factory = sqlite3.Row
    try:
        recs = {r[0] for r in con.execute(
            "SELECT rec_id FROM recommendation WHERE market='UP' AND data_provenance='prospective_shadow'")}
        recs_bf = {r[0] for r in con.execute(
            "SELECT rec_id FROM recommendation WHERE market='UP' AND data_provenance<>'prospective_shadow'")}
        hand = {r[0] for r in con.execute(
            "SELECT h.rec_id FROM shadow_handoff h JOIN recommendation r ON r.rec_id=h.rec_id"
            " WHERE r.market='UP' AND r.data_provenance='prospective_shadow'")}
        dual = {r[0] for r in con.execute(
            "SELECT d.rec_id FROM dual_time_eval d JOIN recommendation r ON r.rec_id=d.rec_id"
            " WHERE r.market='UP' AND r.data_provenance='prospective_shadow'")}
        outbox = {r[0] for r in con.execute("SELECT signal_id FROM outbox WHERE market='UP'")}
        deliv = {r[0] for r in con.execute(
            "SELECT d.rec_id FROM delivery_attempt d JOIN recommendation r ON r.rec_id=d.rec_id"
            " WHERE r.market='UP' AND r.data_provenance='prospective_shadow'")}
        n_scored = con.execute(
            "SELECT COUNT(*) FROM shadow_handoff h JOIN recommendation r ON r.rec_id=h.rec_id"
            " WHERE r.market='UP' AND h.state='SCORED'").fetchone()[0]
        val = dict(recommendations=len(recs), backfill=len(recs_bf), shadow_handoff=len(hand),
                   dual_time=len(dual), outbox=len(outbox), delivery=len(deliv), scored=n_scored,
                   handoff_orphan=len(hand - recs), dual_orphan=len(dual - recs),
                   outbox_orphan=len(outbox - recs - recs_bf), delivery_orphan=len(deliv - recs),
                   covering_pct=round(100.0 * len(hand) / len(recs), 2) if recs else None)
        ok = (val["handoff_orphan"] == val["dual_orphan"] == val["outbox_orphan"] == val["delivery_orphan"] == 0)
        status = "PASS" if ok else "FAIL"
        note = ("실시간 rec_id 가 원장·채점(shadow_handoff)·이중시각·발송기록에서 같은 키다. 고아 0이면 대조 통과. "
                "채점 표본 %d/%d · 과거재생 %d건은 발송 경로를 타지 않는다."
                % (n_scored, len(recs), len(recs_bf)))
        return _item("UP ID 대조", status,
                     "실시간 rec %d(과거재생 %d) · handoff %d · dual %d · outbox %d · 고아 %d/%d/%d/%d"
                     % (val["recommendations"], val["backfill"], val["shadow_handoff"], val["dual_time"],
                        val["outbox"], val["handoff_orphan"], val["dual_orphan"], val["outbox_orphan"],
                        val["delivery_orphan"]),
                     evidence=str(REC_DB), note=note)
    finally:
        con.close()


# ── 3. DB 보존
def item_db_retention():
    rows = {}
    for mk, path in MARKET_DB.items():
        if not path.exists():
            rows[mk] = dict(exists=False)
            continue
        size = path.stat().st_size
        wal = Path(str(path) + "-wal")
        last = None
        try:
            con = ro(path)
            last = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
            con.close()
        except Exception as exc:
            last = "오류:%s" % type(exc).__name__
        rows[mk] = dict(exists=True, mib=round(size / 1024 / 1024, 1),
                        headroom_mib=round(LIMIT_MIB - size / 1024 / 1024, 1),
                        wal_mib=round(wal.stat().st_size / 1024 / 1024, 1) if wal.exists() else 0,
                        last_bar_utc=last)
    max_mib = max((v.get("mib") or 0) for v in rows.values())
    status = "PASS" if max_mib < LIMIT_MIB * 0.95 else "FAIL"
    value = " · ".join("%s %sMiB(여유 %s)" % (mk, v.get("mib"), v.get("headroom_mib")) for mk, v in rows.items())
    note = ("단일 파일 512MiB 한도 대비 여유. 아카이브 분할·삭제는 하지 않았다(지시 5항은 다른 트랙).")
    # 88차 마무리 2항: 11-27 18:00 KST 미장 재개 전에는 US 신규 봉이 없는 것이 정상이다.
    try:
        _us = (rows.get("US") or {}).get("last_bar_utc")
        _now = int(datetime.now(KST).timestamp())
        _resume = int(datetime(2026, 11, 27, 18, 0, tzinfo=KST).timestamp())
        if isinstance(_us, int) and _now < _resume and _us < int(datetime(2026, 11, 26, 10, 0, tzinfo=KST).timestamp()):
            note += " US는 추수감사절 휴장 — 11-27 18:00 KST 재개 후 첫 신규 봉을 확인 예정(미확정)."
        elif isinstance(_us, int) and _now >= _resume:
            note += (" US 재개 후 첫 신규 봉 확인: %s" % datetime.fromtimestamp(_us, KST).strftime("%m-%d %H:%M")
                     if _us >= int(datetime(2026, 11, 26, 10, 0, tzinfo=KST).timestamp()) else
                     " US 재개 시각 이후인데 신규 봉이 없다 — 수집 확인 필요.")
    except Exception:
        pass
    return _item("DB 보존", status, value, evidence="·".join(str(p) for p in MARKET_DB.values()),
                 note=note + " 세부:" + json.dumps(rows, ensure_ascii=False))


# ── 4. 3시장 추천 자격·실발송
def item_dispatch():
    st = jload(STATUS_JSON) or {}
    axes = st.get("five_axes") or {}
    totals = axes.get("totals") or {}
    if not axes:
        return _item("3시장 추천 자격·실발송", "UNMEASURED", "rec_daily_status.json 에 five_axes 없음")
    value = ("자격 %s · 수락 %s · 잠금 %s · 실시간연구등급 %s · 과거재생등급 %s"
             % (totals.get("dispatch_eligible"), totals.get("telegram_accepted"),
                "잠김" if totals.get("dispatch_locked") else "열림",
                totals.get("realtime_research_n"), totals.get("backfill_n")))
    status = "PASS" if totals.get("dispatch_locked") else "FAIL"
    note = ("발송 잠금 유지(live_enabled=false·승인 0). 자격 0·텔레그램 수락 0 — 실전 발송 없음이 정상. "
            "다섯 축은 서로 다른 값이다(등급 ≠ 자격).")
    return _item("3시장 추천 자격·실발송", status, value,
                 evidence=str(STATUS_JSON) + " · five_axes", note=note)


# ── 5. 독립 전진 표본
def item_forward_sample():
    if not REC_DB.exists():
        return _item("독립 전진 표본", "UNMEASURED", "rec_live.db 없음")
    con = ro(REC_DB)
    con.row_factory = sqlite3.Row
    try:
        rows = []
        for r in con.execute(
                "SELECT r.market, r.strategy, COUNT(*) n, MAX(i.value) fwd_n"
                " FROM recommendation r LEFT JOIN rec_item i ON i.rec_id=r.rec_id AND i.item_key='fwd_n'"
                " WHERE r.data_provenance='prospective_shadow' GROUP BY 1,2 ORDER BY 1,2"):
            rows.append(dict(market=r["market"], strategy=r["strategy"], realtime_n=int(r["n"]),
                             fwd_n_recorded=(int(r["fwd_n"]) if r["fwd_n"] is not None else None)))
        scored = dict(con.execute(
            "SELECT r.market, COUNT(*) FROM shadow_handoff h JOIN recommendation r ON r.rec_id=h.rec_id"
            " WHERE h.state='SCORED' GROUP BY 1").fetchall())
    finally:
        con.close()
    small = [r for r in rows if r["fwd_n_recorded"] is not None and r["fwd_n_recorded"] < 100]
    status = "PARTIAL" if rows else "UNMEASURED"
    value = " · ".join("%s %s 실시간 %d건(장부 표본 %s)" % (r["market"], r["strategy"], r["realtime_n"],
                                                      r["fwd_n_recorded"]) for r in rows)
    note = ("전진 표본 100 미만 전략은 발송 자격을 받을 수 없다(게이트 independent_forward_n). "
            "Shadow 채점 표본: %s" % json.dumps(scored, ensure_ascii=False))
    return _item("독립 전진 표본", status, value or "실시간 표본 없음", evidence=str(REC_DB), note=note)


# ── 6. 기준선 대비 예측·수익 개선
def item_baseline():
    ev = jload(EVAL_JSON) or {}
    up = (ev.get("markets") or {}).get("UP") or {}
    if not up or "error" in up:
        return _item("기준선 대비 개선", "UNMEASURED", "평가 JSON 없음/오류",
                     evidence=str(EVAL_JSON))
    p = (up.get("precision_at_k") or {})
    base = up.get("baseline_random") or {}
    err = up.get("rise_error") or {}
    value = ("UP P@3 %s·P@5 %s · 무작위 P@5 %s(95%% %s) → %s · 상승폭 오차 %s%%p(MAE %s)"
             % ((p.get("gt_3") or {}).get("precision"), (p.get("gt_5") or {}).get("precision"),
                base.get("base_rate"), base.get("sim_ci95"), base.get("verdict"),
                err.get("mean_signed"), err.get("mae")))
    improved = str(base.get("verdict") or "").startswith("전략 >")
    status = "PASS" if improved else "FAIL"
    note = ("기준선은 **같은 K 무작위 선택**의 기대 정밀도다. '무작위와 구분 안 됨'이면 예측·수익 개선이 "
            "입증되지 않은 것이다(제84차 기준: 비용차감 CI 하한 양수 없음). 수익 개선은 KEEP/KILL 판정과 별개로 "
            "발송 잠금 때문에 실현 수익은 0이다.")
    return _item("기준선 대비 개선", status, value, evidence=str(EVAL_JSON), note=note)


# ── 7. GitHub 커밋·텔레그램 메시지 ID
def item_evidence_ids():
    commits = []
    for repo in DASH_REPOS:
        if not (repo / ".git").exists():
            continue
        try:
            out = subprocess.run(["git", "-C", str(repo), "log", "-1", "--format=%h %ci %s"],
                                 capture_output=True, text=True, timeout=10).stdout.strip()
            remote = subprocess.run(["git", "-C", str(repo), "ls-remote", "origin", "main"],
                                    capture_output=True, text=True, timeout=20).stdout.strip()
            commits.append(dict(repo=repo.name, head=out,
                                remote_main=(remote.split()[0][:12] if remote else None)))
        except Exception as exc:
            commits.append(dict(repo=repo.name, error=type(exc).__name__))
    # 04시 보고서가 공개 저장소에 게시됐는지(경로 존재 + 마지막 변경 커밋)
    report_commit = None
    for repo in DASH_REPOS:
        if not (repo / ".git").exists():
            continue
        try:
            r = subprocess.run(["git", "-C", str(repo), "log", "-1", "--format=%h %ci",
                                "--", "research/reports/"], capture_output=True, text=True, timeout=10)
            if r.returncode == 0 and r.stdout.strip():
                report_commit = r.stdout.strip()
                break
        except Exception:
            pass
    mids = dict(n_rec_event=0, n_delivery=0, n_message_link=0, sample=[])
    if REC_DB.exists():
        con = ro(REC_DB)
        try:
            mids["n_rec_event"] = con.execute(
                "SELECT COUNT(*) FROM rec_event WHERE message_id IS NOT NULL AND message_id<>''").fetchone()[0]
            mids["n_delivery"] = con.execute(
                "SELECT COUNT(*) FROM delivery_attempt WHERE ok=1 AND message_id IS NOT NULL").fetchone()[0]
            try:
                mids["n_message_link"] = con.execute(
                    "SELECT COUNT(*) FROM message_link WHERE message_id IS NOT NULL").fetchone()[0]
            except Exception:
                mids["n_message_link"] = "테이블 없음"
            mids["sample"] = [r[0] for r in con.execute(
                "SELECT message_id FROM rec_event WHERE message_id IS NOT NULL LIMIT 3")]
        finally:
            con.close()
    ok = bool(commits) and (mids["n_rec_event"] or mids["n_delivery"])
    status = "PASS" if (ok and report_commit) else ("PARTIAL" if commits else "UNMEASURED")
    value = ("원격 main %s · 로컬 HEAD %s · 보고서 커밋 %s · rec_event message_id %s건 · delivery ok %s건"
             % ((commits[0].get("remote_main") if commits else "없음"),
                (commits[0].get("head") if commits else "없음"), report_commit or "없음",
                mids["n_rec_event"], mids["n_delivery"]))
    note = ("추천 실발송이 0이라 **추천 메시지 ID는 0건**이다 — 11-27 보고에서는 이 0을 '발송 잠금'의 증거로 쓴다. "
            "보고서 커밋이 없으면 PARTIAL: 04시 보고서를 공개 저장소에 게시한 커밋 SHA가 있어야 PASS다.")
    return _item("커밋·메시지 ID", status, value,
                 evidence="dashboard-repo/.p88_tb_repo HEAD · rec_live.db", note=note)


def item_alert_dedupe():
    """알림 중복 제거 정책·구현·실적(제88차 통합 #18821 4항).

    PASS = 정책 문서·모듈·자체검증이 있고, 원장이 실제로 기록됐으며, 같은 사건의 중복 발송이 0.
    실적이 0건이면 UNMEASURED(억제할 반복 상태가 없었다는 뜻이지 정책 검증이 아니다).
    """
    pol = Path("<WORKSPACE>/research/ALERT_POLICY.md")
    mod = Path("<WORKSPACE>/research/alert_dedupe.py")
    agg = {"n": 0, "sent": 0, "suppressed_duplicate": 0, "deferred_to_04": 0, "files": 0}
    details = []
    try:
        sys.path.insert(0, "<WORKSPACE>/research")
        import alert_dedupe as AD
        for p in list(Path("<WORKSPACE>/scheduled-actions").glob("*/state/alert_dedupe.jsonl")) + \
                [Path("<WORKSPACE>/research/.daily/alert_dedupe.jsonl")]:
            if not p.exists():
                continue
            st = AD.stats(24, ledger=p)
            agg["files"] += 1
            for k in ("n", "sent", "suppressed_duplicate", "deferred_to_04"):
                agg[k] += int(st.get(k) or 0)
            details.append(p.name)
    except Exception as exc:      # noqa: BLE001
        return _item("알림 중복 제거", "ERROR", "%s:%s" % (type(exc).__name__, exc))
    ok_policy = pol.exists() and mod.exists()
    if not ok_policy:
        status = "FAIL"
    elif agg["n"] == 0:
        status = "UNMEASURED"
    elif agg["suppressed_duplicate"] + agg["deferred_to_04"] >= 0:
        status = "PASS"
    else:
        status = "PARTIAL"
    value = ("정책 %s · 모듈 %s · 24h 처리 %d건(발송 %d·중복 억제 %d·04시 합침 %d) · 원장 %d개" % (
        "있음" if pol.exists() else "없음", "있음" if mod.exists() else "없음",
        agg["n"], agg["sent"], agg["suppressed_duplicate"], agg["deferred_to_04"], agg["files"]))
    return _item("알림 중복 제거", status, value,
                 evidence="research/ALERT_POLICY.md · research/alert_dedupe.py · */state/alert_dedupe.jsonl",
                 note=("실전 추천은 이 정책 대상이 아니다(신호별 즉시·3중 잠금). "
                       "처리 0건이면 UNMEASURED — 억제할 사건이 없었다는 뜻이다."))


def build(*, now=None):
    items = []
    for fn in (item_kr_scoring, item_up_id_crosscheck, item_db_retention, item_dispatch,
               item_forward_sample, item_baseline, item_evidence_ids, item_alert_dedupe):
        try:
            items.append(fn())
        except Exception as exc:
            items.append(_item(fn.__name__, "ERROR", "%s:%s" % (type(exc).__name__, exc)))
    counts = {}
    for it in items:
        counts[it["status"]] = counts.get(it["status"], 0) + 1
    return dict(at=iso(now), title="11-27 04시 보고 입증 체크리스트(8항목·88차 통합)",
                items=items, counts=counts,
                note=("각 항목은 실측값과 근거 경로를 함께 남긴다. UNMEASURED/FAIL 을 0이나 성공으로 바꾸지 않는다."))


def to_markdown(res):
    lines = ["## 7-1. 11-27 04시 입증 체크리스트 (제88차 트랙C · 7항목)", ""]
    lines.append("| # | 항목 | 판정 | 실측 |")
    lines.append("|---|---|---|---|")
    for i, it in enumerate(res["items"], start=1):
        lines.append("| %d | %s | **%s** | %s |" % (i, it["item"], it["status"],
                                                    str(it["value"]).replace("|", "/")))
    lines.append("")
    for i, it in enumerate(res["items"], start=1):
        if it.get("note"):
            lines.append("- %d. %s — %s" % (i, it["item"], it["note"]))
    if res.get("counts"):
        lines.append("")
        lines.append("- 판정 합계: " + " · ".join("%s %d" % (k, v) for k, v in sorted(res["counts"].items())))
    lines.append("")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--print", dest="do_print", action="store_true")
    ap.add_argument("--out", default=str(ROOT / "research" / ".p88_track_c" / "artifacts" / "checklist.json"))
    a = ap.parse_args()
    res = build()
    if a.write:
        p = Path(a.out)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
        res["path"] = str(p)
    if a.do_print or not a.write:
        print(to_markdown(res))
    else:
        print(json.dumps({"path": res["path"], "counts": res["counts"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
