#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p88_ledger_labels.py — 제88차 마무리 1항: **원장 상태 라벨·전진 분리(보존형)**.

목적
  · 88차 R1(R1·R2) 적용 전에 확정된 KR S16 신호를 **삭제·덮어쓰지 않고** 상태 라벨로 구분한다.
      11-23 28 · 11-24 38 (구간 2) / 11-25 25 · 11-26 28 (구간 1)
      모두 커버리지 90% 미달(47.0 / 43.9 / 41.6 / 41.6 %)에서 확정된 `low_coverage_confirmed`.
  · 판단 시각이 체결 시각보다 뒤인 건(`decision_after_fill`)을 실시간 성과 집계에서 분리한다.
      S16: `initialization_replay` 버킷(기존 유지) + 이번 094800 건
      VCP: 분리 필드가 없었다 → 버킷 `decision_after_fill` + `excluded_from_forward` 를 **추가**한다.

원칙
  · 신호·포지션 객체를 고치지 않는다(추가 키만; 신호 객체는 손대지 않는다).
  · 지워야 할 것이 있으면 지우지 않고 `excluded_from_forward=true` + 사유를 붙인다.
  · 실행 전후로 **식별자 집합과 핵심 필드**가 같은지 스스로 검증하고, 다르면 저장하지 않는다.
  · 재실행 안전(멱등): 같은 라벨을 다시 쓰면 결과가 같다.

사용
  python3 research/p88_ledger_labels.py --dry-run          # 무엇이 바뀔지 출력
  python3 research/p88_ledger_labels.py --apply            # 운영 state 에 반영(+감사 JSON)
  python3 research/p88_ledger_labels.py --verify           # 반영 상태 점검(쓰기 없음)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
SA = ROOT / "scheduled-actions"
KR_STATE = SA / "🇰🇷-한국주식-패턴-분석" / "state"
S16_PATH = KR_STATE / "forward_trades_kr_s16.json"
VCP_PATH = KR_STATE / "forward_trades_kr_vcp.json"
OUT = ROOT / "research" / "evaluation_summaries" / "p88_ledger_labels_20261126.json"
KST = timezone(timedelta(hours=9))

# 확정 당시 커버리지(원장 `data_gaps` 실측값) — 라벨 근거
COVERAGE = {
    "2026-11-23": {"pct": 47.0, "have": 577, "target": 1227, "source": "state.data_gaps (2026-11-23T15:51:26)"},
    "2026-11-24": {"pct": 43.9, "have": 547, "target": 1247, "source": "state.data_gaps (2026-11-24T15:49:23)"},
    "2026-11-25": {"pct": 41.6, "have": 515, "target": 1238, "source": "state.data_gaps (2026-11-26T15:49:28)"},
    "2026-11-26": {"pct": 41.6, "have": 515, "target": 1238, "source": "state.data_gaps (2026-11-26T15:49:28)"},
}
# 100% 재평가(사본 H_full, 11-26 16:06) 대조 — 운영 확정 집합은 그 부분집합
RECHECK100 = {
    "2026-11-25": {"op": 25, "full": 63, "overlap": 25, "only_op": 0, "missing": 38},
    "2026-11-26": {"op": 28, "full": 74, "overlap": 26, "only_op": 2, "missing": 48},
    "source": "research/.p88_track_a/H_full/rounds/H2.json · section6.md §6.3",
}
GROUPS = {"g2_11-23_11-24": ["2026-11-23", "2026-11-24"],
          "g1_11-25_11-26": ["2026-11-25", "2026-11-26"],
          "pre_r1_zone": ["2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20"]}


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save_atomic(p: Path, d):
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)


def ids_of(rows, key="id"):
    return sorted(str(r.get(key)) for r in (rows or []) if r.get(key))


def core_of(rows):
    """보존 검증용 핵심 필드 지문 — id·종목·날짜·가격·상태만."""
    out = []
    for r in rows or []:
        out.append([r.get("id"), r.get("symbol"), r.get("signal_date"), r.get("close"),
                    r.get("entry_date"), r.get("entry_price"), r.get("status")])
    out.sort(key=lambda x: str(x[0]))
    return hashlib.sha256(json.dumps(out, ensure_ascii=False).encode()).hexdigest()


# ────────────────────────────────────────────────────────────── S16
def s16_labels(state):
    sig = state.get("signals") or []
    per_date = {}
    for s in sig:
        d = str(s.get("signal_date") or "")
        per_date[d] = per_date.get(d, 0) + 1
    labels, by_signal = {}, {}
    for d, cov in COVERAGE.items():
        n = int(per_date.get(d, 0))
        labels[d] = {
            "label": "low_coverage_confirmed",
            "reason": ("확정 시점 커버리지 %.1f%% < 게이트 90%% — 신호 집합은 보존하되 공식 성과 집계에서 분리한다"
                       % cov["pct"]),
            "coverage_pct": cov["pct"], "have": cov["have"], "target": cov["target"],
            "coverage_source": cov["source"],
            "signals_confirmed": n,
            "recheck_100pct": RECHECK100.get(d),
            "recheck_source": RECHECK100["source"],
            "r1_applied_after": "2026-11-26 17:26 KST (R1 이후 확정분에는 이 라벨을 다시 붙이지 않는다)",
            "do_not_delete": True,
        }
    for s in sig:
        d = str(s.get("signal_date") or "")
        if d in labels:
            by_signal[str(s.get("id"))] = "low_coverage_confirmed"
    # 11-17~11-20: 같은 게이트 이전(구간 2 이전) — 라벨만 명시(성과 주장 아님)
    for d in GROUPS["pre_r1_zone"]:
        labels.setdefault(d, {
            "label": "pre_r1_zone",
            "reason": "R1 이전 구간(11-17~11-20) — 커버리지 재검사 대상이 아니었던 확정분. 참고로만 남긴다.",
            "signals_confirmed": int(per_date.get(d, 0)), "do_not_delete": True})
    state["date_labels"] = labels
    state["signal_status_labels"] = by_signal
    state["label_groups"] = GROUPS
    state["label_applied_at"] = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S")
    state["label_rule"] = ("low_coverage_confirmed = 확정 커버리지<90%. 원장에서 지우지 않고, "
                           "실시간 성과 집계(분모)에서는 상태 라벨로 분리한다. 100% 재평가값은 별도 참고.")
    return labels, per_date


def s16_replay(state):
    init = state.get("initialization_replay") or []
    by_reason = {}
    for t in init:
        r = str(t.get("replay_reason") or "unknown")
        by_reason[r] = by_reason.get(r, 0) + 1
    sep = {
        "at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "bucket": "initialization_replay",
        "n": len(init),
        "by_reason": by_reason,
        "ids": ids_of(init),
        "decision_after_fill": [{"id": t.get("id"), "symbol": t.get("symbol"),
                                 "signal_date": t.get("signal_date"), "entry_date": t.get("entry_date"),
                                 "decision_at": t.get("decision_at")}
                                for t in init if t.get("replay_reason") == "decision_after_fill"],
        "rule": "판단 시각 > 체결가 시점(진입일 15:30) 인 건은 전진 분모에서 제외. 삭제하지 않고 버킷에 보존.",
        "forward_stats": {k: (state.get("stats") or {}).get(k) for k in
                          ("signals_detected", "entries", "open_positions", "total_return_pct")},
    }
    state["replay_separation"] = sep
    return sep


# ────────────────────────────────────────────────────────────── VCP
def vcp_separation(state):
    """VCP: 판단이 체결보다 늦은 건을 분리(필드만 추가, 삭제 없음).

    주의: VCP `open` 항목에는 판단 시각이 없다(87차 D5). 판단 시각은 `signals` 원소의
    `created_at` 에만 있으므로 (symbol, signal_date) 로 연결해 읽는다.
    """
    dec_index = {}
    for s in state.get("signals") or []:
        key = (str(s.get("symbol")), str(s.get("signal_date")))
        dec_index[key] = s.get("created_at") or s.get("decision_at")
    moved = []
    for pos in state.get("open") or []:
        dec = (pos.get("decision_at") or pos.get("created_at")
               or dec_index.get((str(pos.get("symbol")), str(pos.get("signal_date")))))
        entry_ts = str(pos.get("entry_ts") or "")
        try:
            d = datetime.fromisoformat(str(dec)) if dec else None
            e = datetime.strptime(entry_ts, "%Y-%m-%d %H:%M").replace(tzinfo=KST) if entry_ts else None
        except Exception:
            d = e = None
        if d and e and d > e:
            pos["bucket"] = "decision_after_fill"
            pos["excluded_from_forward"] = True
            pos["replay_reason"] = "decision_after_fill"
            pos["decision_at"] = str(dec)
            moved.append({"id": pos.get("id"), "symbol": pos.get("symbol"),
                          "signal_date": pos.get("signal_date"), "entry_ts": entry_ts,
                          "decision_at": str(dec),
                          "decision_late_hours": round((d - e).total_seconds() / 3600, 2)})
        elif "bucket" not in pos:
            pos["bucket"] = "prospective"
            pos["excluded_from_forward"] = False
    for pos in state.get("closed") or []:
        pos.setdefault("bucket", "prospective")
        pos.setdefault("excluded_from_forward", False)
    keep_open = [p for p in (state.get("open") or []) if not p.get("excluded_from_forward")]
    sep = {
        "at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "excluded": moved,
        "n_excluded": len(moved),
        "n_open_prospective": len(keep_open),
        "n_open_total": len(state.get("open") or []),
        "rule": ("VCP 장부에는 late_fill 필드가 없어(87차 D5) 추가했다: decision_at > entry_ts 이면 "
                 "bucket=decision_after_fill·excluded_from_forward=true. 삭제하지 않는다."),
        "note": ("이 건은 11-25 신호를 11-26 15:59에야 판단해 11-26 시가(09:00)에 체결된 것으로 기록된 "
                 "소급 건이다. 실시간 성과 분모에서 빼고, 소급 참고로만 남긴다."),
    }
    state["forward_separation"] = sep
    st = state.setdefault("stats", {})
    st["realtime_entries"] = len(keep_open) + len([p for p in (state.get("closed") or [])
                                                   if not p.get("excluded_from_forward")])
    st["excluded_entries"] = len(moved)
    st["realtime_denominator_rule"] = "entries = bucket prospective(open+closed). decision_after_fill 은 제외."
    return sep


# ────────────────────────────────────────────────────────────── main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--verify", action="store_true")
    a = ap.parse_args(argv)

    s16 = jload(S16_PATH, {}) or {}
    vcp = jload(VCP_PATH, {}) or {}
    if not s16 or not vcp:
        raise SystemExit("S16/VCP 원장을 읽지 못했습니다")

    if a.verify:
        labs = s16.get("date_labels") or {}
        sep = s16.get("replay_separation") or {}
        vsep = vcp.get("forward_separation") or {}
        ok = (len(labs) >= 4 and sep.get("n") and vsep.get("n_excluded") is not None)
        print(json.dumps({"s16_date_labels": sorted(labs), "s16_signals": len(s16.get("signals") or []),
                          "s16_replay_n": sep.get("n"), "s16_replay_by_reason": sep.get("by_reason"),
                          "vcp_excluded": [x.get("id") for x in (vsep.get("excluded") or [])],
                          "vcp_open_total": vsep.get("n_open_total"),
                          "labels_present": ok}, ensure_ascii=False, indent=1))
        return 0 if ok else 1

    before = {
        "s16_signals_ids": ids_of(s16.get("signals")),
        "s16_pending_ids": ids_of(s16.get("pending")),
        "s16_open_ids": ids_of(s16.get("open")),
        "s16_init_ids": ids_of(s16.get("initialization_replay")),
        "s16_signals_core": core_of(s16.get("signals")),
        "s16_pending_core": core_of(s16.get("pending")),
        "s16_open_core": core_of(s16.get("open")),
        "vcp_open_ids": ids_of(vcp.get("open")),
        "vcp_closed_ids": ids_of(vcp.get("closed")),
        "vcp_signals_ids": ids_of(vcp.get("signals")),
        "vcp_open_core": core_of(vcp.get("open")),
        "vcp_stats": dict(vcp.get("stats") or {}),
    }

    labels, per_date = s16_labels(s16)
    sep = s16_replay(s16)
    vsep = vcp_separation(vcp)

    after = {
        "s16_signals_ids": ids_of(s16.get("signals")),
        "s16_pending_ids": ids_of(s16.get("pending")),
        "s16_open_ids": ids_of(s16.get("open")),
        "s16_init_ids": ids_of(s16.get("initialization_replay")),
        "s16_signals_core": core_of(s16.get("signals")),
        "s16_pending_core": core_of(s16.get("pending")),
        "s16_open_core": core_of(s16.get("open")),
        "vcp_open_ids": ids_of(vcp.get("open")),
        "vcp_closed_ids": ids_of(vcp.get("closed")),
        "vcp_signals_ids": ids_of(vcp.get("signals")),
        "vcp_open_core": core_of(vcp.get("open")),
        "vcp_stats": dict(vcp.get("stats") or {}),
    }
    checks = {
        "s16_ids_unchanged": all(before[k] == after[k] for k in
                                 ("s16_signals_ids", "s16_pending_ids", "s16_open_ids", "s16_init_ids")),
        "s16_core_unchanged": all(before[k] == after[k] for k in
                                  ("s16_signals_core", "s16_pending_core", "s16_open_core")),
        "vcp_ids_unchanged": all(before[k] == after[k] for k in
                                 ("vcp_open_ids", "vcp_closed_ids", "vcp_signals_ids")),
        "vcp_core_unchanged": before["vcp_open_core"] == after["vcp_open_core"],
    }
    audit = {
        "kind": "p88_ledger_labels",
        "at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "rule": ("원장 보존: 신호·포지션 객체 삭제/덮어쓰기 없음. 지우지 않고 상태 라벨로 구분. "
                 "판단>체결 건은 버킷 분리(전진 분모 제외)만 한다."),
        "s16": {
            "path": str(S16_PATH), "signals_total": len(s16.get("signals") or []),
            "signals_per_date": dict(sorted(per_date.items())),
            "date_labels": labels,
            "groups": GROUPS,
            "group_sums": {
                "g2_11-23_11-24": sum(int(per_date.get(d, 0)) for d in GROUPS["g2_11-23_11-24"]),
                "g1_11-25_11-26": sum(int(per_date.get(d, 0)) for d in GROUPS["g1_11-25_11-26"]),
                "expected_g2": 66, "expected_g1": 53},
            "replay_separation": sep,
            "pending": len(s16.get("pending") or []), "open": len(s16.get("open") or []),
            "closed": len(s16.get("closed") or []),
            "initialization_replay": len(s16.get("initialization_replay") or []),
            "stats": s16.get("stats"),
        },
        "vcp": {"path": str(VCP_PATH), "forward_separation": vsep,
                "stats_before": before["vcp_stats"], "stats_after": vcp.get("stats")},
        "preservation_checks": checks,
        "preservation_ok": all(checks.values()),
        "before_ids_sha": {k: hashlib.sha256(json.dumps(v).encode()).hexdigest()[:16]
                           for k, v in before.items() if not k.endswith("_stats")},
    }
    print(json.dumps({"labels": {d: v["label"] for d, v in labels.items()},
                      "signals_per_date": per_date,
                      "s16_replay_by_reason": sep.get("by_reason"),
                      "vcp_excluded": [x["id"] for x in vsep["excluded"]],
                      "preservation_ok": audit["preservation_ok"],
                      "checks": checks}, ensure_ascii=False, indent=1))
    if a.apply:
        if not audit["preservation_ok"]:
            raise SystemExit("보존 검증 실패 — 저장하지 않는다")
        save_atomic(S16_PATH, s16)
        save_atomic(VCP_PATH, vcp)
        OUT.parent.mkdir(parents=True, exist_ok=True)
        save_atomic(OUT, audit)
        print("applied:", S16_PATH, VCP_PATH, OUT)
    else:
        print("dry-run (저장 안 함)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
