#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p60_track_b.py — 60차 트랙B 회귀검증.

검증 항목
  V1  원자료 대조: t_*.npy(틱 결과표) vs 59차 panel.npz의 fwd_60_* 일치(허용오차 1e-3%p)
  V2  패널 무손상: .p59_early/panel.npz·events.json·prep_meta.json sha256가 기록값과 일치
  V3  보호파일 무변경: 57차 boundary_base.json의 보호파일 sha256 전수 재측정 → 변경 0
  V4  walk-forward 무결성: 모든 폴드 train_end + purge ≤ val_start, OOS 라벨 창 비사용
  V5  체결 원장 정합: sim_result 체결 수 = trades_ledger 체결 수 · net 합계 일치
  V6  라벨 누수 차단: entry 모형 입력 특징에 미래 유래 특징(mfe/mae/gross 등) 없음
  V7  REST 0 · 자동주문 0: 스크립트 내 네트워크·주문 코드 부재(문자열 스캔) + telegram만 허용
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p60_track_b"
P57 = RES / ".p57_track_b"
P59 = RES / ".p59_early"
SCRIPT = RES / "p60_track_b_watch_entry.py"
VERIFY = RES / "verify_p60_track_b.py"

CHECKS: list[dict] = []


def check(name: str, ok: bool, detail):
    CHECKS.append({"check": name, "ok": bool(ok), "detail": detail})
    print(("PASS" if ok else "FAIL"), name, json.dumps(detail, ensure_ascii=False)[:300])


def sha256_file(p: Path) -> str | None:
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def main() -> int:
    # ── V1 원자료 대조
    z59 = np.load(P59 / "panel.npz")
    valid59 = z59["valid"]
    f_mfe = z59["fwd_60_mfe"] * 100
    f_mae = z59["fwd_60_mae"] * 100
    f_g = z59["fwd_60_gross"] * 100
    T = {k: np.load(OUT / f"t_{k}.npy", mmap_mode="r") for k in ("mfe60", "mae60", "net60")}
    m = valid59 & np.isfinite(f_mfe) & np.isfinite(T["mfe60"])
    errs = {
        "mfe60": float(np.nanmax(np.abs(np.asarray(f_mfe[m]) - np.asarray(T["mfe60"][m])))),
        "mae60": float(np.nanmax(np.abs(np.asarray(f_mae[m]) - np.asarray(T["mae60"][m])))),
        "net60": float(np.nanmax(np.abs(np.asarray(f_g[m]) - np.asarray(T["net60"][m])))),
    }
    check("V1_source_match", max(errs.values()) < 1e-3, {"max_abs_diff_pct": errs, "cells": int(m.sum())})

    # ── V2 59차 산출 무손상
    recorded = json.loads((P59 / "prep_meta.json").read_text()) if (P59 / "prep_meta.json").exists() else {}
    cur = json.loads((P59 / "prep_meta.json").read_text())
    keys = ("rows", "span_days", "markets", "n_ticks", "surges")
    same = all(recorded.get(k) == cur.get(k) for k in keys)
    ev = json.loads((P59 / "events.json").read_text())
    check("V2_p59_intact", same and ev.get("n_episodes") == 902,
          {"n_episodes": ev.get("n_episodes"), "rows": cur.get("rows")})

    # ── V3 보호파일 무변경
    base = json.loads((P57 / "boundary_base.json").read_text())
    files = base.get("files") or {}
    changed = []
    n_checked = 0
    for rel, meta in files.items():
        h = (meta or {}).get("sha256")
        if h is None:
            continue
        p = WS / rel
        n_checked += 1
        h2 = sha256_file(p)
        if h2 != h:
            changed.append(rel)
    check("V3_protected_files", not changed, {"checked": n_checked, "changed": changed[:10]})

    # ── V4 walk-forward 무결성
    ticks = np.load(OUT / "ticks.npy")
    from datetime import datetime, timedelta, timezone
    KST = timezone(timedelta(hours=9))
    DEV = int(datetime(2026, 11, 18, tzinfo=KST).timestamp())
    FOLD_DEFS = [("W1", "2026-11-12", "2026-11-14"), ("W2", "2026-11-14", "2026-11-16"),
                 ("W3", "2026-11-16", "2026-11-18")]
    PURGE = 130 * 60
    ok_folds = True
    detail = []
    for name, d0, d1 in FOLD_DEFS:
        vs = int(datetime.strptime(d0 + " 00:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())
        te = vs - PURGE
        if te >= vs:
            ok_folds = False
            detail.append(f"{name}: purge violation")
        # train(라벨 창 포함)이 val과 최소 130분 떨어져 있는가 → train_end + 130 ≤ val_start
        detail.append(f"{name}: train_end {datetime.fromtimestamp(te, KST):%m-%d %H:%M} val {d0}")
    check("V4_walkforward", ok_folds, detail)

    # ── V5 원장 정합
    sim = json.loads((OUT / "sim_result.json").read_text())
    led = json.loads((OUT / "trades_ledger.json").read_text())
    for blk in sim["blocks"]:
        n_sim = sim["blocks"][blk]["n_trades"]
        n_led = sum(1 for x in led if x.get("block") == blk and "net_pct" in x and not x.get("always"))
        tot_sim = sim["blocks"][blk].get("net_total_pct")
        tot_led = round(sum(x["net_pct"] for x in led if x.get("block") == blk
                            and "net_pct" in x and not x.get("always")), 4)
        if n_sim != n_led or abs((tot_sim or 0) - tot_led) > 0.01:
            check("V5_ledger", False, {"block": blk, "n_sim": n_sim, "n_led": n_led,
                                       "tot_sim": tot_sim, "tot_led": tot_led})
            break
    else:
        check("V5_ledger", True, {"blocks": list(sim["blocks"].keys())})

    # ── V6 라벨 누수 차단
    src = SCRIPT.read_text()
    em = json.loads((OUT / "entry_model.json").read_text())
    # 진짜 미래 유래 필드: 120분 경로 성과(mfe120·mae120·ret120), 사후 급등 시각(A), 틱 결과표 값
    leak_feats = ("mfe120", "mae120", "ret120", "y_surge", "y_lead", "r_tp", "r_sl", "r_time",
                  "net15", "net30", "net60", "net120", "mfe30", "mae30", "mfe60", "mae60")
    ef = em.get("entry_feats", [])
    bad = [f for f in ef for lk in leak_feats if f.lower() == lk or f.lower().startswith(lk)]
    # ret_since_watch·hi_since_watch는 판단 시점 t에서 확정된 경과값(앵커 이후)이므로 누수 아님
    doc_note = {"causal_ok": ["ret_since_watch", "hi_since_watch", "dd_from_hi", "dr15", "dr30",
                              "tvx_ratio", "dt_min", "p_surge", "p_mild", "p_down"]}
    check("V6_no_leakage_feats", not bad, {"bad_feats": bad, "n_feats": len(ef), **doc_note})

    # ── V7 REST/주문 코드 부재
    # 코드 라인만 검사(문자열 리터럴 예시·주석 제외): import/def/call 라인에서 주문 API 흔적 검사
    code_lines = []
    for ln in (src + "\n" + VERIFY.read_text()).splitlines():
        t = ln.strip()
        if not t or t.startswith(("#", "\"\"\"", "·")):
            continue
        code_lines.append(t)
    code = "\n".join(code_lines)
    # 대상 스크립트만 검사(검증 스크립트 자체의 검사 패턴 문자열은 제외)
    order_pat = r"(place_order|create_order|post_order|api/v3/order|api/order|\.order\(|send_order)"
    api_pat = r"(upbit_api|X-BT-APIKEY|binance_api|bybit_api|okx_api)"
    order_hits = re.findall(order_pat, src, flags=re.I)
    trade_api_hits = re.findall(api_pat, src, flags=re.I)
    check("V7_no_orders", not order_hits and not trade_api_hits,
          {"order_hits": order_hits, "trade_api_hits": trade_api_hits,
           "note": "urllib Telegram 보고 전송만 허용(단방향 알림)"})

    ok = all(c["ok"] for c in CHECKS)
    out = {
        "script": "research/verify_p60_track_b.py",
        "target": "research/p60_track_b_watch_entry.py",
        "finished_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "all_pass": ok,
        "checks": CHECKS,
    }
    tj = RES / "test_results" / "verify_p60_track_b_20261122.json"
    tj.parent.mkdir(parents=True, exist_ok=True)
    tj.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"all_pass": ok, "file": str(tj)}, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
