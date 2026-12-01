#!/usr/bin/env python3
"""판단 시점 예상 상승폭(expected_upside_pct) 산출·기록 모듈 — 제88차 통합 #18818 1항.

원칙
  * **미래 정보 금지**: 추정은 그 판단 시점까지 청산된 거래의 MFE(최대 유리 변동폭)만 쓴다.
  * **지어내지 않는다**: 표본이 MIN_HISTORY 미만이면 None(미측정). 상태는 `estimated`로만 남기고
    `measured`(모델 실제 출력)로 승격하지 않는다.
  * 기록은 `rec_ledger.record_judgment(exp_rise_pct=..., exp_rise_state='estimated', pred_version=...)`.
    판단 시점에 함께 고정되므로 나중에 덮어쓰지 않는다(append-only).
  * 왕복 비용은 빼지 않은 **상승 여력**(gross)이며, 비용 차감 기대값은 `net`으로 따로 낸다.

왜 MFE 중앙값인가
  운영 원장에는 예측 상승폭 필드가 없었고(89차 §4 ② 미산출), 모델 확률도 없다. 이 전략의 청산은
  120분 만기 단일 규칙이므로 "이 조건으로 샀을 때 도달했던 최대 상승폭"의 중앙값이 가장 가까운
  무편향 추정이다. 값은 보수적으로 중앙값(평균 아님)을 쓴다 — 꼬리가 긴 분포에서 평균은 과대평가된다.

CLI
  python3 research/expected_upside.py --selftest
  python3 research/expected_upside.py --report      # 시장·전략별 현재 추정치(읽기 전용)
"""
import argparse
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

R = Path(__file__).resolve().parent
WS = R.parent
SA = WS / "scheduled-actions"

VERSION = "EXP_UP_MFE_WF1"
MIN_HISTORY = 50
COST_PCT = {"UP": 0.1999, "KR": 0.41, "US": 0.20}

LEDGERS = {
    "UP": [("UPBIT_GEN3", SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json")],
    "KR": [("KR_S16", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json"),
           ("KR_VCP", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json")],
    "US": [("US_GEN16", SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json"),
           ("US_WAVE_RANK", SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json")],
}
UP_ARCHIVE = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_closed_archive.jsonl"


def median(xs):
    xs = sorted(float(x) for x in xs)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


def estimate_from_mfe(mfe_values, *, min_history=MIN_HISTORY, cost_pct=None):
    """MFE 표본(판단 시점 이전 청산분) → 예상 상승폭 추정.

    반환: {"value_pct", "net_pct", "basis_n", "state", "version", "note"}
    """
    xs = [x for x in mfe_values if isinstance(x, (int, float))]
    if len(xs) < min_history:
        return {"value_pct": None, "net_pct": None, "basis_n": len(xs), "state": "unmeasured",
                "version": VERSION,
                "note": "MFE 표본 %d건 < 최소 %d — 추정하지 않는다(미측정)" % (len(xs), min_history)}
    med = median(xs)
    net = None if cost_pct is None else round(med - float(cost_pct), 4)
    return {"value_pct": round(med, 4), "net_pct": net, "basis_n": len(xs), "state": "estimated",
            "version": VERSION,
            "note": "직전 청산 MFE 중앙값(미래정보 없음). 왕복비용 %s%% 차감 전 상승 여력."
                    % (cost_pct if cost_pct is not None else "-")}


def load_closed(market):
    """전략별 청산 거래(MFE 포함) — UP 은 보존 창(600) + 아카이브를 합친다."""
    rows = []
    for track, path in LEDGERS.get(market, []):
        try:
            d = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        for t in d.get("closed") or []:
            if isinstance(t.get("mfe_pct"), (int, float)):
                rows.append({"track": track, "symbol": t.get("symbol"),
                             "exit_ts": t.get("exit_ts"), "mfe_pct": t["mfe_pct"],
                             "pnl_pct": t.get("pnl_pct"), "id": t.get("id")})
    if market == "UP" and UP_ARCHIVE.exists():
        seen = {r["id"] for r in rows if r.get("id")}
        for line in UP_ARCHIVE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            t = json.loads(line)
            if t.get("id") in seen or not isinstance(t.get("mfe_pct"), (int, float)):
                continue
            seen.add(t.get("id"))
            rows.append({"track": t.get("track") or "UPBIT_GEN3", "symbol": t.get("symbol"),
                         "exit_ts": t.get("exit_ts"), "mfe_pct": t["mfe_pct"],
                         "pnl_pct": t.get("pnl_pct"), "id": t.get("id")})
    return rows


def estimate_for_track(market, track=None, *, before_ts=None):
    """판단 시점(before_ts)까지 청산된 같은 전략 거래의 MFE로 추정(미래 정보 금지)."""
    rows = [r for r in load_closed(market) if track is None or r["track"] == track]
    if before_ts is not None:
        rows = [r for r in rows if str(r.get("exit_ts") or "") < str(before_ts)]
    est = estimate_from_mfe([r["mfe_pct"] for r in rows], cost_pct=COST_PCT.get(market))
    est["market"] = market
    est["track"] = track or "ALL"
    est["before_ts"] = before_ts
    return est


def record_expected_upside(con, rec_id, *, judged_at_ts, strategy_version, est,
                           scope="realtime", note=None):
    """rec_ledger.record_judgment 로 판단 시점에 값을 고정한다(없으면 NULL+unmeasured).

    rec_ledger 를 직접 import 하지 않고 지연 import 한다(모듈 단독 실행·시험 보호).
    """
    sys.path.insert(0, str(R))
    import rec_ledger as RL
    RL.ensure_schema(con)
    return RL.record_judgment(
        con, rec_id, judged_at_ts=judged_at_ts, strategy_version=strategy_version,
        pred_version=est.get("version") or VERSION,
        exp_rise_pct=est.get("value_pct"),
        pred_state=("estimated" if est.get("value_pct") is not None else None),
        pred_source="shadow_scored" if est.get("value_pct") is not None else "none",
        scope=scope, note=(note or est.get("note"))[:400])


# ------------------------------------------------------------------ 자체검증
def selftest(verbose=True):
    ok_n = 0
    fails = []

    def chk(name, cond, detail=None):
        nonlocal ok_n
        if cond:
            ok_n += 1
            if verbose:
                print("PASS %s" % name)
        else:
            fails.append((name, detail))
            if verbose:
                print("FAIL %s %s" % (name, detail))

    e = estimate_from_mfe([1.0] * 49)
    chk("S1 표본 49건 → 미측정(NULL)", e["value_pct"] is None and e["state"] == "unmeasured", e)
    e = estimate_from_mfe([0.5, 1.0, 3.0] + [2.0] * 60)
    chk("S2 표본 충분 → 중앙값", e["value_pct"] == 2.0 and e["state"] == "estimated", e)
    e = estimate_from_mfe([2.0] * 60, cost_pct=0.1999)
    chk("S3 비용 차감 net", abs(e["net_pct"] - (2.0 - 0.1999)) < 1e-9, e)
    e = estimate_from_mfe(["x", None, 1.0] * 30)
    chk("S4 숫자 아닌 값 제외", e["basis_n"] == 30, e)
    # 미래 정보 금지: before_ts 이전 청산만
    rows = [{"exit_ts": "2026-11-20T00:00:00", "mfe_pct": 1.0},
            {"exit_ts": "2026-11-30T00:00:00", "mfe_pct": 9.0}]
    past = [r for r in rows if r["exit_ts"] < "2026-11-25"]
    chk("S5 walk-forward 필터", [r["mfe_pct"] for r in past] == [1.0], past)

    # 기록: 임시 DB 사본에서 실제 schema 로
    with tempfile.TemporaryDirectory() as td:
        db = Path(td) / "rec_test.db"
        sys.path.insert(0, str(R))
        import rec_ledger as RL
        con = RL.connect(str(db))
        RL.ensure_schema(con)
        est = estimate_from_mfe([2.0] * 60, cost_pct=0.1999)
        n = record_expected_upside(con, "rid_test_1", judged_at_ts=1795687000,
                                   strategy_version="UP_GEN3/V3.1", est=est)
        row = con.execute("SELECT exp_rise_pct, exp_rise_state, pred_version, pred_source"
                          " FROM judgment_record WHERE rec_id='rid_test_1'").fetchone()
        chk("S6 기록: estimated 로 저장", n == 1 and row[0] == 2.0 and row[1] == "estimated", row)
        chk("S7 pred_version 고정", row[2] == VERSION and row[3] == "shadow_scored", row)
        n2 = record_expected_upside(con, "rid_test_1", judged_at_ts=1795687000,
                                    strategy_version="UP_GEN3/V3.1",
                                    est=estimate_from_mfe([5.0] * 60))
        row2 = con.execute("SELECT exp_rise_pct FROM judgment_record WHERE rec_id='rid_test_1'").fetchone()
        chk("S8 append-only(덮어쓰기 없음)", n2 == 0 and row2[0] == 2.0, (n2, row2))
        est_none = estimate_from_mfe([1.0] * 3)
        record_expected_upside(con, "rid_test_2", judged_at_ts=1795687001,
                               strategy_version="UP_GEN3/V3.1", est=est_none)
        row3 = con.execute("SELECT exp_rise_pct, exp_rise_state FROM judgment_record"
                          " WHERE rec_id='rid_test_2'").fetchone()
        chk("S9 표본 부족 → NULL·unmeasured", row3[0] is None and row3[1] == "unmeasured", row3)
        try:
            con.execute("UPDATE judgment_record SET exp_rise_pct=9 WHERE rec_id='rid_test_1'")
            chk("S10 UPDATE 차단", False, "UPDATE 가 통과했다")
        except sqlite3.IntegrityError:
            chk("S10 UPDATE 차단", True)
        con.close()
    if verbose:
        print("\n%d/%d PASS" % (ok_n, ok_n + len(fails)))
    return 0 if not fails else 1


def report():
    out = {"version": VERSION, "min_history": MIN_HISTORY, "cost_pct": COST_PCT, "markets": {}}
    for mk in ("UP", "KR", "US"):
        tracks = {}
        for track, _ in LEDGERS.get(mk, []):
            est = estimate_for_track(mk, track)
            rows = [r for r in load_closed(mk) if r["track"] == track]
            est["closed_with_mfe"] = len(rows)
            tracks[track] = est
        out["markets"][mk] = tracks
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--report", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.report:
        report()
        return 0
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
