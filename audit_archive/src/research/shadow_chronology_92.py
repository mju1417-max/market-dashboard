#!/usr/bin/env python3
"""92차 #19791 4항 — F(`EARLY_CAPTURE_R1`)·GEN3 Shadow 신호별 판단·수신 시각 대조.

확인하는 4개 시각(신호 ID별):
  ① 봉 확정 시각   = 신호봉 ts + 60초
  ② 사용한 데이터의 최초 수신 시각 = `bar_receipts(market, bar_ts)` 의 received_at
     (보조: 그 행이 저장한 received_at / recv_lag_sec)
  ③ 실제 판단 시각 = 행의 decision_at (그대로)
  ④ 모의 진입 가능 시각 = 행의 entry_ts / entry_available

판정:
  · 입증   : 봉확정 ≤ 최초수신 ≤ 판단 ≤ 진입  (네 시각의 순서가 데이터로 증명됨)
  · 역전   : 판단 < 최초수신  (기록된 판단시각이 데이터 도착 전 — 그 판단은 입증 불가)
  · 수신미확인: bar_receipts·행 모두 수신 시각이 없음 → 검증 대기
  · 체결불가: 진입 < 최초수신 (데이터 도착 전 체결 — 손익 자체를 다시 계산해야 함)

정정 재구성:
  판단시각을 `max(기록 판단, 최초수신)` 으로 올리고, 그 시각 이후 **첫 1분봉 시가**를 진입가로 다시 잡아
  같은 보유규칙(F 120분·GEN3 120분)으로 손익을 재계산한다. 진입이 이미 수신 뒤라면 값이 바뀌지 않는다.
"""
import argparse
import datetime as dt
import json
import sqlite3
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
F_PATH = SA / "🔬-up-shadow-entry-gap-r2" / "state" / "shadow_early_capture.jsonl"
A_PATH = SA / "🔬-up-shadow-entry-gap-r2" / "state" / "shadow_entry_gap.jsonl"
F_RUNS = SA / "🔬-up-shadow-entry-gap-r2" / "state" / "shadow_early_capture_runs.jsonl"
DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

HOLD_MIN = 120
FEE = 0.0005
SLIP = 0.001
F_PREREG = "2026-11-26T21:05:00"
A_PREREG = "2026-11-26T17:10:00"


def kst(ep):
    if ep is None:
        return None
    return dt.datetime.fromtimestamp(int(ep) + 9 * 3600, dt.timezone.utc).strftime("%m-%d %H:%M:%S")


def kst_iso(ep):
    if ep is None:
        return None
    return dt.datetime.fromtimestamp(int(ep) + 9 * 3600, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def load_jsonl(p):
    out = []
    try:
        for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if line:
                out.append(json.loads(line))
    except OSError:
        pass
    return out


class Bars:
    """수집기와 동시에 읽는 DB라 immutable=1 은 페이지 불일치(DatabaseError)를 낼 수 있다.

    immutable 로 열고, 오류가 나면 WAL 동시 읽기(mode=ro)로 다시 연다(실측 08:06 'malformed' 1회).
    """

    def __init__(self):
        self.urls = ["file:%s?mode=ro&immutable=1" % DB, "file:%s?mode=ro" % DB]
        self._open(0)

    def _open(self, i):
        self.con = sqlite3.connect(self.urls[i], uri=True, timeout=20)
        self.c = self.con.cursor()
        self._idx = i

    def _exec(self, sql, args):
        try:
            return self.c.execute(sql, args).fetchone()
        except sqlite3.DatabaseError:
            if self._idx + 1 < len(self.urls):
                try:
                    self.con.close()
                except Exception:
                    pass
                self._open(self._idx + 1)
                return self.c.execute(sql, args).fetchone()
            raise

    def receipt(self, market, bar_ts):
        r = self._exec("select received_at from bar_receipts where market=? and bar_ts=?",
                       (market, int(bar_ts)))
        return int(r[0]) if r else None

    def bar(self, market, ts_ep):
        u = dt.datetime.fromtimestamp(int(ts_ep), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        r = self._exec("select open, close, high, low from candles_1m where market=? and ts_utc=?",
                       (market, u))
        return r

    def next_open(self, market, after_ep):
        """after_ep 이후 첫 봉의 (ts, open)."""
        u = dt.datetime.fromtimestamp(int(after_ep), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        r = self._exec("select ts_utc, open from candles_1m where market=? and ts_utc>? "
                       "order by ts_utc limit 1", (market, u))
        if not r:
            return None, None
        ep = int(dt.datetime.strptime(r[0][:19], "%Y-%m-%dT%H:%M:%S")
                 .replace(tzinfo=dt.timezone.utc).timestamp())
        return ep, float(r[1])

    def close_at(self, market, ts_ep):
        r = self.bar(market, ts_ep)
        return float(r[1]) if r else None


def pnl(entry, exit_, fee=FEE, slip=SLIP):
    if not entry or not exit_:
        return None
    return ((exit_ * (1 - fee) * (1 - slip)) / (entry * (1 + fee) * (1 + slip)) * 100 - 100)


def classify(row, recv, entry_ep):
    bar_close = int(row["signal_ep"]) + 60 if row.get("signal_ep") else None
    dec = row.get("decision_epoch")
    if recv is None:
        return "수신미확인"
    if entry_ep is not None and entry_ep < recv:
        return "체결불가"
    if dec is not None and dec < recv:
        return "역전"
    if entry_ep is None:
        # 진입이 없는 행(취소·미체결) — 판단까지의 순서만 입증되고 진입 가능 시각은 미측정.
        return "진입없음(판단까지 입증)" if (bar_close is None or (bar_close <= recv <= dec)) else "순서불명"
    if bar_close is not None and not (bar_close <= recv <= dec <= entry_ep):
        return "순서불명"
    return "입증"


def analyze_f(bars):
    rows = load_jsonl(F_PATH)
    out = []
    for r in rows:
        sym, sig = r["symbol"], r["signal_ep"]
        recv_db = bars.receipt(sym, sig)
        recv_row = r.get("received_epoch")
        recv = recv_db if recv_db is not None else recv_row
        entry = r.get("entry_ts_epoch")
        dec = r.get("decision_epoch")
        bar_close = int(sig) + 60
        verdict = classify(dict(r, signal_ep=sig), recv, entry)
        # 정정 재구성
        corr = None
        if recv is not None and entry is not None and dec is not None:
            new_dec = max(dec, recv)
            if entry >= new_dec:
                corr = {"decision_ep": new_dec, "entry_ep": entry, "entry_price": r.get("entry_price"),
                        "pnl_pct": r.get("pnl_pct"), "changed": False,
                        "why": "진입이 이미 최초수신 뒤 — 진입가·손익 불변"}
            else:
                nts, nopen = bars.next_open(sym, new_dec)
                if nts is not None:
                    ex = nts + HOLD_MIN * 60
                    ec = bars.close_at(sym, ex)
                    corr = {"decision_ep": new_dec, "entry_ep": nts, "entry_price": nopen,
                            "exit_ep": ex, "exit_price": ec,
                            "pnl_pct": pnl(nopen, ec), "changed": True,
                            "why": "진입이 최초수신보다 앞서 있어 다음 봉 시가로 재진입"}
                else:
                    corr = {"decision_ep": new_dec, "changed": True, "pnl_pct": None,
                            "why": "정정 후 진입봉 없음 — 손익 미측정"}
        out.append({
            "id": r["id"], "symbol": sym, "arm": "F_EARLY_CAPTURE_R1",
            "signal_bar_ts": kst_iso(sig), "bar_close": kst_iso(bar_close),
            "receipt_db": kst_iso(recv_db), "receipt_row": r.get("received_at"),
            "receipt_used": kst_iso(recv),
            "decision": r.get("decision_at"), "entry": r.get("entry_ts"),
            "bar_close_ep": bar_close, "receipt_ep": recv, "decision_ep": dec,
            "entry_ep": entry, "exit_ep": r.get("exit_ts_epoch"),
            "pnl_pct": r.get("pnl_pct"), "matured": r.get("matured"),
            "capture_hit": r.get("capture_hit"), "entry_vs_onset": r.get("entry_vs_onset"),
            "decision_minus_receipt_sec": (dec - recv) if (dec is not None and recv is not None) else None,
            "entry_minus_receipt_sec": (entry - recv) if (entry is not None and recv is not None) else None,
            "verdict": verdict, "correction": corr,
            "exit_bar_receipt": kst_iso(bars.receipt(sym, r.get("exit_ts_epoch"))) if r.get("exit_ts_epoch") else None,
        })
    return out


def analyze_a(bars):
    rows = [r for r in load_jsonl(A_PATH) if (r.get("decision_at") or "") >= A_PREREG]
    out = []
    for r in rows:
        sym, sig = r["symbol"], r["signal_bar_epoch"]
        entry = r.get("entry_ts_epoch")
        dec = r.get("decision_epoch")
        bar_close = int(sig) + 60
        recv_db = bars.receipt(sym, sig)
        # A팔은 recv_lag_sec 로 수신 시각을 역산할 수 있다(봉확정 + lag).
        recv_row = (bar_close + int(r["recv_lag_sec"])) if r.get("recv_lag_sec") is not None else None
        recv = recv_db if recv_db is not None else recv_row
        verdict = classify({"signal_ep": sig, "decision_epoch": dec}, recv, entry)
        corr = None
        if recv is not None and dec is not None and entry is not None:
            new_dec = max(dec, recv)
            if entry >= new_dec:
                corr = {"decision_ep": new_dec, "entry_ep": entry, "pnl_pct": r.get("pnl_pct"),
                        "changed": False, "why": "진입이 최초수신 뒤 — 진입가·손익 불변"}
            else:
                nts, nopen = bars.next_open(sym, new_dec)
                if nts is not None:
                    ex = nts + HOLD_MIN * 60
                    ec = bars.close_at(sym, ex)
                    corr = {"decision_ep": new_dec, "entry_ep": nts, "entry_price": nopen,
                            "exit_ep": ex, "exit_price": ec, "pnl_pct": pnl(nopen, ec),
                            "changed": True, "why": "진입이 최초수신보다 앞서 있어 다음 봉 시가로 재진입"}
                else:
                    corr = {"decision_ep": new_dec, "changed": True, "pnl_pct": None,
                            "why": "정정 후 진입봉 없음"}
        out.append({
            "id": r["id"], "symbol": sym, "arm": "GEN3_A_shadow",
            "signal_bar_ts": kst_iso(sig), "bar_close": kst_iso(bar_close),
            "receipt_db": kst_iso(recv_db), "receipt_from_lag": kst_iso(recv_row),
            "receipt_used": kst_iso(recv), "recv_lag_sec": r.get("recv_lag_sec"),
            "decision": r.get("decision_at"), "entry": r.get("entry_ts"),
            "bar_close_ep": bar_close, "receipt_ep": recv, "decision_ep": dec,
            "entry_ep": entry, "exit_ep": r.get("exit_ts_epoch"),
            "pnl_pct": r.get("pnl_pct"), "matured": r.get("matured"),
            "decision_minus_receipt_sec": (dec - recv) if (dec is not None and recv is not None) else None,
            "entry_minus_receipt_sec": (entry - recv) if (entry is not None and recv is not None) else None,
            "verdict": verdict, "correction": corr,
        })
    return out


def summarize(rows, label):
    inv = [r for r in rows if r["verdict"] == "역전"]
    unv = [r for r in rows if r["verdict"] == "수신미확인"]
    ok = [r for r in rows if r["verdict"] == "입증"]
    noentry = [r for r in rows if r["verdict"].startswith("진입없음")]
    bad = [r for r in rows if r["verdict"] == "체결불가"]
    mat = [r for r in rows if r.get("matured") and r.get("pnl_pct") is not None]
    mat_corr = [r for r in mat if (r.get("correction") or {}).get("pnl_pct") is not None]
    return {
        "arm": label, "n": len(rows), "proven": len(ok), "no_entry_proven_to_decision": len(noentry),
        "inverted": len(inv),
        "unverified": len(unv), "entry_before_receipt": len(bad),
        "inverted_ids": [r["id"] for r in inv],
        "unverified_ids": [r["id"] for r in unv],
        "entry_before_receipt_ids": [r["id"] for r in bad],
        "matured_n": len(mat),
        "matured_sum_pnl_pct": round(sum(r["pnl_pct"] for r in mat), 4) if mat else None,
        "matured_mean_pnl_pct": round(sum(r["pnl_pct"] for r in mat) / len(mat), 4) if mat else None,
        "matured_corrected_sum_pnl_pct": round(sum(r["correction"]["pnl_pct"] for r in mat_corr), 4) if mat_corr else None,
        "matured_corrected_n": len(mat_corr),
        "matured_changed_n": sum(1 for r in mat if (r.get("correction") or {}).get("changed")),
        "pre_onset_n": sum(1 for r in rows if r.get("entry_vs_onset") == "pre_onset"),
        "lead_median_min": None,
        "inverted_lead_median_sec": (sorted([r["decision_minus_receipt_sec"] for r in inv])[len(inv) // 2]
                                     if inv else None),
    }


def f_maturity(bars):
    """F 성숙 6건: 실제 청산 시각·청산봉 최초 수신(=채점 가능 시각)·확정 창(04:00:39~04:05:29)."""
    rows = load_jsonl(F_PATH)
    mat = [r for r in rows if r.get("matured") and r.get("pnl_pct") is not None]
    runs = load_jsonl(F_RUNS)
    before = None
    after = None
    for r in runs:
        at = r.get("at_kst") or ""
        n = (r.get("cycle") or {}).get("n_matured")
        if at.startswith("2026-11-27T04:00"):
            before = {"at": at, "n_matured": n, "entries": (r.get("cycle") or {}).get("n_entries")}
        if at.startswith("2026-11-27T04:05"):
            after = {"at": at, "n_matured": n, "entries": (r.get("cycle") or {}).get("n_entries")}
    out = []
    for r in sorted(mat, key=lambda x: x.get("exit_ts_epoch") or 0):
        ex = r.get("exit_ts_epoch")
        ex_recv = bars.receipt(r["symbol"], ex) if ex else None
        out.append({
            "id": r["id"], "symbol": r["symbol"], "entry": r.get("entry_ts"),
            "actual_maturity_at": kst_iso(ex + 60) if ex else None,
            "exit_bar_receipt": kst_iso(ex_recv),
            "gradable_at": kst_iso(max(ex + 60, ex_recv) if (ex and ex_recv) else (ex + 60 if ex else None)),
            "pnl_pct": r.get("pnl_pct"),
            "capture_hit": r.get("capture_hit"), "entry_vs_onset": r.get("entry_vs_onset"),
        })
    return {"rows": out, "run_0400": before, "run_0405": after,
            "sum_pnl_pct": round(sum(r["pnl_pct"] for r in mat), 4) if mat else None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    bars = Bars()
    f = analyze_f(bars)
    g = analyze_a(bars)
    out = {
        "generated_at_kst": dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).isoformat(timespec="seconds"),
        "rule": {"bar_close": "signal bar ts + 60s",
                 "receipt_source": "bar_receipts(market,bar_ts).received_at",
                 "decision_source": "ledger decision_at",
                 "entry_source": "ledger entry_ts (모의 진입 가능 시각)",
                 "hold_min": HOLD_MIN, "fee": FEE, "slip": SLIP,
                 "prereg": {"F": F_PREREG, "GEN3_A": A_PREREG}},
        "summary": {"F_all": summarize(f, "F_EARLY_CAPTURE_R1"),
                    "GEN3_A_prereg": summarize(g, "GEN3_A_shadow")},
        "F": f, "GEN3_A": g,
        "F_maturity": f_maturity(bars),
    }
    s = json.dumps(out, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).write_text(s, encoding="utf-8")
        print("wrote", a.out)
    else:
        print(s)


if __name__ == "__main__":
    main()
