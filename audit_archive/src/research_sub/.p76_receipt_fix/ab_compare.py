#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""76차 P0 — bar_receipts 영수증 매칭 수정 **전/후 실측 비교**(읽기전용 + 격리 사본).

경계
  · 운영 1분봉 DB 는 mode=ro/query_only 로만 읽는다.
  · 운영 원장(scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db)은 **읽기전용**으로만 읽는다.
  · classify_saved 비교는 원장의 **격리 사본**에서만 실행한다(원본 무변경).
  · 실거래·주문·예약·전략 동결 변경 없음.

산출: research/.p76_receipt_fix/ab_compare_result.json
"""
from __future__ import annotations

import importlib.util
import json
import shutil
import sqlite3
import statistics
import sys
import traceback
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
W = RES / ".p76_receipt_fix"
LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
BEFORE = W / "production_connected.py.before"
AFTER = RES / "production_connected.py"

sys.path.insert(0, str(RES))
import production_connected as PC          # noqa: E402  (수정 후)

MK_DB = {
    "UP": WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}


def load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def ro(path) -> sqlite3.Connection:
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=20)
    c.execute("pragma query_only=ON")
    return c


def before_query(conn, sym, bar_ts):
    """수정 전 코드 그대로: `where symbol=?` (업비트는 이 컬럼이 없어 예외)."""
    try:
        q = ("select bar_ts, received_at from bar_receipts where symbol=? and bar_ts between ? and ?")
        r = conn.execute(q, (sym, int(bar_ts), int(bar_ts))).fetchone()
        return (int(r[1]) if r else None), None
    except Exception as exc:
        return None, "%s: %s" % (type(exc).__name__, exc)


def part_a(rows) -> dict:
    """동일 표본(110행)에 대해 수정 전/후 조회를 그대로 재현해 매칭률·분포를 비교한다."""
    PC.reset_receipt_diag()
    out = dict(rows=len(rows), per_market={}, before=dict(matched=0, errors={}), after=dict(matched=0))
    conns = {m: ro(p) for m, p in MK_DB.items()}
    try:
        for mk, sym, bt, bc, dec in rows:
            pm = out["per_market"].setdefault(mk, dict(rows=0, before_matched=0, after_matched=0,
                                                       after_usable=0, before_bar_close=0,
                                                       after_decision=0))
            pm["rows"] += 1
            conn = conns[mk]
            rb, errb = before_query(conn, sym, bt)
            if errb:
                out["before"]["errors"][errb] = out["before"]["errors"].get(errb, 0) + 1
            ra = PC._receipts(conn, mk, sym, [int(bt)]).get(int(bt))
            if rb is not None:
                out["before"]["matched"] += 1
                pm["before_matched"] += 1
            if ra is not None:
                out["after"]["matched"] += 1
                pm["after_matched"] += 1
                if bc is not None and ra < int(bc):
                    pm["before_bar_close"] += 1
                elif dec is not None and ra > int(dec):
                    pm["after_decision"] += 1
                else:
                    pm["after_usable"] += 1
    finally:
        for c in conns.values():
            c.close()
    out["after"]["diag"] = PC.receipt_diag()
    return out


def _dist(rows, key):
    vals = [r[key] for r in rows if r.get(key) is not None]
    if not vals:
        return None
    return dict(n=len(vals), min=min(vals), p50=int(statistics.median(vals)), max=max(vals))


def part_b(rows) -> dict:
    """격리 사본 원장 2개에서 수정 전/후 `classify_saved` 를 실제로 돌려 저장 결과를 비교한다."""
    ab = W / "ab"
    ab.mkdir(parents=True, exist_ok=True)
    out = dict(source_rows=len(rows), copies={}, persisted={}, errors={})
    mods = {"before": None, "after": PC}
    try:                      # .before 확장자는 importlib 가 모듈로 읽지 못한다 → .py 사본으로 적재
        before_py = ab / "production_connected_before.py"
        shutil.copyfile(BEFORE, before_py)
        mods["before"] = load_module(before_py, "pc_before_p76")
    except Exception:
        out["errors"]["before_import"] = traceback.format_exc()[-800:]
    for tag in ("before", "after"):
        src = ab / ("ledger_%s.db" % tag)
        if src.exists():
            src.unlink()
        try:
            s, d = ro(LEDGER), sqlite3.connect(str(src))
            s.backup(d)
            s.close()
            d.close()
            out["copies"][tag] = dict(path=str(src.relative_to(WS)), bytes=src.stat().st_size)
        except Exception:
            out["errors"]["copy_" + tag] = traceback.format_exc()[-800:]
            continue
        mod = mods.get(tag)
        if mod is None:
            continue
        try:
            res = mod.classify_saved(str(src))       # 원장 사본에만 쓴다
            out["persisted"][tag] = dict(result=res)
        except Exception:
            out["errors"]["classify_" + tag] = traceback.format_exc()[-1200:]
            continue
        c = ro(src)
        try:
            q = ("select market, count(*), sum(first_received_ts is not null), "
                 "sum(collector_received_at is not null) from prod_signals group by market")
            out["persisted"][tag]["by_market"] = {
                m: dict(rows=n, first_received=f, collector_received=cr) for m, n, f, cr in c.execute(q)}
            q2 = ("select market, capture_class, count(*) from prod_signals group by market, capture_class")
            out["persisted"][tag]["capture_classes"] = {
                "%s|%s" % (m, cl): n for m, cl, n in c.execute(q2)}
            lag = [r[0] - r[1] for r in c.execute(
                "select collector_received_at, bar_close_at from prod_signals "
                "where collector_received_at is not null and bar_close_at is not null")]
            out["persisted"][tag]["lag_sec"] = _dist([dict(v=v) for v in lag], "v")
            out["persisted"][tag]["first_received_ts_dist"] = _dist(
                [dict(v=r[0]) for r in c.execute(
                    "select first_received_ts from prod_signals where first_received_ts is not null")], "v")
            out["persisted"][tag]["late_reason_with_receipt"] = [
                dict(market=m, symbol=s, bar_ts=b, late_reason=lr, first_received=f, collector=cv)
                for m, s, b, lr, f, cv in c.execute(
                    "select market,symbol,bar_ts,late_reason,first_received_ts,collector_received_at "
                    "from prod_signals where collector_received_at is not null order by market, symbol, bar_ts")]
        finally:
            c.close()
    return out


def part_c(rows) -> dict:
    """실제 단계 호출(격리 원장 + 읽기전용 시장 DB)에서 오류 0건인지 확인한다."""
    import subprocess
    ab = W / "ab"
    stage_db = ab / "ledger_stage.db"
    if stage_db.exists():
        stage_db.unlink()
    s, d = ro(LEDGER), sqlite3.connect(str(stage_db))
    s.backup(d)
    s.close()
    d.close()
    out = dict(db=str(stage_db.relative_to(WS)), runs={}, status_readonly=None)
    cmds = {
        "status_prod_readonly": [sys.executable, str(AFTER), "--db", str(LEDGER), "--stage", "status"],
        "register_prereg_UP": [sys.executable, str(AFTER), "--db", str(stage_db),
                               "--stage", "register_prereg", "--market", "UP", "--tag", "P76T",
                               "--start-back", "7200", "--quiet"],
        "register_prereg_US": [sys.executable, str(AFTER), "--db", str(stage_db),
                               "--stage", "register_prereg", "--market", "US", "--tag", "P76T",
                               "--start-back", "7200", "--quiet"],
        "stage_shadow_scan_UP": [sys.executable, str(AFTER), "--db", str(stage_db),
                                 "--stage", "shadow_scan", "--market", "UP", "--budget", "10", "--quiet"],
        "stage_shadow_scan_US": [sys.executable, str(AFTER), "--db", str(stage_db),
                                 "--stage", "shadow_scan", "--market", "US", "--budget", "10", "--quiet"],
    }
    for name, cmd in cmds.items():
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=90, cwd=str(WS))
            out_s = (p.stdout or "").strip()
            parsed = None
            try:
                parsed = json.loads(out_s) if out_s else None     # --stage status 는 indent=1 로 출력
            except Exception:
                try:
                    parsed = json.loads(out_s.splitlines()[-1]) if out_s else None
                except Exception:
                    parsed = None
            entry = dict(rc=p.returncode, stdout_tail=out_s[-300:],
                         stderr_tail=(p.stderr or "")[-600:])
            if name == "status_prod_readonly":
                out["status_readonly"] = dict(rc=p.returncode, ok=bool(parsed),
                                              markets=sorted((parsed or {}).get("markets", {}).keys()),
                                              stderr_tail=entry["stderr_tail"])
                continue
            if name.startswith("register_prereg"):
                entry["registered"] = (parsed or {}).get("prod_id")
                out["runs"][name] = entry
                continue
            entry["status"] = (parsed or {}).get("status")
            entry["receipts_diag"] = (parsed or {}).get("receipts")
            entry["detail"] = {k: (parsed or {}).get("detail", {}).get(k)
                               for k in ("status", "signals_added", "expired", "blocked", "shadows",
                                         "symbols", "scanned_symbols")}
            out["runs"][name] = entry
        except Exception:
            out["runs"][name] = dict(error=traceback.format_exc()[-600:])
    return out


def main() -> int:
    c = ro(LEDGER)
    try:
        rows = [(m, s, int(bt), (int(bc) if bc is not None else None), (int(dec) if dec is not None else None))
                for m, s, bt, bc, dec in c.execute(
                    "select market, symbol, bar_ts, bar_close_ts, decision_at from prod_signals "
                    "order by market, symbol, bar_ts")]
        pre = dict(
            rows=len(rows),
            per_market={m: n for m, n in c.execute("select market, count(*) from prod_signals group by 1")},
            first_received_before=int(c.execute(
                "select count(*) from prod_signals where first_received_ts is not null").fetchone()[0]),
            collector_received_before=int(c.execute(
                "select count(*) from prod_signals where collector_received_at is not null").fetchone()[0]),
        )
    finally:
        c.close()
    res = dict(generated_at=PC.now_iso(), ledger=str(LEDGER), pre=pre,
               a_readonly=part_a(rows), b_classify_saved=part_b(rows), c_stage_runs=part_c(rows))
    (W / "ab_compare_result.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                              encoding="utf-8")
    summary = dict(pre=pre, a={k: res["a_readonly"][k] for k in ("before", "after", "per_market")},
                   c=res["c_stage_runs"],
                   b_persisted={tag: dict(by_market=v.get("by_market"), capture_classes=v.get("capture_classes"),
                                          lag_sec=v.get("lag_sec"),
                                          first_received_ts_dist=v.get("first_received_ts_dist"),
                                          n_receipts=len(v.get("late_reason_with_receipt") or []),
                                          result=v.get("result"))
                                 for tag, v in res["b_classify_saved"]["persisted"].items()},
                   b_errors=res["b_classify_saved"]["errors"])
    print(json.dumps(summary, ensure_ascii=False, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
