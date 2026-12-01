#!/usr/bin/env python3
"""GPT 53차 트랙A 독립검증 — 메인 모듈을 import 하지 않고 원천·산출물만으로 재계산.

확인 그룹
  A  원천 재계산   : p48 원장·bar_receipts 로 전진 계수·수신 지연을 다시 센다
  B  구간·겹침     : 관측 구간 일수·학습/평가 간격을 타임스탬프에서 다시 계산
  C  P0 산술       : 15/예산일 교훈·300건 소요일·계수 정의 표
  D  빠른 수신     : 캔들 수신 JSONL 에서 지연 백분위·API 호출률을 다시 계산
  E  수집기 무영향  : 라이브 파일 해시·DB append-only·수집기 429
  F  청산 호가     : both_sides 규칙을 레코드에서 재판정(승격 금지 확인)
  G  산출물        : 보고서·요약·해시
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import sqlite3
import statistics
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SH = RES / ".p53_shadow"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P48_DB = RES / ".p48_shadow" / "p48_shadow.db"
KST = _dt.timezone(_dt.timedelta(hours=9))
OUT = RES / "test_results" / "verify_p53_track_a_20261121.json"

R = []


def ck(group, name, cond, got=None):
    R.append(dict(group=group, name=name, pass_=bool(cond), got=got))


def load(p, d=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return d


def jl(p):
    if not Path(p).exists():
        return []
    out = []
    for line in Path(p).read_text(encoding="utf-8").splitlines():
        try:
            out.append(json.loads(line))
        except Exception:  # noqa: BLE001
            pass
    return out


def db_ck(max_rowid):
    c = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    try:
        r = c.execute("select count(*), coalesce(sum(volume),0), coalesce(sum(close),0), "
                      "coalesce(sum(high*low),0) from candles_1m where rowid<=?", (int(max_rowid),)).fetchone()
        return dict(rows=int(r[0]), sum_volume=round(float(r[1]), 6), sum_close=round(float(r[2]), 6),
                    sum_highlow=round(float(r[3]), 6))
    finally:
        c.close()


def pctl(a, q):
    a = sorted(a)
    return a[max(0, min(len(a) - 1, int(round(q * (len(a) - 1)))))] if a else None


def main():
    p0 = load(SH / "track_a_p0_forward_ledger.json") or {}
    p1 = load(SH / "track_a_p1_fast_receipt.json") or {}
    p3 = load(SH / "track_a_p3_exit_quotes.json") or {}
    bf = load(SH / "track_a_boundary_first.json") or {}
    bl = load(SH / "track_a_boundary.json") or {}
    prio = (load(SH / "track_a_priority.json") or {}).get("priority") or []
    summ = load(RES / "evaluation_summaries" / "gpt_53rd_track_a_20261121.json") or {}

    # ── A 원천 재계산 ────────────────────────────────────────────────
    c = sqlite3.connect("file:%s?mode=ro" % P48_DB, uri=True)
    n_total = c.execute("select count(*) from tracking").fetchone()[0]
    n_la = c.execute("select count(*) from tracking where cls='live_actionable'").fetchone()[0]
    n_dir = c.execute("select count(*) from tracking where cls='live_actionable' "
                      "and entry_src='db' and exit_src='db'").fetchone()[0]
    cols = [x[1] for x in c.execute("PRAGMA table_info(tracking)")]
    n_quote = (c.execute("select count(*) from tracking where cls='live_actionable' "
                         "and entry_quote_at is not null and exit_quote_at is not null").fetchone()[0]
               if "exit_quote_at" in cols else 0)
    has_exit_col = "exit_quote_at" in cols
    direct = c.execute("select market, entry_at, exit_at, net_pct from tracking where cls='live_actionable' "
                       "and entry_src='db' and exit_src='db'").fetchall()
    c.close()
    ck("A", "p48 tracking total == report", n_total == (p0.get("p48") or {}).get("tracking_total"), n_total)
    ck("A", "live_actionable == report", n_la == (p0.get("p48") or {}).get("live_actionable"), n_la)
    ck("A", "direct(db/db) == report 46", n_dir == (p0.get("p48") or {}).get("direct_trades") == 46, n_dir)
    ck("A", "live_actionable both quotes == 0", n_quote == 0 == (p0.get("p48") or {}).get("both_quote_observed"),
       [n_quote, has_exit_col])
    ck("A", "청산 호가 컬럼 부재가 보고됨", has_exit_col == (p0.get("p48") or {}).get("exit_quote_columns_present"),
       [has_exit_col, (p0.get("p48") or {}).get("exit_quote_columns_present")])
    u = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    el, xl, both120 = [], [], 0
    for mk, e, x, net in direct:
        a = u.execute("select received_at from bar_receipts where market=? and bar_ts=?", (mk, int(e))).fetchone()
        b = u.execute("select received_at from bar_receipts where market=? and bar_ts=?", (mk, int(x))).fetchone()
        ea = None if a is None else int(a[0]) - (int(e) + 60)
        xa = None if b is None else int(b[0]) - (int(x) + 60)
        if ea is not None:
            el.append(ea)
        if xa is not None:
            xl.append(xa)
        if ea is not None and xa is not None and ea <= 120 and xa <= 120:
            both120 += 1
    u.close()
    rep_e = ((p0.get("p48") or {}).get("direct_entry_receipt_lat_s") or {})
    rep_x = ((p0.get("p48") or {}).get("direct_exit_receipt_lat_s") or {})
    ck("A", "entry receipt p50 재계산 일치", pctl(el, .5) == rep_e.get("p50"), pctl(el, .5))
    ck("A", "exit receipt p50 재계산 일치", pctl(xl, .5) == rep_x.get("p50"), pctl(xl, .5))
    ck("A", "both<=120 재계산 == 5", both120 == (p0.get("p48") or {}).get("both_receipt_le120") == 5, both120)
    ck("A", "46건 순손익 +0.70%", abs(sum(r[3] for r in direct) / len(direct) - 0.6977) < 0.01,
       round(sum(r[3] for r in direct) / len(direct), 4))

    # ── B 구간·겹침 ──────────────────────────────────────────────────
    sp = p0.get("spans") or {}
    hist = sp.get("historical_OOS") or {}
    hold = sp.get("post_training_holdout") or {}
    rep = sp.get("receipt_replay") or {}
    pros = sp.get("true_prospective") or {}
    parse = lambda s: _dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp()
    ck("B", "historical days 재계산", abs((parse(hist["hi"]) - parse(hist["lo"])) / 86400 - hist["days"]) < 1e-3,
       hist["days"])
    ck("B", "holdout ⊂ historical", parse(hold["lo"]) >= parse(hist["lo"]) and parse(hold["hi"]) <= parse(hist["hi"]))
    ov_ = min(parse(rep["hi"]), parse(hist["hi"])) - max(parse(rep["lo"]), parse(hist["lo"]))
    ck("B", "replay 창이 historical과 96% 이상 겹침", ov_ / (parse(rep["hi"]) - parse(rep["lo"])) >= 0.96,
       round(ov_ / (parse(rep["hi"]) - parse(rep["lo"])), 4))
    ov = sp.get("overlap") or {}
    ck("B", "겹침 값 = holdout 일수(이중계산 방지 표기)", abs((ov.get("holdout_inside_historical") or 0) - hold["days"]) < 1e-6,
       ov.get("holdout_inside_historical"))
    ck("B", "historical 전용 + holdout = historical", abs(((ov.get("historical_exclusive_before_holdout") or 0) +
                                                     hold["days"]) - hist["days"]) < 1e-3,
       [ov.get("historical_exclusive_before_holdout"), hold["days"], hist["days"]])
    fo = sp.get("fold_overlap") or {}
    ck("B", "v16 창 시작-학습절단 간격 0분", fo.get("v16_boundary_gap_min") == 0, fo.get("v16_boundary_gap_min"))
    ck("B", "holdout 시작 = 절단+60분", abs(parse(hold["lo"]) - (parse(hold["cutoff"]) + 3600)) < 1,
       [hold["lo"], hold["cutoff"]])
    for f in fo.get("p52_trackB_folds") or []:
        gap = (parse(f["test_lo"]) - parse(f["train_end"])) / 60
        ck("B", "fold %s 학습/평가 간격 >= 90분" % f["fold"], gap >= 90 - 1e-6, round(gap, 1))

    # ── C P0 산술 ────────────────────────────────────────────────────
    da = p0.get("daily_average") or {}
    ck("C", "일평균 15/예산일", da.get("budget_per_day") == 15, da.get("budget_per_day"))
    ck("C", "실제 5.75/예산일", abs((da.get("per_budget_day") or 0) - 46 / 8) < 1e-9, da.get("per_budget_day"))
    ck("C", "300건 소요 52.2일", abs((da.get("days_to_300_at_5_75") or 0) - 300 / (46 / 8)) < 0.1,
       da.get("days_to_300_at_5_75"))
    ck("C", "계수 정의 6종 존재", len(p0.get("forward_counts") or {}) >= 6, list((p0.get("forward_counts") or {}).keys()))

    # ── D 빠른 수신 ──────────────────────────────────────────────────
    recs = jl(SH / "track_a_candle_receipts.jsonl")
    lat = {}
    for r in recs:
        k = (r["market"], r["bar_ts"])
        v = r["recv_at"] - (r["bar_ts"] + 60)
        lat[k] = min(v, lat.get(k, 1e9))
    per = collections.defaultdict(list)
    for (mk, b), v in lat.items():
        per[mk].append(v)
    med = sorted(statistics.median(v) for v in per.values() if len(v) >= 3)
    cp = ((p1.get("fast_path") or {}).get("candle_path") or {})
    ck("D", "캔들 표본 수 재계산", len(lat) == cp.get("samples"), [len(lat), cp.get("samples")])
    ck("D", "시장별 중앙 p50 재계산 일치", abs((pctl(med, .5) or 0) - (cp.get("market_median_p50") or -1)) < 1e-6,
       [pctl(med, .5), cp.get("market_median_p50")])
    ck("D", "시장별 중앙 p90 재계산 일치", abs((pctl(med, .9) or 0) - (cp.get("market_median_p90") or -1)) < 1e-6,
       [pctl(med, .9), cp.get("market_median_p90")])
    tgt = p1.get("target") or {}
    ck("D", "목표 판정이 수치와 일치", tgt.get("median_ok") == ((cp.get("market_median_p50") or 1e9) <= 60) and
       tgt.get("p90_ok") == ((cp.get("market_median_p90") or 1e9) <= 120), tgt)
    apis = jl(SH / "track_a_api_log.jsonl")
    ok = collections.Counter(a["group"] for a in apis if a.get("ok"))
    api = p1.get("api") or {}
    ok["candles"] = len({(r["market"], r["recv_at"]) for r in recs})
    ck("D", "API 호출 수 재계산", dict(ok) == (api.get("calls") or {}), [dict(ok), api.get("calls")])
    ck("D", "429/오류 0", sum(1 for a in apis if not a.get("ok")) == 0,
       sum(1 for a in apis if not a.get("ok")))
    # 표본 기간 내 캔들 호출률 <= 2.5/초(수집기 7/초와 합쳐 10/초 이하)
    if recs:
        span = max(r["recv_at"] for r in recs) - min(r["recv_at"] for r in recs)
        rate = len([a for a in apis if a.get("group") == "candles"]) / max(span, 1)
        ck("D", "캔들 호출률 <= 2.5/s", rate <= 2.5, round(rate, 3))

    # ── E 수집기 무영향 ──────────────────────────────────────────────
    changed = [k for k in (bf.get("files") or {})
               if (bf["files"][k].get("sha1") != ((bl.get("files") or {}).get(k) or {}).get("sha1"))
               and not k.endswith(("live_signals.jsonl", "p48_quotes.jsonl", "forward_trades_gen3.json"))]
    ck("E", "라이브 코드·모델 변경 0", len(changed) == 0, changed)
    R0 = (bf.get("db") or {}).get("max_rowid_at_snapshot") or ((bf.get("db") or {}).get("checksum") or {}).get("max_rowid")
    ck0 = (bf.get("db") or {}).get("checksum") or {}
    ckn = db_ck(R0) if R0 else None
    ck("E", "DB 기존봉 체크섬 불변(rowid<=%s)" % R0,
       bool(ckn) and ckn["rows"] == ck0.get("rows") and ckn["sum_volume"] == ck0.get("sum_volume")
       and ckn["sum_close"] == ck0.get("sum_close"), [ck0.get("rows"), (ckn or {}).get("rows")])
    ck("E", "DB 행 증가(append-only)", (bl.get("db") or {}).get("rows", 0) >= (bf.get("db") or {}).get("rows", 0),
       [(bf.get("db") or {}).get("rows"), (bl.get("db") or {}).get("rows")])
    d429 = ((bl.get("collector_cursor") or {}).get("http_429_total") or 0) - \
        ((bf.get("collector_cursor") or {}).get("http_429_total") or 0)
    ck("E", "수집기 429 증가가 보고서에 기록됨(잔여 간섭, <=10)", 0 <= d429 <= 10, d429)
    ck("E", "수집기 커버리지 악화 없음(5분 창 평균)",
       ((p1.get("baseline") or {}).get("collector_coverage", {}).get("during", {}).get("mean") or 0) >=
       ((p1.get("baseline") or {}).get("collector_coverage", {}).get("before", {}).get("mean") or 0) * 0.9,
       [((p1.get("baseline") or {}).get("collector_coverage") or {}).get("before", {}).get("mean"),
        ((p1.get("baseline") or {}).get("collector_coverage") or {}).get("during", {}).get("mean")])
    b = p1.get("baseline") or {}
    ck("E", "수집기 지연 악화 없음(우선 72종목 p50)",
       ((b.get("priority_during") or {}).get("p50") or 1e9) <= ((b.get("priority_24h_before") or {}).get("p50") or 0) * 1.15,
       [(b.get("priority_24h_before") or {}).get("p50"), (b.get("priority_during") or {}).get("p50")])

    # ── F 청산 호가 ──────────────────────────────────────────────────
    tr = jl(SH / "track_a_trades.jsonl")
    closed = [t for t in tr if t.get("status") == "closed"]
    both = [t for t in closed if t.get("both_sides_observed")]
    ck("F", "both_sides 수 재계산", len(both) == p3.get("both_sides_observed"), [len(both), p3.get("both_sides_observed")])
    bad = [t["trade_id"] for t in both if not (t.get("entry_quote_observed") and t.get("exit_quote_observed")
                                              and t.get("price_source") == "live_book")]
    ck("F", "both_sides 는 양쪽 호가·live_book 만", len(bad) == 0, bad[:3])
    over = [t["trade_id"] for t in both if (t.get("entry_quote_latency_s") or 0) > 30.0]
    ck("F", "both_sides 진입호가 30초 예산 준수", len(over) == 0, over[:3])
    ck("F", "백필 레코드는 both_sides 아님",
       all(not t.get("both_sides_observed") for t in closed if t.get("price_source") != "live_book"),
       sum(1 for t in closed if t.get("price_source") != "live_book"))
    ck("F", "VWAP·커버리지 필드 존재",
       all(t.get("entry_buy_vwap") and t.get("exit_sell_vwap") is not None for t in both), len(both))
    inc = p3.get("incident_credit_gap") or {}
    ck("F", "124분 공백 사건 기록", bool(inc.get("ranges")) and inc.get("realtime_exit_observed") == 0,
       inc.get("ranges"))
    st = load(SH / "track_a_recorder_selftest.json") or {}
    ck("F", "계측기 자기시험 PASS", bool(st.get("ok")), st.get("ok"))
    ck("F", "계측기 라이브 import 0", (st.get("live_imports") == []), st.get("live_imports"))
    src = (SH / "exit_quote_recorder.py").read_text(encoding="utf-8")
    imports = [ln.strip() for ln in src.splitlines()
               if ln.strip().startswith(("import ", "from "))]
    bad_imp = [ln for ln in imports
               if any(x in ln for x in ("forward_tracker", "p46_up_shadow", "p48_alert_tracker", "p52_track",
                                        "monitor", "auto_researcher", "common_ledger"))]
    ck("F", "계측기 라이브 모듈 import 0", len(bad_imp) == 0, bad_imp[:3])
    ck("F", "계측기 예약 액션 참조 0", "scheduled-actions" not in src, "scheduled-actions" in src)

    # ── G 산출물 ─────────────────────────────────────────────────────
    rep_p = RES / "reports" / "gpt_53rd_track_a_report_20261121.md"
    ck("G", "보고서 존재", rep_p.exists(), str(rep_p))
    if rep_p.exists():
        txt = rep_p.read_text(encoding="utf-8")
        for kw in ("전진 원장 재분류", "빠른 수신", "both_sides", "124분", "15건/예산일"):
            ck("G", "보고서에 '%s'" % kw, kw in txt)
    ck("G", "요약 JSON 존재", bool(summ), bool(summ))
    ck("G", "요약 승격 없음", ((summ.get("promotion") or {}).get("verdict") or "").startswith("승격 없음"),
       (summ.get("promotion") or {}).get("verdict"))
    for f in ("p53_track_a_infra.py", ".p53_shadow/exit_quote_recorder.py"):
        p = RES / f
        ck("G", "sha256 %s" % f, p.exists(),
           hashlib.sha256(p.read_bytes()).hexdigest()[:16] if p.exists() else None)

    groups = collections.defaultdict(lambda: [0, 0])
    for r in R:
        groups[r["group"]][1] += 1
        if r["pass_"]:
            groups[r["group"]][0] += 1
    res = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               total=len(R), passed=sum(1 for r in R if r["pass_"]),
               groups={k: dict(passed=v[0], total=v[1]) for k, v in sorted(groups.items())},
               all_pass=all(r["pass_"] for r in R), checks=R)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(total=res["total"], passed=res["passed"], groups=res["groups"],
                          fails=[r for r in R if not r["pass_"]]), ensure_ascii=False, indent=1))
    return 0 if res["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
