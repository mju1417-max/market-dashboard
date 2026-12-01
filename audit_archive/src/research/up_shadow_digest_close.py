#!/usr/bin/env python3
"""UP Shadow 일일 다이제스트 — check.sh 안에서 AI 없이 0원으로 닫는다.

무엇을 하는가 (2026-11-23 정욱님 승인 #13892: 다이제스트를 텔레그램 0원 직송으로)
  1. state 원장을 연구 DB 로 멱등 반영(`p46 --stage ingest`)하고 지연 통계를 갱신
     (`p46 --stage alignment`)한다. **단, 체크 샌드박스는 자기 state/ 밖이 읽기전용**이라
     research/.p46_shadow 쓰기가 막히면 그 두 단계는 `ingest_deferred`로 남기고 넘어간다
     (원본 JSONL 은 그대로 남으므로 나중에 쓰기가 되는 AI 회차가 그대로 반영한다).
  2. 지난 24시간 측정 사실만으로 한 줄 다이제스트를 만든다 — 회차 수, 결정 지연
     중앙/p90, 60·120·300초 이내 비율, 신호 건수, 특이사항(실행 공백·러너 정지·수신 공백).
  3. 텔레그램으로 직송하고 `state/last_digest.json` 을 닫는다.

경계
  * 쓰기는 `state/`(이 액션의 state)·research/.p46_shadow·research/reports 만. 새 파일을
    만들지 않고 기존 텔레그램 설정(research/.telegram_config.json)을 읽기만 한다.
  * 표본이 작을 때 성과를 주장하지 않는다 — 지연·인과성 사실만 말한다.
  * 어떤 신호도 실거래·모의투자로 보내지 않는다.

CLI
  --state-dir DIR   이 액션의 state/ (필수)
  --budget-s SEC    ingest·alignment 에 줄 시간 예산(기본 20초)
  --dry-run         텔레그램 발송·last_digest 갱신 없이 본문만 출력
  --no-ingest       ingest/alignment 를 시도하지 않는다(검증용)
  --date YYYY-MM-DD 다이제스트 날짜 고정(검증용)

종료 코드
  0 다이제스트를 닫았다(발송했거나 보낼 새 사실이 없음)
  3 텔레그램 발송 실패 → 호출자(check.sh)가 AI 폴백(exit 0)을 연다
"""

import argparse
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
RESEARCH = Path(__file__).resolve().parent
WORKSPACE = RESEARCH.parent
P46 = RESEARCH / "p46_up_shadow_causality_and_models.py"
LIVE_STATS = (WORKSPACE / "scheduled-actions" / "📈-업비트-모의투자-분석"
              / "state" / "dashboard_stats.json")
RUN_GAP_NOTE_SEC = 30 * 60        # 회차 사이 30분 넘게 비면 실행 공백으로 본다
STALE_RUN_SEC = 20 * 60           # 마지막 회차가 20분 넘게 없으면 러너 정지
STALE_RECEIPT_SEC = 15 * 60       # 라이브 수집기 최근 봉이 15분 넘게 없으면 수신 공백

sys.path.insert(0, str(RESEARCH))
from telegram_reporter import Telegram, fnum  # noqa: E402  (같은 폴더의 직송 클래스)


def load_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path, data):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)


def pctl(values, q):
    if not values:
        return None
    vals = sorted(values)
    if len(vals) == 1:
        return vals[0]
    pos = (len(vals) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(vals) - 1)
    return vals[lo] + (vals[hi] - vals[lo]) * (pos - lo)


def run_stage(stage, state_dir, timeout_s):
    """p46 단계 실행. (ok, detail) — 실패해도 예외를 올리지 않는다."""
    if not P46.exists():
        return False, "러너 없음"
    cmd = [sys.executable, str(P46), "--stage", stage]
    if stage == "ingest":
        cmd += ["--state-dir", str(state_dir)]
    try:
        cp = subprocess.run(cmd, capture_output=True, text=True,
                            timeout=max(5, int(timeout_s)), cwd=str(WORKSPACE))
    except subprocess.TimeoutExpired:
        return False, "timeout"
    if cp.returncode != 0:
        tail = (cp.stderr or cp.stdout or "").strip().splitlines()
        return False, (tail[-1][:160] if tail else "rc=%s" % cp.returncode)
    return True, "ok"


def collect_facts(state_dir, now):
    """지난 24시간 state 사실만 읽는다(네트워크·research/ 쓰기 없음)."""
    sd = Path(state_dir)
    since = now - timedelta(hours=24)
    facts = {"runs": [], "rows": 0, "signals": 0, "lags": [], "last_run_age_s": None}

    try:
        for line in (sd / "runs.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            at = r.get("at")
            try:
                t = datetime.fromisoformat(str(at))
            except Exception:
                continue
            if t.tzinfo is None:
                t = t.replace(tzinfo=KST)
            if t >= since:
                facts["runs"].append(t)
    except OSError:
        pass

    last = load_json(sd / "last_run.json", {}) or {}
    try:
        t = datetime.fromisoformat(str(last.get("at")))
        if t.tzinfo is None:
            t = t.replace(tzinfo=KST)
        facts["last_run_age_s"] = int((now - t).total_seconds())
    except Exception:
        facts["last_run_age_s"] = None

    seen = set()
    try:
        for line in (sd / "live_signals.jsonl").read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            sig_ts = r.get("signal_written_at") or r.get("decision_at")
            try:
                if sig_ts is not None and int(sig_ts) < since.timestamp():
                    continue
            except Exception:
                pass
            facts["rows"] += 1
            key = (r.get("market"), r.get("bar_ts"))
            if key not in seen:
                seen.add(key)
                facts["signals"] += 1
            lag = r.get("decision_lag_s")
            if isinstance(lag, (int, float)):
                facts["lags"].append(float(lag))
    except OSError:
        pass

    return facts


def anomalies(state_dir, facts, now):
    out = []
    runs = sorted(facts["runs"])
    if runs:
        age = int((now - runs[-1]).total_seconds())
        if age > STALE_RUN_SEC:
            out.append("러너 %d분 무응답" % (age // 60))
        gap, start = 0, None
        for a, b in zip(runs, runs[1:]):
            d = int((b - a).total_seconds())
            if d > gap:
                gap, start = d, a
        if gap > RUN_GAP_NOTE_SEC:
            end = start + timedelta(seconds=gap)
            out.append("실행 공백 %d분(%s~%s)" % (gap // 60, start.strftime("%H:%M"),
                                              end.strftime("%H:%M")))
    else:
        out.append("24시간 측정 회차 없음")

    stats = load_json(LIVE_STATS, {}) or {}
    try:
        last_bar = datetime.fromisoformat(str(stats.get("last_candle_kst")))
        if last_bar.tzinfo is None:
            last_bar = last_bar.replace(tzinfo=KST)
        lag = int((now - last_bar).total_seconds())
        if lag > STALE_RECEIPT_SEC:
            out.append("수신 공백 %d분(수집기 최근 봉 %s)" % (lag // 60,
                                                     last_bar.strftime("%m-%d %H:%M")))
    except Exception:
        pass

    summary = load_json(Path(state_dir) / "p49_digest"
                        / ("summary_%s.json" % now.strftime("%Y-%m-%d")), {}) or {}
    if summary and not summary.get("digest_complete"):
        errs = summary.get("stage_errors") or []
        skipped = summary.get("skipped_stages") or []
        detail = ""
        if errs:
            detail = ": %s %s" % (errs[-1].get("stage"), str(errs[-1].get("error"))[:60])
        elif skipped:
            detail = ": 스킵 %s" % ",".join(skipped)
        out.append("다이제스트 체인 미완료" + detail)
    return out


def cumulative_alignment():
    """research/.p46_shadow/alignment.json (읽기 전용) — 누적 '종목별 최신봉' 지연.

    어제까지의 AI 다이제스트와 같은 지표(per_symbol)를 그대로 보여 준다.
    체크 샌드박스는 research/ 쓰기가 막혀 이 파일을 다시 계산할 수 없으므로,
    마지막 계산 시각을 함께 적는다.
    """
    d = load_json(RESEARCH / ".p46_shadow" / "alignment.json", {}) or {}
    ps = d.get("after_per_symbol") or {}
    if not ps:
        return None
    return {
        "generated_at": str(d.get("generated_at") or ""),
        "samples": ps.get("samples"),
        "cycles": ps.get("cycles_measured"),
        "median": ps.get("lag_median_s"),
        "p90": ps.get("lag_p90_s"),
        "le60": ps.get("pct_le_60"),
        "le120": ps.get("pct_le_120"),
        "le300": ps.get("pct_le_300"),
    }


def build_message(facts, notes, now, cumulative=None):
    lags = facts["lags"]
    med = pctl(lags, 0.5)
    p90 = pctl(lags, 0.9)

    def share(sec):
        if not lags:
            return None
        return 100.0 * sum(1 for x in lags if x <= sec) / len(lags)

    parts = ["[UP Shadow 다이제스트 · %s]" % now.strftime("%Y-%m-%d")]
    parts.append("회차 %d회(24h)" % len(facts["runs"]))
    parts.append("신호 %d건(행 %d)" % (facts["signals"], facts["rows"]))
    if med is not None:
        s60, s120, s300 = share(60), share(120), share(300)
        parts.append("결정지연 24h 중앙 %d초/p90 %d초(60·120·300초 이내 %d%%/%d%%/%d%%, 최소 %d초)"
                     % (round(med), round(p90), round(s60), round(s120), round(s300),
                        round(min(lags))))
    else:
        parts.append("결정지연 표본 없음")
    if cumulative and cumulative.get("median") is not None:
        stamp = str(cumulative.get("generated_at") or "")[5:16].replace("T", " ")
        parts.append("누적(종목별, %s 기준 %s건) 중앙 %d초/p90 %d초(%d%%/%d%%/%d%%)"
                     % (stamp, fnum(cumulative.get("samples")), round(cumulative["median"]),
                        round(cumulative.get("p90") or 0),
                        round(100 * (cumulative.get("le60") or 0)),
                        round(100 * (cumulative.get("le120") or 0)),
                        round(100 * (cumulative.get("le300") or 0))))
    parts.append("특이사항: " + (" · ".join(notes) if notes else "없음"))
    return "\n".join(parts[:1]) + "\n" + " · ".join(parts[1:])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--budget-s", type=float, default=20.0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--no-ingest", action="store_true")
    ap.add_argument("--date", default=None)
    args = ap.parse_args()

    sd = Path(args.state_dir)
    now = datetime.now(KST)
    if args.date:
        try:
            d = datetime.strptime(args.date, "%Y-%m-%d").replace(tzinfo=KST)
            now = d.replace(hour=now.hour, minute=now.minute, second=now.second)
        except ValueError:
            pass
    today = now.strftime("%Y-%m-%d")

    ingest = {"ingest": "skipped", "alignment": "skipped"}
    if not args.no_ingest:
        ok, detail = run_stage("ingest", sd, args.budget_s * 0.6)
        ingest["ingest"] = "ok" if ok else ("deferred:" + detail)
        if ok:
            ok2, detail2 = run_stage("alignment", sd, args.budget_s * 0.4)
            ingest["alignment"] = "ok" if ok2 else ("failed:" + detail2)

    facts = collect_facts(sd, now)
    notes = anomalies(sd, facts, now)
    if ingest["ingest"].startswith("deferred"):
        notes.append("연구 DB 적재 보류(체크 환경 쓰기 차단)")

    text = build_message(facts, notes, now, cumulative_alignment())
    result = {
        "date": today,
        "at": now.isoformat(timespec="seconds"),
        "runs_24h": len(facts["runs"]),
        "signals_24h": facts["signals"],
        "rows_24h": facts["rows"],
        "lag_median_s": pctl(facts["lags"], 0.5),
        "lag_p90_s": pctl(facts["lags"], 0.9),
        "anomalies": notes,
        "ingest": ingest,
        "message": text,
    }

    if args.no_ingest and args.dry_run:
        print(json.dumps(result, ensure_ascii=False, indent=1))
        return 0
    if args.dry_run:
        print(text)
        print(json.dumps(result["ingest"], ensure_ascii=False))
        return 0

    # 보낼 새 사실이 하나도 없으면 발송하지 않고 조용히 닫는다.
    if len(facts["runs"]) == 0 and facts["rows"] == 0:
        result["sent"] = False
        save_json(sd / "last_digest.json", result)
        _append_log(sd, result)
        print(text)
        return 0

    tg = Telegram()
    if not tg.ready:
        print("telegram_reporter: 설정 문제 — %s" % tg.reason, file=sys.stderr)
        return 3
    if not tg.send(text):
        print("telegram_reporter: 전송 실패(%s)" % tg.reason, file=sys.stderr)
        return 3

    result["sent"] = True
    save_json(sd / "last_digest.json", result)
    _append_log(sd, result)
    print(text)
    return 0


def _append_log(sd, result):
    try:
        with (Path(sd) / "digest_history.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({k: result[k] for k in
                                 ("date", "at", "runs_24h", "signals_24h", "rows_24h",
                                  "lag_median_s", "lag_p90_s", "sent")},
                                ensure_ascii=False) + "\n")
    except OSError:
        pass


if __name__ == "__main__":
    sys.exit(main())
