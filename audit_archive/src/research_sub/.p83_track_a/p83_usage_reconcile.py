#!/usr/bin/env python3
"""제83차 트랙A 3-2 — 사용량 대조(277·278·306) + Python/AI/핸드오프 분해.

방법
  · 회차 = 예약 액션의 `state/check_heartbeat.log` 1행(초 단위 시각 포함) = 고유 실행 키
    (액션, 시각). 같은 (액션,시각) 중복행은 1회로 센다.
  · 동일 시작(04:00 KST)·종료 시각으로 다시 세고, 끝 시각을 바꿔 277·278·306 이 각각
    **언제 도달한 누적값**인지 찾는다.
  · AI 가 열린 예약 실행은 `runs/<UTC타임스탬프>/` 폴더로만 센다(0원 회차와 구분).
"""
import re, glob, json, os
from datetime import datetime, timezone, timedelta
from collections import Counter

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p83_track_a"
DAY = "2026-11-24"
START = f"{DAY} 04:00:00"

CORE = ["🇺🇸-미국주식-패턴-분석", "🇰🇷-한국주식-패턴-분석", "📈-업비트-모의투자-분석",
        "📊-업비트-전진검증-채점", "🔬-up-shadow-수신정렬-연구", "🔬-자가발전-패턴-연구",
        "🏛️-우체국금융개발원-이전-감시"]
EXTRA = ["🇰🇷-한국장-일간-재탐색", "🔬-up-시간대-shadow-전진", "🔬-p78-shadow-전진",
         "🔬-p1-p2-독립-shadow-전진"]


def load():
    files = {}
    for f in glob.glob(f"{ROOT}/scheduled-actions/*/state/check_heartbeat.log"):
        act = f.split("/scheduled-actions/")[1].split("/")[0]
        rows = []
        for ln in open(f, encoding="utf-8"):
            m = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) KST\t(\S+)", ln)
            if m:
                rows.append({"at": m.group(1), "status": m.group(2)})
        files[act] = rows
    return files


def main():
    files = load()
    res = {"kind": "p83_usage_reconcile", "generated_at": datetime.now(KST).isoformat()}
    res["method"] = {
        "회차 정의": "check_heartbeat.log 의 (액션, 시각) 고유쌍 1개 = 조용한 Python 회차 1회(0원)",
        "시작": f"{START} KST (04:00 일일 초기화 가정과 일치)",
        "중복 처리": "같은 (액션,시각) 행은 1회로 센다",
        "한계": "하트비트를 남기지 않는 회차(수동 실행·즉시 실패)는 셀 수 없다",
    }
    # 1) 시각 구간별 누적
    cutoffs = ["07:39", "07:40", "07:43", "07:44", "07:50", "08:05", "08:06", "08:10",
               "09:00", "10:00", "11:00", "12:00", "13:00", "14:00"]
    per_act = {}
    allts = []
    for a in CORE:
        ts = sorted({r["at"] for r in files.get(a, []) if r["at"] >= START})
        per_act[a] = ts
        allts += ts
    allts.sort()
    res["per_action_today_total"] = {a: len(t) for a, t in per_act.items()}
    res["cumulative_at"] = {c: sum(1 for t in allts if t <= f"{DAY} {c}:59") for c in cutoffs}

    # 2) 277·278·306 이 "같은 계수의 다른 시각"임을 실증
    def first_reach(n):
        return allts[n - 1] if len(allts) >= n else None
    res["reconciliation"] = {
        "counter": "7개 액션(US·KR·UP모의·채점·UP Shadow·자가발전·POSID) 04:00 이후 누적 회차",
        "277_at": first_reach(277), "278_at": first_reach(278), "306_at": first_reach(306),
        "seconds_277_to_278": (datetime.strptime(first_reach(278), "%Y-%m-%d %H:%M:%S")
                               - datetime.strptime(first_reach(277), "%Y-%m-%d %H:%M:%S")).total_seconds(),
        "minutes_278_to_306": round((datetime.strptime(first_reach(306), "%Y-%m-%d %H:%M:%S")
                                     - datetime.strptime(first_reach(278), "%Y-%m-%d %H:%M:%S")).total_seconds() / 60, 2),
        "conclusion": ("277·278·306 은 서로 다른 집계 기준이 아니라 **같은 누적 계수의 서로 다른 조회 시각**이다. "
                       "277→278 은 52초 차이(회차 1개), 278→306 은 22분 차이(회차 28개). "
                       "따라서 '회차 수가 서로 다르다'는 불일치는 기준 시각 미기재에서 생긴 것이다."),
    }
    # 3) 액션별 07:43 시점 분해 (p82 보고의 44·47·10·44·44·44·44 와 대조)
    res["per_action_at_0743"] = {a: sum(1 for t in per_act[a] if t <= f"{DAY} 07:43:11") for a in per_act}
    res["p82_reported_breakdown"] = {"US": 44, "채점": 47, "자가발전": 10, "KR": 44,
                                     "모의투자": 44, "UP Shadow": 44, "POSID": 44, "합": 277,
                                     "source": "research/reports/gpt_82nd_track_b_20261124.md §7-2"}
    # 4) 기타 액션(최근 추가분)
    res["extra_actions"] = {a: len([r for r in files.get(a, []) if r["at"] >= START]) for a in EXTRA}

    # 5) AI 가 연 실행(AI 사용량 발생) — runs 폴더
    runs = []
    for d in glob.glob(f"{ROOT}/scheduled-actions/*/runs/*/"):
        stamp = d.rstrip("/").split("/")[-1]
        if stamp.startswith(DAY.replace("-", "")):
            runs.append({"action": d.split("/scheduled-actions/")[1].split("/")[0], "utc": stamp})
    res["ai_opened_runs_today"] = {"count": len(runs), "items": runs}

    # 6) 핸드오프(AI 작업)
    hs = []
    for d in glob.glob(f"{ROOT}/handoffs/*/"):
        p = os.path.join(d, "plan.md")
        if not os.path.exists(p):
            continue
        mt = datetime.fromtimestamp(os.path.getmtime(p), KST)
        if mt.strftime("%Y-%m-%d") == DAY:
            hs.append({"task": os.path.basename(d.rstrip("/")), "plan_mtime": mt.isoformat(timespec="seconds")})
    res["handoffs_today"] = {"count": len(hs), "items": sorted(hs, key=lambda x: x["plan_mtime"])}

    # 7) 04시 보고 산출물
    rep = f"{ROOT}/research/reports/daily_review_20261124.md"
    res["daily_0400_report"] = {
        "path": rep, "exists": os.path.exists(rep),
        "mtime_kst": datetime.fromtimestamp(os.path.getmtime(rep), KST).isoformat(timespec="seconds") if os.path.exists(rep) else None,
    }
    # 8) 계정 화면 집계
    res["account_screen"] = {
        "available": False,
        "note": "플랫폼이 작업별 차감량을 노출하지 않는다 → **미확인**. 계정 화면 잔여율은 사용자 확인값(82차 50%)이고 "
                "04:00 KST 초기화는 규칙으로만 확인된다. 앱 내 사용량 화면 갱신 시각은 API로 읽을 수 없다(미확인).",
    }
    res["known"] = {
        "python_check_runs_cost": "0원(모델 호출 없음)",
        "ai_cost_source": "백그라운드 핸드오프·AI가 열린 예약 실행에서만 발생(추정, 차감량 미제공)",
        "cap_behaviour": "한도 100% 소진 시 무과금 check.sh 도 멈춘다(82차 11-19 실측)",
    }
    p = f"{OUT}/usage_reconcile_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:5000])
    print("WROTE", p)


if __name__ == "__main__":
    main()
