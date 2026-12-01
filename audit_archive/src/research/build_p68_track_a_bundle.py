#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p68_track_a_bundle.py — 제68차 트랙A 백데이터(gpt_68th_track_a_20261123.json) 생성.

원자료 4개(sqlite/gen3/selfdev/ops) + 회귀검증 + 산출물 매니페스트 + 핵심 결론을 한 파일로 묶는다.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
W = R / ".p68_track_a"
OUT = R / "evaluation_summaries" / "gpt_68th_track_a_20261123.json"
KST = timezone(timedelta(hours=9))


def load(p):
    p = Path(p)
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    sql = load(W / "sqlite_results.json")
    g3 = load(W / "gen3_results.json")
    sd = load(W / "selfdev_results.json")
    ops = load(W / "ops_results.json")
    ver = load(R / "test_results" / "verify_p68_track_a_20261123.json")
    w = sql.get("wal_race", {})
    fx = w.get("fixed", {})
    ahead = fx.get("ahead_s") if "ahead_s" in fx else fx.get("lag_s")
    md = g3.get("midnight", {})
    ms = md.get("methods", {})
    iso_ = sd.get("isolated", {})
    post = iso_.get("post", {})
    hc = ops.get("healthcheck", {})
    bundle = dict(
        meta=dict(task="제68차 트랙A", date="2026-11-23",
                  run_at=datetime.now(KST).isoformat(timespec="seconds"),
                  scope=["Ⅱ-P0-1 SQLite", "Ⅱ-P0-2 GEN3 승인", "Ⅱ-P0-3 자정 공백", "Ⅲ-P0-D UP prod",
                         "Ⅶ-P1-D 운영 감시"],
                  boundaries=("운영 수집기·동결전략(WATCH_P61_FROZEN)·D70c·예산·모의투자·실거래·운영 원장 DB·"
                              "운영 forward_tracker.py·운영 check.sh/action.md 무변경. 쓰기는 research/.p68_track_a/ 만. "
                              "자동주문·유료·예약등록·예약변경·GitHub push·원본삭제 없음."),
                  verification=dict(path="research/test_results/verify_p68_track_a_20261123.json",
                                    pass_=ver.get("pass_"), fail=ver.get("fail"), total=ver.get("total"),
                                    verdict=ver.get("verdict"), criteria=ver.get("criteria"))),
        p0_1_sqlite=dict(
            patch=dict(path=sql.get("build", {}).get("patch"),
                       sha256=sql.get("build", {}).get("patch_sha256"),
                       bytes=sql.get("build", {}).get("patch_bytes"),
                       hunks=sql.get("build", {}).get("hunks"),
                       added=sql.get("build", {}).get("added"),
                       removed=sql.get("build", {}).get("removed"),
                       fixed_file=sql.get("build", {}).get("fixed"),
                       fixed_sha256=sql.get("build", {}).get("fixed_sha256"),
                       immutable_left=sql.get("build", {}).get("immutable_left"),
                       py_compile_rc=sql.get("build", {}).get("py_compile_rc")),
            rollback=sql.get("rollback"),
            fi1_wal_race=dict(writer=dict(minutes=w.get("writer_minutes"), rows=w.get("writer_rows")),
                              mode_ro=w.get("mode_ro"), immutable=w.get("immutable"),
                              fixed=dict(errors=fx.get("errors"), modes=fx.get("modes"), ahead_s=ahead,
                                         sec=fx.get("sec")),
                              verdict=w.get("verdict")),
            fi2_source_vs_replica=sql.get("source_vs_replica"),
            fi3_route_latency=sql.get("route_latency"),
            fi4_fail_closed=sql.get("fail_closed"),
            fi5_invariance=sql.get("invariance"),
            fi6_interrupt=sql.get("interrupt"),
            elapsed_s=sql.get("elapsed_s")),
        p0_2_gen3=dict(forward_tracker=g3.get("approval", {}).get("forward_tracker"),
                       patch=g3.get("approval", {}).get("patch"),
                       apply_test=g3.get("approval", {}).get("apply_test"),
                       commands=g3.get("approval", {}).get("commands"),
                       rollback_triggers=g3.get("approval", {}).get("rollback_triggers"),
                       post_apply_metrics=g3.get("approval", {}).get("post_apply_metrics"),
                       live=g3.get("live")),
        p0_3_midnight=dict(parity=md.get("parity"), days=md.get("days"), samples=md.get("samples"),
                           seed_none_rows=md.get("seed_none_rows"),
                           seed_boundary=md.get("seed_boundary"),
                           methods={k: dict(summary=v.get("summary"),
                                            excluded_symbol_evals=v.get("excluded_symbol_evals"),
                                            sample_signals=(v.get("sample_signals") or [])[:5])
                                    for k, v in ms.items()},
                           distortion=md.get("distortion")),
        p0_d_selfdev=dict(trace=sd.get("trace"), patch=sd.get("patch"),
                          isolated=dict(iso_ledger=iso_.get("iso_ledger"), pre=iso_.get("pre"),
                                        steps=iso_.get("steps_summary"), post=post,
                                        nine_steps_completed=iso_.get("nine_steps_completed"),
                                        missing_steps=iso_.get("missing_steps"))),
        p1_d_ops=dict(window=ops.get("window"), actions=ops.get("actions"),
                      stall=ops.get("stall_scan"), stall_window_gaps=ops.get("stall_window_gaps"),
                      gaps_22h=ops.get("gaps_22h"),
                      collector_gap=ops.get("collector_gap"), gen3=ops.get("gen3"),
                      replica=ops.get("replica"), selfdev=ops.get("selfdev"),
                      healthcheck=dict(rc=hc.get("rc"), counts=hc.get("counts"), verdict=hc.get("verdict"),
                                       elapsed_s=hc.get("elapsed_s"),
                                       items=[i for i in (hc.get("items") or []) if i.get("status") != "PASS"]),
                      independent_check=ops.get("independent_check")),
        conclusions=[
            "P0-1: immutable=1 폴백을 제거한 수정안을 만들고 patch/롤백/회귀를 실측했다. 실운영 크기 WAL DB 에서 "
            "immutable=1 은 8회 중 5회 malformed·최대 604봉 누락, mode=ro·수정안은 0 오류·0 누락. "
            "수정안은 판단봉이 없는 소스를 거부하고 tick 을 data_unavailable 로 차단한다(fail-closed). "
            "회귀 35/35 동일, 강제회차 tick 신호·거부·회차 동일, 3회 SIGKILL 후 무결성 ok.",
            "P0-1 부수: safe_ro.open_ro 의 backup() 스냅숏은 활성 writer 아래 307MB 에서 60~71초 걸린다(재시작). "
            "pages=256 진행콜백 + 15초 상한으로 바꾸면 5.5초에 끝나고 상한 초과 시 중단된다 — 그대로 적용했다.",
            "P0-1 관측: 복제본 manifest 의 watermark.max_ts 는 UTC 표기이고 generated_at 은 KST 다. 종목별로는 "
            "2~164종목이 뒤처질 수 있어(최대 62분) '발행시각'만으로 신선도를 판단하면 안 된다.",
            "P0-2: forward_tracker.py 해시는 67차 기록과 동일(7644cecb…), 패치 적용·롤백 2경로 재검증 완료. "
            "적용 후 7지표 체크리스트와 롤백 트리거를 패키지로 정리했다. 라이브 GEN3 는 지금도 day_seed.ok=false 로 "
            "탐지를 생략하는 회차가 있다(09:25 universe 0).",
            "P0-3: '00:15~01:25 70분 전면 무탐지'는 재현되지 않는다. 현행 GEN3 는 01:00 부터 신호를 낸다"
            "(라이브 last_signal_ts 01:0x 19건, 4일 시뮬 01:00-01:25 517건). 구조적 제약은 정의의 60분 최소 관측"
            "(00:00-01:00)이고, 시드 창(since=now-85분)은 01:25에 유효해지지만 그 전에는 슬라이스가 당일 전체를 "
            "덮으므로 시드가 필요 없다. C(전일 초기화+교차일)로 00:00-01:00을 열면 신호가 1,336건 늘지만 "
            "평균 -0.77%/건(승률 30%)으로 손실이다.",
            "P0-D: UP prod 누락은 prod_markets 기본값(KR·US)과 GLOBAL 상태 부재 때문이다. UP prod 단계는 "
            "11-20 22:51 이후 0회. 격리 원장 사본에서 prod_markets=[UP,KR,US] 로 바꾸고 rotate(272 격자)→sync→"
            "scan(8회)→settle→evaluate→rotate 를 실제 실행해 prospective 2건·라벨 2건까지 완주했다.",
            "P1-D 감시: 02:28~04:02에 8개 액션이 동시에 멈췄다(개별 89.7~91.9분, 자가발전 119.7분). "
            "보수 기준(자기 주기 2.5배)으로도 02:50~03:45 60분간 7개 액션이 침묵. 원인은 추정(플랫폼 한도).",
            "P1-D 백필·복제본: UP 1분봉은 정지 90분이 전부 채워져 있고, KR·US는 그 시간대 정규장 밖이다. "
            "복제본 sync는 오늘 ok 89→92·no-json 4·skip 3이고 경보가 없다(08:51→09:17 manifest 26분 정지).",
            "P1-D healthcheck: 54판정 PASS 43·WARN 3·DEGRADED 4·INFO 4(rc=2). DEGRADED는 HC03·HC04(GEN3), "
            "HC09(UP prod 58.7시간), HC12(수집기 check 실패 1회).",
            "P1-D: 02:35~03:55 85분간 8개 액션이 동시에 침묵(플랫폼 전체 정지 추정, 내부 카운터 접근 불가). "
            "UP 1분봉은 그 90분이 전부 채워져 있다(백필됨). KR/US 는 그 시간대 정규장 밖이다. 복제본 sync 는 "
            "오늘 ok 89·no-json 4·skip 2 이고 경보가 없다. 자가발전은 UP 12시간 21회 중 budget_stop 9회·"
            "completed 1회·passed 0.",
        ],
        open_items=[
            "운영 적용 승인 대기: ① GEN3 패치 ② p55 읽기경로 수정 ③ prod_markets 상태 1행(또는 코드 패치) "
            "④ 🛡️ 정지 감시 등록/외부 신선도 감시",
            "P0-1 수정안의 실운영 검증은 미실시(승인 전). 제안: p1-p2 check.sh 가 쓰는 파일만 교체하고 1회차 "
            "db_read_health·blocking_reason 을 확인 후 되돌리는 절차.",
            "UP prod 를 켜면 KR·US prod 순환이 5단계×3시장=15회×30분=7.5시간 주기로 느려진다 — 단계 수 조정 필요.",
            "건전성 54판정 중 DEGRADED 4: HC03/HC04(GEN3), HC09(UP prod), HC12(수집기 check 실패 1회).",
        ],
        artifacts=[],
    )
    for rel in ("research/reports/gpt_68th_track_a_20261123.md",
                "research/test_results/verify_p68_track_a_20261123.json",
                "research/.p68_track_a/p55_runner_fixed.py",
                "research/.p68_track_a/p55_sqlite_safe_ro.patch",
                "research/.p68_track_a/production_connected_up_prod.py",
                "research/.p68_track_a/production_connected_up_prod.patch",
                "research/p68_track_a_sqlite.py", "research/p68_track_a_gen3.py",
                "research/p68_track_a_selfdev.py", "research/p68_track_a_ops.py",
                "research/verify_p68_track_a_20261123.py",
                "research/.p68_track_a/sqlite_results.json", "research/.p68_track_a/gen3_results.json",
                "research/.p68_track_a/selfdev_results.json", "research/.p68_track_a/ops_results.json",
                "research/.p68_track_a/healthcheck.json"):
        p = WS / rel
        if p.exists():
            bundle["artifacts"].append(dict(path=rel, bytes=p.stat().st_size, sha256=sha256(p)))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(bundle, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("wrote", OUT, OUT.stat().st_size, "bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
