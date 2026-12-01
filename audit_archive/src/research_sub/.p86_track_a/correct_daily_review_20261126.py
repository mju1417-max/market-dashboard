#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""86차 P0-1 — 2026-11-26 04시 일일 보고의 **headline 정정본** 생성.

왜 재생성이 아니라 '정정'인가
  · 04:00 스냅숏(이벤트 183 + 별도 포트폴리오 1 = 184, 04:00 이후 확정 22, 확정시각 미확인 1)은
    파일 안에 이미 정확히 남아 있다.
  · 지금(07:xx) 생성기를 다시 돌리면 원장 보존 창·지연 확정 때문에 이벤트가 183→185,
    04시 이후 확정이 22→24 로 **달라진다**(실측). 그건 04:00 스냅숏이 아니다.
  · 따라서 스냅숏은 그대로 두고, 틀린 필드(headline 평균 = GEN3 단독)와 라벨('발송 시도')만
    같은 파일의 같은 원본으로 다시 계산해 바로잡는다. 생성기 자체는 다음 회차부터 고쳐졌다.
  · **텔레그램 재발송은 하지 않는다**(이 스크립트는 발송 코드를 부르지 않는다).

사용: python3 research/.p86_track_a/correct_daily_review_20261126.py [--force]
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
KST = timezone(timedelta(hours=9))
DAY = "20261126"
J = R / "evaluation_summaries" / ("daily_review_%s.json" % DAY)
M = R / "reports" / ("daily_review_%s.md" % DAY)
BACKUP = R / ".p86_track_a" / "backup"


def _load_generator():
    spec = importlib.util.spec_from_file_location("drg", R / "daily_report_generator.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _sha(p: Path) -> str:
    h = hashlib.sha256()
    h.update(p.read_bytes())
    return h.hexdigest()


def _kinds_for_window(mod, lo_ep, hi_ep):
    """창 안 텔레그램 메시지를 종류별로 센다.

    시장 5개 `telegram_delivery.jsonl` **+ 04시 보고 전용 원장(`.daily/auto_report_delivery.jsonl`)**.
    04시 보고는 시장 원장에 남지 않으므로 후자를 빼면 '04시 보고 0건'이 된다.
    """
    kinds, ids = {}, []
    logs = list(mod.DELIVERY_LOGS) + [R / ".daily" / "auto_report_delivery.jsonl"]
    for path in logs:
        if not path.exists():
            continue
        try:
            for line in path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                t = mod.ep(r.get("sent_at"))
                if t is None or not (lo_ep <= t < hi_ep):
                    continue
                k = mod.delivery_kind(r.get("tag"), r.get("refs"))
                kinds[k] = kinds.get(k, 0) + 1
                if r.get("message_id"):
                    ids.append(str(r["message_id"]))
        except OSError:
            continue
    return kinds, sorted(ids)


def main() -> int:
    force = "--force" in sys.argv
    mod = _load_generator()
    doc = json.loads(J.read_text(encoding="utf-8"))
    if (doc.get("meta") or {}).get("correction") and not force:
        print("already corrected (use --force)")
        return 0

    lo_ep = mod.ep(((doc.get("meta") or {}).get("window") or {}).get("from"))
    hi_ep = mod.ep(((doc.get("meta") or {}).get("window") or {}).get("to"))
    assert lo_ep and hi_ep, "meta.window 파싱 실패"

    before_head = json.loads(json.dumps(doc.get("headline") or {}))
    BACKUP.mkdir(parents=True, exist_ok=True)
    shutil.copy2(J, BACKUP / ("daily_review_%s.json.before_p86" % DAY))
    if M.exists():
        shutil.copy2(M, BACKUP / ("daily_review_%s.md.before_p86" % DAY))
    sha_before = {"json": _sha(J), "md": (_sha(M) if M.exists() else None)}

    # 1) headline — 같은 파일의 같은 스냅숏으로 전체 평균을 다시 계산
    head = mod.up_headline(doc.get("markets") or {}, doc.get("delivery") or {}, lo_ep, hi_ep)
    head["correction"] = {
        "at_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "by": "86차 트랙A P0-1 정정 스크립트",
        "why": ("headline.up_confirmed_mean_pnl 이 GEN3 단독 평균이었고, rec_ids_proven_sent 가 "
                "전체 원장 연결(창 밖 포함) 건수였다 — 같은 표 안의 분모 불일치"),
        "before": {
            "up_confirmed_mean_pnl": before_head.get("up_confirmed_mean_pnl"),
            "rec_ids_proven_sent": before_head.get("rec_ids_proven_sent"),
            "note": "headline 만 틀렸고 본문 1절·(7)의 수치는 처음부터 전체 합계(-29.386 / -0.1825)였다",
        },
        "after": {
            "up_confirmed_mean_pnl": head.get("up_confirmed_mean_pnl"),
            "rec_ids_proven_sent": head.get("rec_ids_proven_sent"),
            "rec_ids_linked_ledger_total": head.get("rec_ids_linked_ledger_total"),
        },
        "snapshot_preserved": ("04:00 스냅숏은 그대로 — 이벤트 %s(전략) + 별도 포트폴리오 %s = %s, "
                                "04:00 이후 확정 %s, 포트폴리오 확정시각 미확인 %s"
                                % (head["up_event_in_window"], head["up_portfolio_event_in_window"],
                                   head["up_event_with_portfolio"], head["up_confirmed_after_cutoff"],
                                   head["up_portfolio_confirm_unknown"])),
        "no_regeneration": ("지금 생성기를 재실행하면 원장 지연 확정으로 이벤트 183→185, "
                            "04시 이후 확정 22→24 가 되어 04:00 스냅숏이 훼손된다(실측)."),
        "telegram_resent": False,
    }
    doc["headline"] = head

    # 2) pnl 블록 평균을 같은 분모로(소수 6자리) + 종류별 발송 집계
    pnl = ((doc.get("markets") or {}).get("UP") or {}).get("pnl") or {}
    if pnl.get("n_confirmed") and pnl.get("sum_confirmed") is not None:
        pnl["mean_confirmed"] = round(pnl["sum_confirmed"] / pnl["n_confirmed"], 6)
        pnl["mean_confirmed_basis"] = "sum_confirmed / n_confirmed (GEN3+ZVOL, 소수 6자리)"
    kinds, mids = _kinds_for_window(mod, lo_ep, hi_ep)
    dlv = doc.get("delivery") or {}
    dlv["messages_by_kind"] = kinds
    dlv["live_recommendation_in_window"] = kinds.get("live_recommendation", 0)
    dlv["checkup_in_window"] = kinds.get("checkup", 0)
    dlv["mock_flash_in_window"] = kinds.get("mock_flash", 0)
    dlv["periodic_report_in_window"] = kinds.get("periodic_report", 0)
    dlv["daily_report_0400_in_window"] = kinds.get("daily_report_0400", 0)
    dlv["kind_rule"] = ("tag 말머리 분류: [04시 종합 보고]=04시 보고 · 점검=점검 · "
                        "속보/체결/청산=모의 속보 · 정기=정기 보고 · 실전/추천=실전 추천 · 그 외=기타")
    doc["delivery"] = dlv

    # 3) meta — '발송 시도' 라벨을 실제 서버 접수 증거로 교체
    meta = doc["meta"]
    marker_p = R / ".daily" / ("auto_report_sent_%s.json" % DAY)
    marker = json.loads(marker_p.read_text(encoding="utf-8")) if marker_p.exists() else {}
    api_row = None
    ledger = R / ".daily" / "auto_report_delivery.jsonl"
    tag = "[04시 종합 보고 · %s]" % str(meta.get("cutoff_kst"))[:10]
    if ledger.exists():
        for line in ledger.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            if tag in str(r.get("tag") or ""):
                api_row = r
    meta["telegram_label_before"] = meta.get("telegram")
    meta["telegram"] = "발송 완료" if (api_row or {}).get("ok") else "발송 결과 미확인"
    meta["telegram_result"] = {
        "stages": {"server_accepted": bool((api_row or {}).get("ok")),
                   "terminal_received": "미측정", "user_read": "미측정"},
        "message_id": (api_row or {}).get("message_id") or marker.get("message_id"),
        "http_status": (api_row or {}).get("http_status"),
        "accepted_at": (api_row or {}).get("sent_at") or marker.get("sent_at"),
        "mock": bool(marker.get("mock")),
        "dup_guard_marker": str(marker_p.relative_to(WS)),
        "delivery_ledger": str(ledger.relative_to(WS)),
        "scheduled_run": "scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/runs/20261125T190053Z",
        "resent": False,
        "note": ("'발송 시도'는 생성 시점의 사전 표기다. Telegram API 응답 원장에 ok/HTTP 200/"
                 "message_id 가 있어 서버 접수는 확인됐다. 이 정정으로 다시 보내지 않았다."),
    }
    meta["correction"] = {
        "at_kst": head["correction"]["at_kst"],
        "script": "research/.p86_track_a/correct_daily_review_20261126.py",
        "generator_snapshot_sha16": meta.get("generator_sha256_16"),
        "generator_fixed_sha16": mod.sha16(R / "daily_report_generator.py"),
        "scope": "headline · meta.telegram · delivery 종류별 집계 · pnl.mean_confirmed 소수 6자리",
        "files_before_sha256": sha_before,
        "telegram_resent": False,
    }
    J.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")

    # 4) md — 본문 수치는 그대로, 정정 이력만 덧붙인다
    md = M.read_text(encoding="utf-8")
    marker_line = "> - 경계: 운영 코드·예약·동결 전략·실거래 **수정 0**, 텔레그램 **미발송(기본)**"
    note = ("\n> - **정정 이력(2026-11-26 %s KST · 86차 P0-1)**: `headline.up_confirmed_mean_pnl` 이 "
            "GEN3 단독(-0.3605)이었던 것을 **전체 확정 161건 평균 -0.182522**로 바로잡았고, "
            "GEN3 151건(-54.434%%p)·ZVOL 10건(+25.048%%p)을 `up_confirmed_by_track` 으로 분리했습니다. "
            "본문 1절·(7)의 수치는 처음부터 전체 합계(-29.386%%p / -0.1825%%p·건)라 **변경 없음**. "
            "이벤트는 전략 183건 + 별도 포트폴리오 1건 = 184건, 04:00 이후 확정 22건 + 포트폴리오 확정시각 미확인 1건. "
            "`rec_ids_proven_sent` 는 **창 내 10건**, 전체 원장 연결은 17건(`rec_ids_linked_ledger_total`). "
            "텔레그램은 **재발송하지 않았습니다**(기존 message_id=897)."
            % datetime.now(KST).strftime("%H:%M"))
    if "정정 이력(2026-11-26" not in md and marker_line in md:
        md = md.replace(marker_line, marker_line + note, 1)
        M.write_text(md, encoding="utf-8")

    print(json.dumps({
        "json": str(J.relative_to(WS)), "md": str(M.relative_to(WS)),
        "sha_before": sha_before,
        "up_confirmed_n": head["up_confirmed_n"],
        "up_confirmed_mean_pnl": head["up_confirmed_mean_pnl"],
        "by_track": {k: (v["confirmed_n"], v["confirmed_sum_pnl"])
                     for k, v in head["up_confirmed_by_track"].items()},
        "messages_by_kind": kinds,
        "telegram": meta["telegram"], "message_id": meta["telegram_result"]["message_id"],
        "sent": False,
    }, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
