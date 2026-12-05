#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""04시 종합 보고 **직접 발송** 경로 — 원장 기록 + 멱등 가드 (격리 후보, 신규 파일).

2026-12-05 04:14 처럼 생성기 `--send` 가 타임아웃된 뒤 사람/AI 가 직접 보내는 경로는
지금까지 코드가 없었다. 그 결과
  · API 응답 원장(`auto_report_delivery.jsonl`)에 행이 없고,
  · 남는 마커가 생성기 형식과 달라(`date:"2026-12-05"`) 중복 가드가 걸리지 않았다.

이 스크립트는 그 경로를 **코드로 고정**한다. 발송 정책·문구·주기는 바꾸지 않는다.
  · 같은 본문이 이미 서버 접수됐으면 보내지 않는다(마커 + 원장 + 본문해시).
  · 보낸 뒤에는 Telegram 원장에 `ok/status/message_id/date/body_sha` 를 남긴다.
  · 마커는 생성기와 같은 형식(`date:"YYYYMMDD"`, `cutoff:"YYYY-MM-DD HH:MM"`)으로 원자 기록.
  · **타임아웃(나갔는지 모름)이면 재전송하지 않는다** — `uncertain` 마커를 남기고 사람 확인.

사용
  python3 research/tg_direct_send.py --md research/reports/daily_auto_preview_20261205.md \
      --cutoff "2026-12-05 04:00" --dry-run          # 본문만 확인
  python3 research/tg_direct_send.py --md … --cutoff …  # 실제 발송(운영)
  TG_MOCK_DIR=/tmp/mock python3 …                        # 네트워크 0, 모의 원장
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(HERE))

import tg_marker_guard as MG  # noqa: E402

WS = HERE.parent
ABSORB = HERE / ".daily"


def _reporter_path() -> Path:
    """운영(`research/telegram_reporter.py`) → 없으면 격리 후보(`out/telegram_reporter_candidate.py`)."""
    env = os.environ.get("TG_REPORTER_PATH")
    cands = [Path(env)] if env else []
    for base in [HERE, *HERE.parents]:
        cands += [base / "telegram_reporter.py", base / "out" / "telegram_reporter_candidate.py"]
    for p in cands:
        if p and p.exists():
            return p
    raise FileNotFoundError("telegram_reporter.py")


def _reporter():
    spec = importlib.util.spec_from_file_location("tg_live", _reporter_path())
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def md_to_tg_html(text: str) -> str:
    """생성기(`daily_report_generator.md_to_tg_html`)와 같은 규칙 — 인용부호 제거,
    `& < >` 이스케이프, `**굵게**`만 `<b>`, 백틱 제거."""
    body = re.sub(r"^>\s?", "", str(text), flags=re.M)
    body = body.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    body = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", body, flags=re.S)
    return body.replace("`", "")


def build_text(md_path, cutoff, *, max_lines=46, max_chars=3500) -> str:
    md = md_path.read_text(encoding="utf-8")
    lines = []
    for ln in md.splitlines()[:max_lines]:
        cand = "\n".join(lines + [ln])
        if len(md_to_tg_html(cand)) > max_chars:
            break
        lines.append(ln)
    head = "\n".join(lines)
    try:
        rel = str(md_path.resolve().relative_to(WS))
    except ValueError:
        rel = str(md_path)
    return head + ("\n\n📎 전체 보고서: `%s`\n<i>04시 자동 종합 보고 · %s · AI 사용량 0</i>"
                   % (rel, cutoff.strftime("%Y-%m-%d")))


def send_direct(md_path, cutoff, *, mode="direct_send_after_gen_timeout", absorb_dir=None,
                force=False, dry_run=False, tag=None) -> dict:
    md_path = Path(md_path)
    absorb = Path(absorb_dir) if absorb_dir else ABSORB
    absorb.mkdir(parents=True, exist_ok=True)
    cutoff_dt = (cutoff if isinstance(cutoff, datetime)
                 else datetime.fromisoformat(str(cutoff).replace("T", " ")[:16]))
    if cutoff_dt.tzinfo is None:
        cutoff_dt = cutoff_dt.replace(tzinfo=KST)
    cutoff_dt = cutoff_dt.astimezone(KST)
    today = cutoff_dt.strftime("%Y%m%d")
    marker_path = absorb / ("auto_report_sent_%s.json" % today)
    ledger_path = absorb / "auto_report_delivery.jsonl"

    tr = _reporter()
    text = build_text(md_path, cutoff_dt)
    body = (tag or "[04시 종합 보고 · %s]" % cutoff_dt.strftime("%Y-%m-%d")) + "\n" + md_to_tg_html(text)
    stable = "\n".join(l for l in body.splitlines() if "생성 시각" not in l and "상태 배지" not in l)
    stable_sha = MG.body_sha16(stable)          # 마커(생성기와 같은 의미)
    delivery_sha = MG.body_sha16(body)          # 원장 text_sha256 과 같은 도메인(실제 전송 본문)
    payload = {"cutoff": cutoff_dt.strftime("%Y-%m-%d %H:%M"), "today": today,
               "body_sha16": stable_sha, "delivery_sha16": delivery_sha,
               "ledger": str(ledger_path), "marker": str(marker_path),
               "mode": mode, "text_len": len(body)}
    if dry_run:
        payload.update(sent=False, reason="dry-run", text=body)
        return payload

    prev = {}
    if marker_path.exists():
        try:
            prev = json.loads(marker_path.read_text(encoding="utf-8"))
        except Exception:
            prev = {}
    dup, why, ev = MG.is_duplicate(prev, ledger_path, today=today,
                                   cutoff=payload["cutoff"], text_sha16=delivery_sha)
    if dup and not force:
        payload.update(sent=False, duplicate=True, reason=why,
                       message_id=(ev or {}).get("message_id"))
        return payload

    tg = tr.Telegram(ledger_path=ledger_path)
    ok = bool(tg.send(body))
    last = tg.last or {}
    if ok and last.get("mock"):
        # 시험(TG_MOCK_DIR)일 때만: 모의 발송도 운영 원장과 **같은 모양**으로 한 줄 남긴다.
        #   (실제 Telegram 클래스는 모의 발송을 운영 원장에 쓰지 않는다 — 그 규칙은 그대로다.)
        MG.atomic_append_jsonl(ledger_path, {
            "sent_at": last.get("sent_at"), "date": today, "batch_id": None,
            "api": "sendMessage", "ok": True, "http_status": "MOCK",
            "message_id": last.get("message_id"), "chat_tail": "MOCK",
            "text_sha256": MG.body_sha16(body), "text_len": len(body),
            "tag": body.splitlines()[0][:60] if body else None, "refs": None,
            "stages": {"server_accepted": True, "terminal_received": "unmeasured",
                       "user_read": "unmeasured"},
            "error": None, "mock": True})
    if ok:
        MG.atomic_write_json(marker_path, MG.marker_payload(
            today=today, cutoff=payload["cutoff"],
            sent_at=datetime.now(KST).isoformat(timespec="seconds"),
            text_sha16=stable_sha, message_id=last.get("message_id"),
            mock=bool(last.get("mock")), mode=mode,
            extra={"cutoff_kst": payload["cutoff"], "delivery_sha16": delivery_sha}))
        payload.update(sent=True, reason="sent", message_id=last.get("message_id"),
                       mock=bool(last.get("mock")), http_status=last.get("http_status"))
        return payload

    # 실패 — '나갔는지 모름'(timeout/socket)이면 재전송 금지, uncertain 마커만 남긴다.
    reason = str(getattr(tg, "reason", "") or "")
    unknown = any(k in reason.lower() for k in ("timeout", "timed out", "socket", "connection reset"))
    MG.atomic_write_json(marker_path, MG.marker_payload(
        today=today, cutoff=payload["cutoff"],
        sent_at=datetime.now(KST).isoformat(timespec="seconds"),
        text_sha16=stable_sha, message_id=None, mock=False, mode=mode,
        extra={"cutoff_kst": payload["cutoff"], "delivery_sha16": delivery_sha,
               "state": "uncertain" if unknown else "failed",
               "error": reason[:200], "resent": False}))
    payload.update(sent=False, reason=("uncertain(재전송 금지)" if unknown else "failed:%s" % reason[:120]),
                   message_id=None, uncertain=unknown)
    return payload


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--md", required=True)
    ap.add_argument("--cutoff", required=True, help='"YYYY-MM-DD HH:MM"')
    ap.add_argument("--mode", default="direct_send_after_gen_timeout")
    ap.add_argument("--absorb-dir", default=None)
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    out = send_direct(a.md, a.cutoff, mode=a.mode, absorb_dir=a.absorb_dir,
                      force=a.force, dry_run=a.dry_run)
    text = out.pop("text", None)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    if text:
        print("---- TEXT ----")
        print(text)
    if out.get("sent") or out.get("duplicate"):
        return 0
    return 3


if __name__ == "__main__":
    sys.exit(main())
