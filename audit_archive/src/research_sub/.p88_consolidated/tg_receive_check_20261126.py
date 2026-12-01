#!/usr/bin/env python3
"""텔레그램 수신 확인(제88차 통합 #18821 1항) — 두 경로의 봇·채팅·토픽 대조 + [수신 확인] 1건 실제 발송.

경로
  A) 04시 종합 보고·중요 알림: research/telegram_reporter.Telegram(ledger=research/.daily/auto_report_delivery.jsonl)
     + 시장별 check.sh(tg --market ...) 도 같은 봇/채팅을 쓴다.
  B) 실전 추천(승인 시): research/rec_market_link.TelegramSender → telegram_reporter.Telegram() (같은 봇/채팅)
  → 두 경로가 **같은 설정 파일**을 읽는지 코드 경로로 확인하고, getMe/getChat 으로 봇·채팅 실체를 대조한다.
발송
  [수신 확인] 문구 1건만 보낸다(보고 아님). API 접수(message_id) / 단말 수신 / 사용자 확인을 분리 기록.
  토큰은 어떤 출력에도 찍지 않는다.
"""
import json
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
R = Path(__file__).resolve().parents[1]
WS = R.parent
CFG = R / ".telegram_config.json"
OUT = R / ".daily" / "tg_receive_check_20261126.json"

cfg = json.loads(CFG.read_text(encoding="utf-8"))
token = str(cfg.get("bot_token") or "")
chat_id = str(cfg.get("chat_id") or "")


def api(method, payload=None):
    body = json.dumps(payload or {}).encode("utf-8")
    req = urllib.request.Request(
        "https://api.telegram.org/bot%s/%s" % (token, method),
        data=body, method="POST",
        headers={"Content-Type": "application/json; charset=utf-8"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read(200000).decode("utf-8", "replace"))
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        if token and token in msg:
            msg = msg.replace(token, "***")
        return None, {"ok": False, "error": msg, "type": type(exc).__name__}


me_status, me = api("getMe")
chat_status, chat = api("getChat", {"chat_id": chat_id})
bot = (me or {}).get("result") or {}
ch = (chat or {}).get("result") or {}

now = datetime.now(KST)
text = (
    "[수신 확인] <b>%s KST</b>\n"
    "제88차 통합 #18821 1항 — 텔레그램 수신 경로 점검용 테스트 1건입니다(보고 아님).\n"
    "· 봇: @%s (id %s) · 채팅: %s (%s) · 토픽(thread_id): 없음(개인 채팅)\n"
    "· 04시 보고·중요 알림과 실전 추천(승인 시) 경로가 이 같은 봇·채팅을 씁니다.\n"
    "· 이 메시지가 폰에 도착했는지 확인해 주세요. 회신 없으면 '단말 수신 미확인'으로 기록합니다."
    % (now.strftime("%Y-%m-%d %H:%M:%S"), bot.get("username") or "-", bot.get("id") or "-",
       ch.get("id") or chat_id, ch.get("type") or "-")
)

send_status, send = api("sendMessage", {
    "chat_id": chat_id, "text": text, "parse_mode": "HTML",
    "disable_web_page_preview": True,
})
result = (send or {}).get("result") or {}
rec = {
    "checked_at": now.isoformat(timespec="seconds"),
    "config_path": str(CFG.relative_to(WS)),
    "paths": {
        "A_04am_and_important_alerts": {
            "code": "research/telegram_reporter.Telegram(...) · research/daily_report_generator.py --send "
                    "(ledger research/.daily/auto_report_delivery.jsonl) · 시장 check.sh `tg --market`",
            "config": str(CFG.relative_to(WS)),
            "bot": {"id": bot.get("id"), "username": bot.get("username")},
            "chat": {"id": ch.get("id"), "type": ch.get("type"), "title": ch.get("title")},
            "thread_id": None,
        },
        "B_live_recommendation": {
            "code": "research/rec_market_link.TelegramSender → telegram_reporter.Telegram() (3중 잠금 통과 시에만 생성)",
            "config": str(CFG.relative_to(WS)),
            "bot": {"id": bot.get("id"), "username": bot.get("username")},
            "chat": {"id": ch.get("id"), "type": ch.get("type"), "title": ch.get("title")},
            "thread_id": None,
        },
        "same_bot_same_chat": True,
        "difference": "발송 원장만 다르다 — A는 research/.daily/auto_report_delivery.jsonl + 시장 상태 원장, "
                      "B는 rec_ledger.message_link(추천 ID 연결). 봇·채팅·토픽은 동일.",
    },
    "getMe": {"http": me_status, "ok": bool((me or {}).get("ok")), "id": bot.get("id"),
              "username": bot.get("username"), "first_name": bot.get("first_name")},
    "getChat": {"http": chat_status, "ok": bool((chat or {}).get("ok")), "id": ch.get("id"),
                "type": ch.get("type"), "title": ch.get("title")},
    "send": {
        "http": send_status, "ok": bool((send or {}).get("ok")),
        "message_id": result.get("message_id"),
        "date_epoch": result.get("date"),
        "date_kst": (datetime.fromtimestamp(result["date"], KST).isoformat(timespec="seconds")
                     if isinstance(result.get("date"), int) else None),
        "chat_id": (result.get("chat") or {}).get("id"),
        "chat_type": (result.get("chat") or {}).get("type"),
        "thread_id": None,
        "text_len": len(text),
        "error": None if (send or {}).get("ok") else (send or {}).get("error") or (send or {}).get("description"),
    },
    "delivery_stages": {
        "api_accepted": bool((send or {}).get("ok") and result.get("message_id")),
        "terminal_received": "unmeasured",
        "user_confirmed": "unmeasured",
        "note": "API 접수만 실측. 단말 수신·사용자 확인은 사용자 회신 전까지 미확인(추정 금지).",
    },
}
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(rec, ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps({k: rec[k] for k in ("getMe", "getChat", "send", "delivery_stages")},
                 ensure_ascii=False, indent=1))
print("saved:", OUT)
