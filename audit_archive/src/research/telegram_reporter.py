#!/usr/bin/env python3
"""텔레그램 직송 리포터 — check.sh(5분 파이썬)에서 AI를 깨우지 않고 폰으로 직접 보고한다.

목적
  * 30분 정기·급등·체결 보고, 8개 전진검증 트랙 체결/청산, POSID 새 소식,
    매일 08:30 아침 브리핑을 텔레그램으로 직송한다(AI 사용량 0).
  * AI(피클 앱)는 daily_due/postclose_due 같은 '하루 1번 결산'에만 깨어난다.

2026-11-24 83차 지시 7-1 (알림 체계 통합)
  * 08:30 별도 투자 브리핑과 장마감/일일 정기 투자 요약(--daily-direct)은 **04:00 종합 보고로 통합**한다.
    → 텔레그램에 따로 보내지 않고 `research/.daily/absorbed_YYYYMMDD.jsonl`에 본문을 보관한다.
  * 06:00 검수팩(--audit-pack)은 **텔레그램 발송 없이** `research/.daily/audit_pack_YYYYMMDD.md`만 만든다.
  * 유지: 급등 속보·체결/청산 이벤트·POSID 중요 소식·장애 알림·30분 정기 보고 중단 상태.
  * 시험: `TG_MOCK_DIR` 환경변수를 주면 send/send_document가 **네트워크로 아무것도 내보내지 않고**
    모의 성공을 기록한다(운영 채널 무접촉).

일괄 연동(#5662)
  * 시장별 `state/`의 `forward_trades*.json`을 **전부 glob**해서 읽으므로 트랙이
    추가·변경되어도 이 파일을 고칠 필요 없이 새 트랙이 자동으로 보고에 들어간다.
  * 시장 규모·급등·수집 상태는 `research/export_dashboard_json.build_status()`를
    그대로 써서 웹 대시보드와 같은 숫자를 본다(지표가 바뀌면 함께 따라간다).

비밀 취급
  * `research/.telegram_config.json`(bot_token, chat_id)은 읽기만 한다.
    어떤 출력에도 토큰을 찍지 않는다(예외 메시지 포함, `_scrub`로 가린다).
  * 공개 저장소(dashboard-repo/)에 복사하지 않는다.

CLI
  --market upbit|kr|us   `state/pending_report.json`을 텔레그램으로 직송
  --market posid         `state/pending_alert.json`(새 뉴스·공지)을 직송
  --morning              아침 브리핑 1일 1회 — 2026-11-24 83차 지시 7-1부터 **텔레그램 발송 없이
                         `research/.daily/absorbed_YYYYMMDD.jsonl`에 보관**하고 04시 종합 보고로 넘긴다
  --events-only          트랙 체결·청산만 짧게(새 이벤트 없으면 아무것도 안 보냄)
  --delete-on-success    발송 성공 시 pending 파일 삭제(다음 회차 중복 방지)
  --daily-direct         일일결산(daily_due·postclose_due·us_daily)을 AI 없이 처리한다(0원).
                         83차 7-1부터는 **텔레그램 발송 없이 04시 보고로 통합**한다(보관 파일 기록).
                         --daily-digest-direct-send 를 함께 주면 종전처럼 텔레그램으로 직송한다(시험용).
  --absorb-dir DIR       아침·일일결산·검수팩 보관 디렉터리(기본 `research/.daily`) — 시험용
  --audit-pack           06:00 검수팩 — 83차 7-1부터 **텔레그램 발송 없이 내부 파일만** 만든다
                         (`<absorb-dir>/audit_pack_YYYYMMDD.md`)
  --dry-run              발송하지 않고 메시지 본문만 stdout으로 출력
  --force                (--morning) 오늘 이미 보냈어도 다시 보냄
  --state-dir DIR        그 시장 액션의 state/ (기본값은 시장별 상수)
  --pending-path PATH    pending 파일 경로 직접 지정(테스트용)
  --probe                고정 테스트 메시지 1건 발송(네트워크 확인용, state 무변경)

종료 코드
  0 전송함(또는 --morning 오늘 이미 보냄) / 1 보낼 것 없음
  2 AI가 보고해야 함(게이트: daily_due·postclose_due·미국 일일결산, --daily-direct 가 없을 때)
  3 전송 실패(설정 없음·네트워크·API 오류) → check.sh는 AI 폴백으로 넘긴다
"""

import argparse
import hashlib
import html
import json
import os
import re
import socket
import sqlite3
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
RESEARCH_DIR = Path(__file__).resolve().parent
WORKSPACE = RESEARCH_DIR.parent

# 2026-11-24 84차(정욱님 `#16374`): 텔레그램에 종목이 나갈 때는 **종목명 (종목코드)** 로 적는다.
#   이름 출처가 시장마다 달라(UP=업비트 한글명, KR=수집기 fetch_log.name, US=야후 shortName)
#   공용 리졸버를 쓴다. 조회가 실패해도 메시지는 코드만으로 나간다(예외 없음).
sys.path.insert(0, str(RESEARCH_DIR))
try:
    import symbol_names as SYM
except Exception:            # pragma: no cover - 리졸버가 없어도 발송은 계속된다
    SYM = None

# [OVH 2026-12-04] durable v2 저널 어댑터(격리 후보). 없으면 종전 경로로 물러난다.
try:
    import tg_events_v2 as EV
except Exception:  # pragma: no cover
    EV = None


class _NoJournal:
    VERSION = 0

    @staticmethod
    def configured():
        return False


if EV is None:              # 저널 모듈이 없을 때도 리포터는 죽지 않는다
    EV = _NoJournal()

# [FIX 2026-12-05] GPT 알림 v2 계약 어댑터(격리 후보). 없으면 종전 문구 그대로.
try:
    import tg_notify_v2 as NV2
except Exception:  # pragma: no cover
    NV2 = None


def sym_label(track, symbol, name=None):
    """'종목명 (종목코드)'. 이미 이름이 있으면 코드를 붙이고, 모르면 코드만."""
    if not symbol:
        return name or "-"
    if SYM is not None:
        try:
            return SYM.label_for_track(track, symbol, name=name)
        except Exception:
            pass
    if name and name != symbol:
        return f"{name} ({symbol})"
    return symbol

# 제88차 통합 #18821 4항: 중요 알림 사건별 중복 제거 + 반복 상태는 04시로.
try:
    import alert_dedupe as ALD
except Exception:            # 모듈이 없어도 발송은 계속된다(중복 억제만 꺼짐)
    ALD = None

CONFIG_PATH = RESEARCH_DIR / ".telegram_config.json"
# 2026-11-24 83차 7-1: 08:30 아침 브리핑·장 마감/일일 정기 투자 요약은 04시 종합 보고로 통합한다.
#   별도 텔레그램 발송을 멈추고 본문을 여기 보관해, 04시 생성기(daily_report_generator.py)가 읽는다.
ABSORB_DIR = RESEARCH_DIR / ".daily"
SEND_TIMEOUT = 5.0          # check.sh 60초 예산 안에서 끝나야 한다

# 2026-11-19 3순위: 알림 Off Shadow 트랙. 장부는 계속 기록되고 대시보드에도 남지만,
# 텔레그램 체결·청산 알림에서는 뺸다(판정이 끝난 트랙의 잠음 제거).
SHADOW_NO_ALERT = {"UPBIT_GEN2", "UPBIT_GEN3", "UP_ZVOL_GATE"}
MAX_TEXT = 3900             # 텔레네이텔그램 상한 4096자, 여유를 둔다

# 시장 키 -> (state 디렉터리, 표기)
MARKETS = {
    "upbit": {
        "state": "scheduled-actions/📈-업비트-모의투자-분석/state",
        "emoji": "🪙",
        "tag": "업비트",
        "title": "업비트",
        "pending": "pending_report.json",
        "note": "KRW 마켓 전용 · BTC/USDT 제외",
        "surge_burst": 5,   # 이만큼 급등이 쌓여 열린 보고는 '[속보]'로 표기
    },
    "kr": {
        "state": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
        "emoji": "🇰🇷",
        "tag": "한국주식",
        "title": "한국주식",
        "pending": "pending_report.json",
        "note": "코스피·코스닥",
        "surge_burst": 6,
    },
    "us": {
        "state": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state",
        "emoji": "🇺🇸",
        "tag": "미국주식",
        "title": "미국주식",
        "pending": "pending_report.json",
        "note": "프리·정규·애프터마켓",
        "surge_burst": 6,
    },
    "posid": {
        "state": "scheduled-actions/🏛️-우체국금융개발원-이전-감시/state",
        "emoji": "🏛️",
        "tag": "우체국",
        "title": "우체국금융개발원 이전",
        "pending": "pending_alert.json",
        "note": "",
    },
}

def msg_tag(kind, market=None, extra=None):
    """메시지 맨 앞줄 말머리. 정욱님 요청(2026-11-18) 형식.

    kind: "정기" | "속보" | 직접 문자열("아침 브리핑 · 08:30")
    """
    if market:
        cfg = MARKETS[market]
        head = f'[{kind} · {cfg["emoji"]}{cfg["tag"]}]'
    else:
        head = f'[{kind}]'
    if extra:
        head += " " + extra
    return head


SNAPSHOT_NAME = "telegram_reporter.json"   # 액션 state/ 안에만 쓴다
MORNING_NAME = "telegram_morning.json"
AUDIT_NAME = "telegram_audit.json"   # 일일 GPT 검수용 현황팩 발송 날짜
US_DAILY_HOUR = 6      # KST 06:00 이후 첫 보고 = 미국장 일일 결산(US action.md 정의)

WEEKDAYS = ("월", "화", "수", "목", "금", "토", "일")
WMO_KO = {
    0: "맑음", 1: "대체로 맑음", 2: "구름 조금", 3: "흐림",
    45: "안개", 48: "안개", 51: "약한 이슬비", 53: "이슬비", 55: "이슬비",
    56: "어는 이슬비", 57: "어는 이슬비", 61: "약한 비", 63: "비", 65: "강한 비",
    66: "어는 비", 67: "어는 비", 71: "약한 눈", 73: "눈", 75: "강한 눈",
    77: "싸락눈", 80: "소나기", 81: "소나기", 82: "강한 소나기",
    85: "눈 소나기", 86: "눈 소나기", 95: "뇌우", 96: "뇌우·우박", 99: "뇌우·우박",
}


# ---------------------------------------------------------------- 공용 유틸
def now_kst():
    return datetime.now(KST)


def load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def save_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def absorb_candidates(args=None):
    """통합 보관 후보 디렉터리 — 쓰기가 막힌 곳은 건너뛰기 위해 순서대로 시도한다.

    ① `<absorb-dir|research/.daily>`  ② 그 액션의 `state/`  ③ `/tmp`
    (check.sh 샌드박스는 액션 state/ 밖이 읽기전용일 수 있어, 보관 실패로 본문을 잃지 않는다.)
    """
    out = []
    primary = Path(getattr(args, "absorb_dir", None) or ABSORB_DIR)
    out.append(primary)
    sd = getattr(args, "state_dir", None)
    if sd:
        out.append(Path(sd))
    out.append(Path("/tmp"))
    seen, uniq = set(), []
    for p in out:
        key = str(p)
        if key not in seen:
            seen.add(key)
            uniq.append(p)
    return uniq


def absorb_text(kind, text, meta=None, args=None, when=None):
    """발송 대신 04시 종합 보고로 넘길 본문을 1줄 JSONL로 보관한다(append-only).

    83차 지시 7-1(2026-11-24): 08:30 별도 투자 브리핑·장마감/일일 정기 투자 요약을 04시 보고에
    통합한다. 보낼 곳을 잃은 본문을 버리지 않고 여기에 그대로 남진다.
    실패해도 예외를 올리지 않는다(check.sh 보호) — 모든 후보가 막혔을 때만 None.
    """
    when = when or now_kst()
    rec = {
        "kind": kind,
        "at": when.isoformat(timespec="seconds"),
        "telegram_sent": False,
        "note": "83차 7-1: 04시 종합 보고로 통합(별도 발송 중단)",
        "text": str(text or ""),
    }
    rec.update(meta or {})
    line = json.dumps(rec, ensure_ascii=False) + "\n"
    for d in absorb_candidates(args):
        try:
            d.mkdir(parents=True, exist_ok=True)
            path = d / ("absorbed_%s.jsonl" % when.strftime("%Y%m%d"))
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(line)
            return path
        except Exception:
            continue
    return None


def fnum(value, digits=0):
    """숫자 안전 포맷(없거나 이상한 값이면 '-'): 1,234 / 3.21."""
    if value is None or isinstance(value, bool):
        return "-"
    try:
        num = float(value)
    except (TypeError, ValueError):
        return "-"
    if digits:
        return f"{num:,.{digits}f}"
    return f"{int(round(num)):,}"


def fsign(value, digits=2):
    if value is None:
        return "-"
    try:
        return f"{float(value):+.{digits}f}"
    except (TypeError, ValueError):
        return "-"


def price_str(value):
    try:
        p = float(value)
    except (TypeError, ValueError):
        return "-"
    if p >= 1000:
        return f"{p:,.0f}"
    if p >= 1:
        return f"{p:,.2f}"
    return f"{p:.4f}"


def esc(text):
    return html.escape(str(text if text is not None else ""), quote=False)


def parse_ts(value):
    """'2026-11-18T20:50:57', '...+09:00', '...Z', '2026-11-18' → KST datetime."""
    if not value or not isinstance(value, str):
        return None
    raw = value.strip()
    if len(raw) == 10:
        raw += "T00:00:00"
    raw = raw.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(raw[:32])
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=KST)
    return dt.astimezone(KST)


def hhmm(value):
    dt = parse_ts(value)
    return dt.strftime("%H:%M") if dt else "-"


def stale_note(value, minutes=25):
    """마지막 실행이 오래됐으면 ' ⚠️지연' 표시(고장을 조용히 넘기지 않는다).

    일봉 트랙은 하루 1회만 도므로 기준 시간을 따로 준다(track_line 참조).
    """
    dt = parse_ts(value)
    if not dt:
        return ""
    age = (now_kst() - dt).total_seconds() / 60.0
    return " ⚠️지연" if age > minutes else ""


DAILY_STALE_MIN = 26 * 60   # 일봉 트랙은 26시간 넘게 안 돌면 지연으로 본다


# ---------------------------------------------------------------- 텔레그램
class Telegram:
    # PATCH(82차 트랙B #15): 발송 1건마다 Telegram API 응답의 message_id·서버 접수 여부를
    #   append-only 원장(JSONL)에 남기고, 메시지가 나른 추천(rec_id)들을 rec_ledger 에 연결한다.
    #   배달 3단(서버접수/단말수신/사용자열람) 중 API로 확인 가능한 1단만 실측, 나머지는 unmeasured.
    def __init__(self, ledger_path=None, rec_ledger_db=None):
        self.config = load_json(CONFIG_PATH, None)
        self.reason = None
        self.last = {}                       # 마지막 발송 결과(호출자가 message_id 를 볼 수 있게)
        env = os.environ.get("TG_DELIVERY_LEDGER")
        self.ledger_path = Path(ledger_path) if ledger_path else (Path(env) if env else None)
        env_rec = os.environ.get("REC_LEDGER_DB")
        self.rec_ledger_db = (Path(rec_ledger_db) if rec_ledger_db
                              else (Path(env_rec) if env_rec else None))
        if not isinstance(self.config, dict):
            self.reason = "설정 파일 없음/형식 오류"
            return
        self.token = str(self.config.get("bot_token") or "").strip()
        self.chat_id = str(self.config.get("chat_id") or "").strip()
        if not self.token or not self.chat_id:
            self.reason = "bot_token/chat_id 누락"
        # 82차: ready 는 '설정이 갖춰졌는가'만 뜻한다. 종전에는 발송 실패가 self.reason 을
        #   덮어써 한 번 실패한 프로세스가 그 뒤 **모든 발송을 조용히 건너뛰었다**(재시도 불가).
        self._config_ok = self.reason is None

    @property
    def ready(self):
        return bool(getattr(self, "_config_ok", self.reason is None))

    def _scrub(self, text):
        token = str(getattr(self, "token", "") or "")
        out = str(text)
        if token:
            out = out.replace(token, "***")
        return out

    def _mock_send(self, text, refs=None, kind="sendMessage"):
        """TG_MOCK_DIR 가 설정된 시험 모드: 네트워크로 **한 글자도 내보내지 않고** 성공을 흉내낸다.

        83차 트랙C 회귀 시험이 운영 채널을 건드리지 않도록 만든 경로다.
        실제 발송 원장(self.ledger_path)에는 절대 쓰지 않는다(모의 원장은 mock 폴더 안에만).
        """
        mock_dir = os.environ.get("TG_MOCK_DIR")
        if not mock_dir:
            return None
        try:
            d = Path(mock_dir)
            d.mkdir(parents=True, exist_ok=True)
            path = d / "mock_delivery.jsonl"
            mid = 900000 + (len(path.read_text(encoding="utf-8").splitlines()) if path.exists() else 0) + 1
            body = str(text or "")
            line = {
                "sent_at": now_kst().isoformat(timespec="seconds"),
                "api": kind,
                "ok": True,
                "mock": True,
                "http_status": "MOCK",
                "message_id": str(mid),
                "text_sha256": hashlib.sha256(body.encode("utf-8")).hexdigest()[:16],
                "text_len": len(body),
                "tag": (body.splitlines()[0][:60] if body else None),
                "refs": ([{k: r.get(k) for k in ("rec_id", "trade_id", "track", "symbol")}
                          for r in (refs or [])] or None),
            }
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(line, ensure_ascii=False) + "\n")
            self.last = line
            return True
        except Exception as exc:      # 모의 경로 실패도 예외를 올리지 않는다
            self.reason = self._scrub(f"mock: {type(exc).__name__}")
            return False

    def send(self, text, refs=None, kind="sendMessage", batch_id=None):
        """성공하면 True. 실패해도 절대 예외를 올리지 않는다(check.sh 보호).

        refs: 이 메시지가 나른 신호들 [{rec_id, trade_id, track, symbol}, ...] — 사후 추적용.
        """
        if not self.ready:
            return False
        mocked = self._mock_send(text, refs=refs, kind=kind)
        if mocked is not None:
            return mocked
        body = json.dumps(
            {
                "chat_id": self.chat_id,
                "text": text[:MAX_TEXT],
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            ensure_ascii=False,
        ).encode("utf-8")
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{self.token}/sendMessage",
            data=body,
            method="POST",
            headers={"Content-Type": "application/json; charset=utf-8"},
        )
        try:
            with urllib.request.urlopen(req, timeout=SEND_TIMEOUT) as resp:
                payload = json.loads(resp.read(200_000).decode("utf-8", "replace"))
                if resp.status == 200 and payload.get("ok"):
                    self._record_delivery("sendMessage", text, ok=True,
                                          http_status=getattr(resp, "status", 200),
                                          payload=payload, refs=refs, batch_id=batch_id)
                    return True
                self.reason = "API 응답 ok=false"
                self._record_delivery("sendMessage", text, ok=False,
                                      http_status=getattr(resp, "status", None),
                                      payload=payload, error=self.reason, refs=refs, batch_id=batch_id)
                return False
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read(300).decode("utf-8", "replace")
            except Exception:
                pass
            self.reason = self._scrub(f"HTTP {exc.code} {detail[:120]}")
            self._record_delivery("sendMessage", text, ok=False, http_status=exc.code,
                                  error=self.reason, refs=refs, batch_id=batch_id)
            return False
        except (urllib.error.URLError, socket.timeout, TimeoutError) as exc:
            self.reason = self._scrub(f"{type(exc).__name__}: {exc}")
            self._record_delivery("sendMessage", text, ok=False, error=self.reason, refs=refs, batch_id=batch_id)
            return False
        except Exception as exc:  # noqa: BLE001 — 어떤 오류도 check.sh를 죽이지 않는다
            self.reason = self._scrub(f"{type(exc).__name__}: {exc}")
            self._record_delivery("sendMessage", text, ok=False, error=self.reason, refs=refs, batch_id=batch_id)
            return False

    def _record_delivery(self, api, text, *, ok, http_status=None, payload=None, error=None,
                         refs=None, batch_id=None):
        """발송 1건을 append-only 원장에 남기고, 실린 추천들을 rec_ledger 에 연결한다.

        원장 한 줄 = 배달 추적의 최소 단위.
          sent_at / api / ok / http_status / message_id / chat_tail(마스킹) /
          text_sha256 / text_len / tag(첫 줄 말머리) / refs(추천·거래 ID) /
          stages{server_accepted, terminal_received, user_read}
        · server_accepted: Telegram API가 ok=true와 message_id를 돌려줬는가(실측).
        · terminal_received / user_read: 봇 API로는 알 수 없다 → `unmeasured`(추정 금지).
        실패해도 절대 예외를 올리지 않는다.
        """
        try:
            result = (payload or {}).get("result") or {}
            mid = result.get("message_id")
            if isinstance(mid, int):
                mid = str(mid)
            body = str(text or "")
            sha = hashlib.sha256(body.encode("utf-8")).hexdigest()[:16]
            line = {
                "sent_at": now_kst().isoformat(timespec="seconds"),
                "date": now_kst().strftime("%Y%m%d"),
                "batch_id": batch_id,
                "api": api,
                "ok": bool(ok),
                "http_status": http_status,
                "message_id": mid,
                "chat_tail": (str(getattr(self, "chat_id", ""))[-4:] or None),
                "text_sha256": sha,
                "text_len": len(body),
                "tag": (body.splitlines()[0][:60] if body else None),
                "refs": ([{k: r.get(k) for k in ("rec_id", "trade_id", "track", "symbol")}
                          for r in (refs or [])] or None),
                "stages": {
                    "server_accepted": bool(ok and mid),
                    "terminal_received": "unmeasured",
                    "user_read": "unmeasured",
                },
                "error": (self._scrub(error) if error else None),
            }
            self.last = line
            if self.ledger_path:
                # [FIX 2026-12-05] 한 줄을 O_APPEND 파일에 **한 번의 write** 로 쓴다
                #   (반쯤 쓴 줄이 남으면 대조가 그 줄에서 실패한다).
                lp = Path(self.ledger_path)
                lp.parent.mkdir(parents=True, exist_ok=True)
                _line = (json.dumps(line, ensure_ascii=False) + "\n").encode("utf-8")
                _fd = os.open(str(lp), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
                try:
                    os.write(_fd, _line)
                    os.fsync(_fd)
                finally:
                    os.close(_fd)
            if refs and self.rec_ledger_db:
                _link_recs(self.rec_ledger_db, refs, message_id=mid, ok=bool(ok),
                           sent_at=line["sent_at"], text_sha256=sha,
                           chat_tail=line["chat_tail"], kind=api)
        except Exception:      # 원장 기록 실패가 발송/체크를 죽이면 안 된다
            pass

    def send_document(self, path, caption=""):
        """multipart/form-data로 파일 전송(sendDocument). 실패해도 예외를 올리지 않는다."""
        if not self.ready:
            return False
        mocked = self._mock_send(caption or Path(path).name, kind="sendDocument")
        if mocked is not None:
            return mocked
        path = Path(path)
        try:
            content = path.read_bytes()
        except OSError as exc:
            self.reason = f"파일 읽기 실패({type(exc).__name__})"
            return False
        boundary = "----PickleAuditBoundary7d1f"
        parts = []
        for name, value in (("chat_id", self.chat_id), ("caption", caption[:1024]),
                            ("parse_mode", "HTML")):
            parts.append(("--" + boundary + "\r\n"
                          f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
                          + value + "\r\n").encode("utf-8"))
        parts.append(("--" + boundary + "\r\n"
                      f'Content-Disposition: form-data; name="document"; filename="{path.name}"\r\n'
                      "Content-Type: text/markdown; charset=utf-8\r\n\r\n").encode("utf-8"))
        parts.append(content)
        parts.append(("\r\n--" + boundary + "--\r\n").encode("utf-8"))
        body = b"".join(parts)
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{self.token}/sendDocument",
            data=body, method="POST",
            headers={"Content-Type": "multipart/form-data; boundary=" + boundary})
        try:
            with urllib.request.urlopen(req, timeout=max(SEND_TIMEOUT, 12.0)) as resp:
                payload = json.loads(resp.read(200_000).decode("utf-8", "replace"))
                self._record_delivery("sendDocument", caption or path.name,
                                      ok=bool(payload.get("ok")),
                                      http_status=getattr(resp, "status", None),
                                      payload=payload)
                return bool(payload.get("ok"))
        except urllib.error.HTTPError as exc:
            try:
                detail = exc.read(300).decode("utf-8", "replace")
            except Exception:
                detail = ""
            self.reason = self._scrub(f"HTTP {exc.code} {detail[:120]}")
            return False
        except Exception as exc:
            self.reason = self._scrub(f"{type(exc).__name__}: {exc}")
            return False


# ---------------------------------------------------- 82차: 추천↔메시지 연결
_REC_MOD = None


def _rec_module():
    """research/rec_ledger.py 를 지연 임포트(없거나 깨져도 발송은 계속)."""
    global _REC_MOD
    if _REC_MOD is None:
        import importlib.util
        path = WORKSPACE / "research" / "rec_ledger.py"
        spec = importlib.util.spec_from_file_location("rec_ledger_live", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _REC_MOD = mod
    return _REC_MOD


def _link_recs(db_path, refs, *, message_id, ok, sent_at, text_sha256, chat_tail, kind):
    """메시지가 나른 추천들을 rec_ledger.message_link 에 남긴다(실패는 조용히 무시)."""
    try:
        rl = _rec_module()
        con = rl.connect(str(db_path))
        con.executescript(rl.SCHEMA)
        con.executescript(rl.APPEND_ONLY)
        rl.record_message_links(con, refs, message_id=message_id, chat_tail=chat_tail,
                                sent_at=sent_at, text_sha256=text_sha256, kind=kind, ok=ok)
        con.close()
    except Exception:
        pass


def event_refs(events, market="upbit"):
    """이벤트 목록 → 추천 연결 키(rec_id = 시장|종목|전략|신호시각)."""
    try:
        rl = _rec_module()
    except Exception:
        return []
    mk = {"upbit": "UP", "kr": "KR", "us": "US"}.get(market, market.upper()[:2])
    out = []
    for e in events or []:
        ts = e.get("signal_bar_epoch")
        if ts is None:
            try:
                ts = int(parse_ts(e.get("signal_bar_ts") or e.get("entry_ts")).timestamp())
            except Exception:
                ts = None
        if ts is None or not e.get("symbol"):
            continue
        strategy = e.get("strategy") or e.get("track")
        out.append({"rec_id": rl.rec_id_for(mk, e.get("symbol"), strategy, ts),
                    "trade_id": e.get("id") or e.get("trade_id"),
                    "track": e.get("track"), "symbol": e.get("symbol")})
    return out


def ops_line(when, minutes=30):
    """30분 정기 보고 한 줄 — Python 단독 실행 / AI 호출 / 텔레그램 발송 수(무과금 집계).

    · Python 단독 실행: 예약 check.sh 가 조용히(quiet) 끝난 회차 수(하트비트 로그).
    · AI 호출: 예약 run 이 열린 수 + 핸드오프(백그라운드 작업) 수, 사유는 run 기록에서.
    · 텔레그램 발송: telegram_delivery.jsonl 의 '서버 접수(ok)' 건수(이 패치 이후만 실측).
    """
    since = when - timedelta(minutes=minutes)
    quiet = 0
    quiet_by_action = {}
    for hb in (WORKSPACE / "scheduled-actions").glob("*/state/check_heartbeat.log"):
        try:
            with open(hb, encoding="utf-8", errors="replace") as fh:
                for line in fh.readlines()[-400:]:
                    ts = line[:19]
                    try:
                        t = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
                    except ValueError:
                        continue
                    if t < since or t > when:
                        continue
                    quiet += 1
                    name = hb.parent.parent.name
                    quiet_by_action[name] = quiet_by_action.get(name, 0) + 1
        except OSError:
            continue
    ai_runs, ai_actions = 0, []
    for run_dir in (WORKSPACE / "scheduled-actions").glob("*/runs/*"):
        try:
            if datetime.fromtimestamp(run_dir.stat().st_mtime, KST) >= since:
                ai_runs += 1
                ai_actions.append(run_dir.parent.parent.name)
        except OSError:
            continue
    ho, ho_names = 0, []
    try:
        for d in (WORKSPACE / "handoffs").iterdir():
            if d.is_dir() and datetime.fromtimestamp(d.stat().st_mtime, KST) >= since:
                ho += 1
                ho_names.append(d.name)
    except OSError:
        pass
    sends, sends_ok = 0, 0
    for led in (WORKSPACE / "scheduled-actions").glob("*/state/telegram_delivery.jsonl"):
        try:
            with open(led, encoding="utf-8", errors="replace") as fh:
                for line in fh.readlines()[-200:]:
                    try:
                        d = json.loads(line)
                        t = parse_ts(d.get("sent_at"))
                    except Exception:
                        continue
                    if t and since <= t <= when:
                        sends += 1
                        sends_ok += 1 if d.get("ok") else 0
        except OSError:
            continue
    why = []
    if ai_actions:
        why.append("예약:" + ",".join(sorted(set(ai_actions))[:3]))
    if ho_names:
        why.append("사유:" + ",".join(n[:16] for n in sorted(ho_names)[:2]))
    return ("<b>운영</b> Python 단독 %d회(무과금) · AI 호출 %d회(예약 %d·핸드오프 %d%s) · "
            "텔레그램 발송 %d건(서버 접수 %d) · 정상 Python 회차의 플랫폼 사용량 차감: 0원(미과금)"
            % (quiet, ai_runs + ho, ai_runs, ho,
               ("(" + " / ".join(why) + ")") if why else "",
               sends, sends_ok))


# ---------------------------------------------------------------- 트랙 읽기
# 전진검증 장부가 액션 state 밖에 있는 경우(2026-11-19 분리): 시장별 추가 장부 폴더.
#   업비트 채점은 전용 액션(📊-업비트-전진검증-채점)이 소유한다. 같은 트랙이 양쪽에 있으면
#   last_run_at이 더 최신인 장부를 쓴다.
JOURNAL_EXTRA_DIRS = {
    "upbit": ("scheduled-actions/📊-업비트-전진검증-채점/state",),
}


def load_tracks(state_dir, market_key):
    """state/forward_trades*.json 을 전부 읽는다 → 새 트랙도 자동 포함(일괄 연동).

    추가 폴더(JOURNAL_EXTRA_DIRS)도 함께 보고, 같은 트랙은 최신 장부를 쓴다.
    """
    dirs = [Path(state_dir)]
    for rel in JOURNAL_EXTRA_DIRS.get(market_key, ()):
        extra = WORKSPACE / rel
        if extra not in dirs:
            dirs.append(extra)
    found = {}
    for folder in dirs:
        for path in sorted(folder.glob("forward_trades*.json")):
            raw = load_json(path, None)
            if not isinstance(raw, dict) or not raw.get("track"):
                continue
            stats = raw.get("stats") or {}
            settled = [
                tr for tr in (raw.get("closed") or [])
                if isinstance(tr, dict) and tr.get("status") == "closed" and tr.get("exit_ts")
            ]
            track = {
                "file": path.name,
                "market": market_key,
                "track": raw.get("track"),
                "period": raw.get("period") or "intraday",
                "stats": stats,
                "settled": settled,
                "n_closed": int(stats.get("n_closed") or len(settled)),
                "wins": int(stats.get("wins") or 0),
                "losses": int(stats.get("losses") or 0),
                "sum_pnl_pct": float(stats.get("sum_pnl_pct") or 0.0),
                "signals": int(stats.get("signals_detected") or 0),
                "no_fill": int(stats.get("no_fill") or 0),
                "pending": [p for p in (raw.get("pending") or []) if isinstance(p, dict)],
                "open": [p for p in (raw.get("open") or []) if isinstance(p, dict)],
                "last_run_at": raw.get("last_run_at") or (raw.get("last_status") or {}).get("at"),
                "last_status": raw.get("last_status") or {},
            }
            prev = found.get(track["track"])
            if prev is None or str(track["last_run_at"] or "") >= str(prev.get("last_run_at") or ""):
                found[track["track"]] = track
    tracks = list(found.values())
    tracks.sort(key=lambda t: t["track"])
    return tracks


def _new_events_legacy(tracks, snapshot):
    """지난 발송 이후 새 체결(진입)·청산만 뽑는다. 첫 실행은 기준선만 잡는다."""
    prev_all = (snapshot or {}).get("tracks") or {}
    events = []
    for tr in tracks:
        prev = prev_all.get(tr["track"])
        if not isinstance(prev, dict):
            continue  # 첫 관측 → 과거 이력을 몰아 보내지 않는다
        prev_n = prev.get("closed_n")
        if isinstance(prev_n, int) and len(tr["settled"]) > prev_n:
            for trade in tr["settled"][prev_n:]:
                events.append({
                    "kind": "close",
                    "track": tr["track"],
                    "symbol": trade.get("symbol"),
                    "name": trade.get("name"),
                    "pnl_pct": trade.get("pnl_pct"),
                    "exit_reason": trade.get("exit_reason"),
                    "exit_ts": trade.get("exit_ts"),
                })
        prev_open = prev.get("open_ids")
        if isinstance(prev_open, list):
            seen = set(prev_open)
            for pos in tr["open"]:
                pid = pos.get("id")
                if pid and pid not in seen:
                    events.append({
                        "kind": "open",
                        "track": tr["track"],
                        "symbol": pos.get("symbol"),
                        "name": pos.get("name"),
                        "price": pos.get("entry_price") or pos.get("net_entry_price"),
                        "entry_ts": pos.get("entry_ts"),
                    })
    events.sort(key=lambda e: (e.get("exit_ts") or e.get("entry_ts") or ""))
    return events


def new_events(tracks, snapshot=None):
    """[OVH] durable v2 저널 기준 — 아직 전달 확인 안 된 이벤트만 돌려준다.

    · 같은 사건은 키 `(market, track, epoch, trade_id, kind)` 로 한 번만 나간다.
    · 축출·재검출 없음: 장부 창(`closed`)이 600건에서 밀려나도 키가 남아 있다.
    · 저널을 못 쓰는 환경(dry-run·단위시험)에서는 종전 스냅샷 비교로 물러난다.
    """
    if EV.configured():
        events, _diag = EV.sync(tracks)
        return events
    return _new_events_legacy(tracks, snapshot or {})



def snapshot_of(tracks):
    """[OVH] 표시용 스냅샷 + 600행 창 상한 경고(경고는 하루 1회만 발송)."""
    snap = {
        "updated_at": now_kst().isoformat(timespec="seconds"),
        "tracks": {
            tr["track"]: {
                "closed_n": len(tr["settled"]),
                "closed_len": len(tr["settled"]),
                "closed_cap": 600,
                "cap_warn": len(tr["settled"]) >= 550,
                "n_closed_total": tr.get("n_closed"),
                "window_short": max(0, int(tr.get("n_closed") or 0) - len(tr["settled"])),
                "open_ids": [p.get("id") for p in tr["open"] if p.get("id")],
                "pending_ids": [p.get("id") for p in tr["pending"] if p.get("id")],
                "last_run_at": tr["last_run_at"],
            }
            for tr in tracks
        },
    }
    if EV.configured():
        try:
            snap["durable"] = {"version": EV.VERSION, "counts": EV.counts(),
                               "pending_by_track": EV.pending_counts()}
        except Exception as exc:
            snap["durable"] = {"error": "%s: %s" % (type(exc).__name__, exc)}
    return snap


def event_lines(events, limit=8):
    lines = []
    for ev in events[:limit]:
        label = sym_label(ev.get("track"), ev.get("symbol"), ev.get("name"))
        if ev["kind"] == "close":
            lines.append(
                f'🔻 {esc(ev["track"])} 청산 <b>{esc(label)}</b> '
                f'{fsign(ev.get("pnl_pct"))}% ({esc(ev.get("exit_reason") or "-")})'
            )
        else:
            lines.append(
                f'🔺 {esc(ev["track"])} 진입 <b>{esc(label)}</b> @{price_str(ev.get("price"))}'
            )
    if len(events) > limit:
        lines.append(f"… 외 {len(events) - limit}건")
    return lines




def _render_event_line(ev):
    """이벤트 1건 → 한 줄(운영 event_lines 와 같은 문구 규칙)."""
    label = sym_label(ev.get("track"), ev.get("symbol"), ev.get("name"))
    if ev.get("kind") == "close":
        return (f'🔻 {esc(ev.get("track"))} 청산 <b>{esc(label)}</b> '
                f'{fsign(ev.get("pnl_pct"))}% ({esc(ev.get("exit_reason") or "-")})')
    return (f'🔺 {esc(ev.get("track"))} 진입 <b>{esc(label)}</b> @{price_str(ev.get("price"))}')


def _take(events, n):
    """메시지에 실제로 그릴 앞 n건과 나머지(나머지는 저널 pending 으로 남는다)."""
    events = list(events or [])
    return events[:n], events[n:]


def _minutes_since(stamp, when):
    dt = parse_ts(stamp)
    if dt is None:
        return None
    try:
        return max(0, int((when - dt).total_seconds() // 60))
    except TypeError:
        return None


def us_surge_lines(detail, when, expected=None):
    """[FIX-20261205] 미국 급등 상세 — 최신 4건 + 외 N건. 분류는 producer 와 같은 하나의 기준.

    고친 것 3가지(2026-12-05 실측 05:30 UP +7.63% 누락, 02:04 신규 5 vs 줄 4)
      1) **분류 불일치**: producer(check.sh)는 `basis=='candles_5m'` 또는 `gap_sec<=1200` 을
         급등으로 센다. 종전 렌더러는 `gap_sec>=1800` 만 세션갭으로 봐서 1200~1800초 표본이
         머리말엔 세션갭, 본문엔 급등 줄로 갈렸다. → 같은 `_fast` 기준 하나로 통일.
      2) **중복 키**: `(종목, HH:MM)` 이라 같은 분의 스냅숏(세션갭)과 5분봉(실측 급등)이
         접혀 실측이 사라졌다. → 시각은 초까지(ISO), 접기는 같은 분류 안에서만, 접을 때는
         5분봉 실측을 남긴다. 그리고 `표시 + 외 N = 머리말 신규` 를 `expected` 로 보장한다.
      3) **경과(분 전)**: `at` 이 HH:MM 뿐이라 `parse_ts` 가 실패해 한 번도 안 붙었다.
         → ISO 면 그대로, HH:MM 이면 보고 시각 날짜를 붙여 계산한다.
    """
    show = 4

    def _at_dt(v):
        d = parse_ts(v)
        if d is not None:
            return d
        raw = str(v or "").strip()
        for fmt in ("%H:%M:%S", "%H:%M"):
            try:
                t = datetime.strptime(raw, fmt)
            except ValueError:
                continue
            return when.replace(hour=t.hour, minute=t.minute, second=t.second, microsecond=0)
        return None

    def _fast(it):
        """producer 와 같은 단일 기준. True=실측 급등, False=세션갭 표본."""
        if str(it.get("basis") or "").lower() == "candles_5m":
            return True
        try:
            g = it.get("gap_sec")
            return g is not None and float(g) <= 1200
        except (TypeError, ValueError):
            return False

    def _dedupe(items):
        best, order = {}, []
        for it in items:
            d = _at_dt(it.get("at") or it.get("detected_at"))
            k = (str(it.get("symbol")), d.isoformat() if d else str(it.get("at") or ""))
            if k not in best:
                best[k] = it
                order.append(k)
            elif _fast(it) and not _fast(best[k]):
                best[k] = it
        return [best[k] for k in order]

    items = [it for it in (detail or []) if isinstance(it, dict) and it.get("symbol")]
    surges = _dedupe([it for it in items if _fast(it)])
    gaps = _dedupe([it for it in items if not _fast(it)])
    surges.sort(key=lambda it: (_at_dt(it.get("at") or it.get("detected_at"))
                                or datetime.min.replace(tzinfo=KST)))
    latest = surges[-show:]
    out = []
    for it in latest:
        d = _at_dt(it.get("at") or it.get("detected_at"))
        tail = ""
        if d:
            age = max(0, int((when - d).total_seconds() // 60))
            tail = " · %s · %d분 전" % (d.strftime("%H:%M"), age)
        label = esc(sym_label("us", it.get("symbol"), it.get("name") or it.get("company")))
        out.append("  · %s %s%%%s" % (label, fsign(it.get("jump_pct")), esc(tail)))
    shown = len(latest)
    hidden = (max(0, int(expected) - shown) if expected is not None else len(surges) - shown)
    if hidden > 0:
        out.append("  … 외 %d건" % hidden)
    if gaps:
        out.append("  <i>세션갭 표본 %d건은 급등 아님(별도)</i>" % len(gaps))
    return out


def _render_event_block_v2(ev, when, market):
    """이벤트 1건 → 계약 v2 블록(HTML). 계약이 정직하게 그릴 수 없는 종류는 None.

    · 청산 → `shadow_close` (%만, 통화 손익은 만들지 않는다)
    · 진입 → None (원장에 유효창·무효화 조건이 없어 `shadow_signal` 로 지어내지 않는다)
    """
    if NV2 is None or ev.get("kind") != "close":
        return None
    trade = {"symbol": ev.get("symbol"), "name": ev.get("name"),
             "pnl_pct": ev.get("pnl_pct"), "exit_reason": ev.get("exit_reason"),
             "exit_ts": ev.get("exit_ts"), "strict_evidence_id": ev.get("strict_evidence_id")}
    tid = str(ev.get("trade_id") or ev.get("id") or ev.get("symbol") or "event")
    e = NV2.from_close(trade, market=market, version="%s/1" % (ev.get("track") or "track"),
                       event_id="%s:close" % tid, evidence_id="tg:%s" % tid, issued_at=when)
    return NV2.render(e)


def _chunk_v2(events, head, when, market, max_text=MAX_TEXT, per_message=3):
    """계약 블록은 여러 줄이라 길이로 조각을 나눈다. 조각마다 그린 이벤트 키를 돌려준다."""
    blocks = []
    for ev in events:
        blocks.append((_render_event_block_v2(ev, when, market) or _render_event_line(ev), ev))
    parts, cur, keys = [], [], []
    for block, ev in blocks:
        cand = "\n\n".join(cur + [block])
        if cur and (len(cur) >= per_message or len(head) + len(cand) + 2 > max_text):
            parts.append({"text": head + "\n\n" + "\n\n".join(cur), "keys": list(keys)})
            cur, keys = [], []
        cur.append(block)
        if ev.get("key"):
            keys.append(ev["key"])
    if cur:
        parts.append({"text": head + "\n\n" + "\n\n".join(cur), "keys": list(keys)})
    return parts

def _is_session_gap(item):
    basis = str(item.get("basis") or "").lower()
    if basis in ("gaps", "gap", "session_gap"):
        return True
    try:
        return float(item.get("gap_sec") or 0) >= 1800
    except (TypeError, ValueError):
        return False


def cap_warning_once(tracks, state_dir, tg, args):
    """[OVH] 장부 `closed` 창 600 상한 경고 — 트랙당 **하루 1회**만.

    600에 닿으면 청산 목록이 더 이상 자라지 않는다. 종전 코드는 `len(settled)` 증가로
    새 청산을 찾으므로 **그 시점부터 청산 알림이 조용히 멈춘다**(GEN3 600/600 실측,
    ZVOL 160/600). 저널(durable v2)은 키 차이로 계속 잡지만, 장부 창 자체가 밀려나면
    오래된 행을 더 볼 수 없으므로 미리 알린다. 한 회차에 여러 줄을 쏘지 않는다.

    푸시는 **승인 전 기본 OFF**다(2026-12-05). 기본은 내부 원장(`tg_cap_warnings.jsonl`)·
    `track_line` 의 `⚠️창550+` 표시만 남기고 텔레그램으로 보내지 않는다.
    보내려면 `--cap-warning-push` 를 준다.
    """
    state_dir = Path(state_dir)
    path = state_dir / "tg_cap_warnings.json"
    hist = load_json(path, {}) or {}
    today = now_kst().strftime("%Y-%m-%d")
    pushed, rows = [], []
    for tr in tracks or []:
        n = len(tr.get("settled") or [])
        if n < 550:
            continue
        rec = hist.get(tr["track"]) or {}
        rows.append({"track": tr["track"], "closed_len": n,
                     "n_closed": tr.get("n_closed"), "at": now_kst().isoformat(timespec="seconds")})
        if rec.get("last_warn_date") == today:
            continue
        hist[tr["track"]] = {"last_warn_date": today,
                             "at": now_kst().isoformat(timespec="seconds"), "closed_len": n}
        pushed.append(tr)
    if rows:
        save_json(path, hist)                            # 같은 날 재발송 금지의 근거
        try:
            with open(state_dir / "tg_cap_warnings.jsonl", "a", encoding="utf-8") as fh:
                for r in rows:
                    fh.write(json.dumps(r, ensure_ascii=False) + "\n")
        except OSError:
            pass
    if pushed and getattr(args, "cap_warning_push", False) and not getattr(args, "dry_run", False):
        lines = [msg_tag("경고 · 운영", None) + " <b>장부 창 600 상한</b>"]
        for tr in pushed:
            lines.append(f'· {esc(tr["track"])} 창 {len(tr["settled"])}/600 '
                         f'(누적 청산 {tr.get("n_closed")}) — 이 창이 차면 청산 알림 근거가 밀려납니다')
        lines.append("<i>하루 1회 요약 · 내부 원장 tg_cap_warnings.jsonl</i>")
        tg.send("\n".join(lines))
    return [{"track": r["track"], "closed_len": r["closed_len"]} for r in rows]


def track_line(tr):
    """트랙 한 줄: 단타는 승/패·누적 %p, 일봉은 후보·보유·청산."""
    warn = stale_note(tr.get("last_run_at"),
                      DAILY_STALE_MIN if tr["period"] == "daily" else 30)
    cap = ""
    if len(tr.get("settled") or []) >= 550:
        cap = " ⚠️창550+"
    if tr["period"] == "daily":
        base = (f'{esc(tr["track"])} 후보 {tr["signals"]} · 보유 {len(tr["open"])}'
                f' · 청산 {tr["n_closed"]}')
        if tr["n_closed"]:
            base += f' · 평균 {fsign(tr["sum_pnl_pct"] / tr["n_closed"])}%'
        if tr["pending"]:
            base += f' · 대기 {len(tr["pending"])}'
        return "· " + base + warn + cap
    base = (f'{esc(tr["track"])} {tr["wins"]}승{tr["losses"]}패 '
            f'{fsign(tr["sum_pnl_pct"])}%p')          # [OVH] 합계는 %p(퍼센트포인트)
    extra = []
    if tr["n_closed"]:
        extra.append(f'건당 {fsign(tr["sum_pnl_pct"] / tr["n_closed"])}%')
    if tr["open"]:
        extra.append(f'보유 {len(tr["open"])}')
    if tr["pending"]:
        extra.append(f'대기 {len(tr["pending"])}')
    if tr["no_fill"]:
        extra.append(f'미체결 {tr["no_fill"]}')
    if extra:
        base += " · " + " · ".join(extra)
    return "· " + base + warn + cap


# ---------------------------------------------------------------- 시장 보고
def build_market_report(market, report, tracks, events, when, head_kind=None,
                        notif_v2=False):
    cfg = MARKETS[market]
    ts = report.get("timestamp") or when.strftime("%Y-%m-%d %H:%M KST")
    burst = cfg.get("surge_burst") or 6
    new_surge = report.get("new_surges_since_last_report") or 0
    kind = head_kind or ("속보" if new_surge >= burst else "정기")
    head = f'{msg_tag(kind, market)} <b>{esc(ts)}</b>'
    lines = [head]
    if cfg["note"]:
        lines.append(f'<i>{esc(cfg["note"])}</i>')
    lines.append("")

    if market == "posid":
        return build_posid_report(report, when)

    new_surges = report.get("new_surges_since_last_report")
    total_surges = report.get("total_surge_samples")
    surge_bits = []
    if new_surges is not None:
        surge_bits.append(f'신규 {max(0, int(new_surges))}건')
    if total_surges is not None:
        surge_bits.append(f'누적 {fnum(total_surges)}건')
    if surge_bits:
        lines.append("급등: " + " · ".join(surge_bits))
    if report.get("new_session_gap_samples"):
        lines.append(f'세션 갭 표본: 신규 {fnum(report.get("new_session_gap_samples"))}건')

    if market == "upbit":
        stats = report.get("stats") or {}
        pnl = stats.get("total_pnl_krw")
        pnl_txt = f'{pnl:+,}원' if isinstance(pnl, (int, float)) else "-"
        lines.append(
            f'모의투자: {fnum(stats.get("wins"))}승 {fnum(stats.get("losses"))}패 {pnl_txt}'
            f' · 보유 {len(report.get("open_positions") or [])}'
        )
        for pos in (report.get("open_positions") or [])[:4]:
            lines.append(
                f'  · {esc(pos.get("name") or pos.get("market"))} '
                f'{fsign(pos.get("unrealized_pct"))}%'
            )
        for tr in (report.get("closed_now") or [])[:4]:
            lines.append(
                f'  🔻 청산 {esc(tr.get("name") or tr.get("market"))} '
                f'{fsign(tr.get("pnl_pct"))}% ({esc(tr.get("reason"))})'
            )
        for tr in (report.get("entered_now") or [])[:4]:
            lines.append(
                f'  🔺 진입 {esc(tr.get("name") or tr.get("market"))} '
                f'@{price_str(tr.get("entry_price"))}'
            )
    elif market == "kr":
        bits = []
        if report.get("universe_size"):
            bits.append(f'풀 {fnum(report.get("universe_size"))}종목')
        topup = report.get("realtime_topup") or {}
        if topup.get("naver_symbols_with_bars") is not None:
            bits.append(f'실시간 보강 {fnum(topup.get("naver_symbols_with_bars"))}')
        if bits:
            lines.append(" · ".join(bits))
    elif market == "us":
        bits = [f'풀 {fnum(report.get("universe_size"))}종목']
        if report.get("universe_base"):
            bits.append(f'기준 {fnum(report.get("universe_base"))}'
                        f' + 동적 {fnum(report.get("universe_dynamic_actives"))}')
        if report.get("universe_stale"):
            bits.append("⚠️유니버스 재구성 실패")
        lines.append(" · ".join(bits))
        lines.extend(us_surge_lines(report.get("new_surges_detail"), when,
                                    expected=report.get("new_surges_since_last_report")))

    db = report.get("db_1m_summary") or {}
    db_bits = []
    if db.get("total_candles") is not None:
        db_bits.append(f'{fnum(db.get("total_candles"))}봉')
    if db.get("symbols_with_data") is not None:
        db_bits.append(f'{fnum(db.get("symbols_with_data"))}종목')
    if db.get("total_krw_markets"):
        db_bits.append(f'{fnum(db.get("total_krw_markets"))}마켓')
    if db.get("completed_full_cycles") is not None:
        db_bits.append(f'{fnum(db.get("completed_full_cycles"))}바퀴')
    err = db.get("fetch_errors", db.get("fetch_errors_count"))
    if err is not None:
        db_bits.append(f'오류 {fnum(err)}')
    # 94차: 야후 404 격리 — 오류 0 이 '모든 종목 정상'을 뜻하지 않도록 격리 수도 함께 적는다.
    qn = db.get("fetch_quarantined")
    if qn:
        db_bits.append(f'격리 {fnum(qn)}')
    if db.get("markets_this_run") is not None:
        db_bits.append(f'회차 {fnum(db.get("markets_this_run"))}마켓')
    if db_bits:
        lines.append("DB: " + " · ".join(db_bits))

    if events:
        lines.append("")
        lines.append("<b>새 체결·청산</b>")
        if notif_v2 and NV2 is not None:
            room, shown = 2600 - len("\n".join(lines)), 0
            for _ev in events:
                _b = _render_event_block_v2(_ev, when, market) or _render_event_line(_ev)
                if shown and len(_b) + 1 > room:
                    break
                lines.append(_b)
                room -= len(_b) + 1
                shown += 1
            if shown < len(events):
                lines.append("… 외 %d건" % (len(events) - shown))
        else:
            lines.extend(event_lines(events))

    if tracks:
        lines.append("")
        lines.append("<b>전진검증</b>")
        lines.extend(track_line(tr) for tr in tracks)

    return "\n".join(lines)


# ---------------------------------------------------------------- 일일결산 직송(0원)
DAILY_GATE_SEND = ("daily_due", "postclose_due", "us_daily", "us_daily_pending")
DAILY_MD_KEY = {"upbit": "up", "kr": "kr", "us": "us"}


def build_daily_digest(market, report, tracks, events, when, reason):
    """일일결산을 AI 없이 텔레그램으로 직송할 때의 본문(장부·DB·재탐색 요약).

    AI 결산 회차가 하던 '오늘의 성적 + 다음 판단 근거'를 파이썬이 만들 수 있는
    숫자(전진검증 장부·모의투자 장부·수집 현황·research/.daily 요약)로 채운다.
    해석·제안이 필요한 심층 리뷰는 텔레그램 문구로 대신하지 않고 AI 폴백에 맡긴다.
    """
    lines = [build_market_report(market, report, tracks, events, when, head_kind="일일결산"), ""]

    # 오늘 급등(+5% 이상) 표본 — 장부와 별개로 수집기가 남긴다.
    try:
        st = surge_today(market, when)
        if st.get("total"):
            top = " · ".join(f'{esc(n)} {fsign(j)}%' for j, n, _ in st["top"])
            lines.append(f'오늘 급등: +5% {fnum(st["n5"])}건 / 전체 {fnum(st["total"])}건'
                         + (f' (최대 {top})' if top else ""))
    except Exception:
        pass

    key = DAILY_MD_KEY.get(market)
    if key:
        md = RESEARCH_DIR / ".daily" / ("%s_latest.md" % key)
        lines.append("")
        lines.append("<b>일일 재탐색 요약</b>")
        lines.extend(parse_daily_md(key, "폭등공식·5대기법"))
        try:
            md_day = datetime.fromtimestamp(md.stat().st_mtime, KST).strftime("%Y-%m-%d")
            if md_day != when.strftime("%Y-%m-%d"):
                lines.append(f'  ⚠️ 요약이 {md_day} 기준입니다(오늘 갱신 없음)')
        except OSError:
            pass

    lines.append("")
    lines.append(f'<i>일일결산 파이썬 직송(AI 0원) · 사유 {esc(reason)} · '
                 f'{when.strftime("%Y-%m-%d %H:%M")} KST</i>')
    return "\n".join(lines)


def build_posid_report(report, when):
    items = report.get("new_items") or []
    ts = report.get("timestamp") or when.strftime("%Y-%m-%d %H:%M KST")
    lines = [f'{msg_tag("속보", "posid")} <b>새 소식 {len(items)}건</b>',
             f'<i>{esc(ts)} 기준</i>', ""]
    for idx, item in enumerate(items[:6], 1):
        title = (item.get("title") or "").strip()
        if len(title) > 140:
            title = title[:137] + "…"
        lines.append(f'{idx}. <b>{esc(title)}</b>')
        meta = [item.get("source") or "", item.get("pubDate") or ""]
        meta = [m for m in meta if m]
        if meta:
            lines.append(f'   <i>{esc(" · ".join(meta))}</i>')
        if item.get("link"):
            lines.append(f'   {esc(item["link"])}')
    if len(items) > 6:
        lines.append(f'… 외 {len(items) - 6}건')
    if "이전" in " ".join((i.get("title") or "") for i in items):
        lines.append("")
        lines.append("➡️ '이전' 관련 표현이 포함된 제목이 있습니다.")
    return "\n".join(lines)


# ---------------------------------------------------------------- 아침 브리핑
def weather_lines():
    """아침 브리핑 날씨: 세종·대전을 한 번의 요청으로 받아 1줄씩.

    정욱님 요청(2026-11-18)으로 서울 대신 세종·대전 기준이다.
    """
    regions = (("세종", 36.4800, 127.2890), ("대전", 36.3504, 127.3845))
    lats = ",".join(str(r[1]) for r in regions)
    lons = ",".join(str(r[2]) for r in regions)
    url = ("https://api.open-meteo.com/v1/forecast"
           f"?latitude={lats}&longitude={lons}"
           "&current=temperature_2m,apparent_temperature,weather_code"
           "&daily=weather_code,temperature_2m_min,temperature_2m_max,"
           "precipitation_probability_max&timezone=Asia%2FSeoul&forecast_days=1")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "PickleBriefing/1.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read(300_000).decode("utf-8", "replace"))
        if isinstance(data, dict):          # 좌표 1개면 객체로 온다
            data = [data]
        out = []
        for (name, _, _), item in zip(regions, data):
            cur = item.get("current") or {}
            day = item.get("daily") or {}
            code = cur.get("weather_code")
            desc = WMO_KO.get(code if isinstance(code, int) else -1, "―")
            bits = [f'{desc} {fnum(cur.get("temperature_2m"), 1)}°C']
            if cur.get("apparent_temperature") is not None:
                bits.append(f'체감 {fnum(cur.get("apparent_temperature"), 1)}')
            lo = (day.get("temperature_2m_min") or [None])[0]
            hi = (day.get("temperature_2m_max") or [None])[0]
            if lo is not None and hi is not None:
                bits.append(f'{fnum(lo, 1)}/{fnum(hi, 1)}°C')
            pop = (day.get("precipitation_probability_max") or [None])[0]
            if pop is not None:
                bits.append(f'강수 {fnum(pop)}%')
            out.append(f"🌤 {name}: " + " · ".join(bits))
        if out:
            return out
    except Exception:
        pass
    return ["🌤 세종·대전: 날씨 조회 실패(다음 브리핑에서 재시도)"]


def track_holdings(positions, track=None):
    """보유 종목을 '이름(코드)(+x.x%)' 또는 '이름(코드)→청산예정일' 형태로."""
    bits = []
    for pos in positions[:6]:
        label = sym_label(track or pos.get("track") or pos.get("strategy"),
                          pos.get("symbol"), pos.get("name"))
        pct = pos.get("unrealized_pct")
        target = pos.get("exit_date") or pos.get("exit_target_est")
        if pct is not None:
            label += f'({fsign(pct)}%)'
        elif target:
            label += f'(→{str(target)[5:10]})'
        bits.append(label)
    return bits


def build_morning(now):
    """아침 브리핑: 간밤 미국장 → 오늘 한국장 대기/보유 → 업비트 보유 → 세종·대전 날씨."""
    sys.path.insert(0, str(RESEARCH_DIR))
    status = {}
    try:
        import export_dashboard_json as edj  # noqa: E402  (대시보드와 같은 숫자)
        status = edj.build_status(WORKSPACE)
    except Exception:
        status = {}

    def market(key):
        return (status.get("markets") or {}).get(key) or {}

    def tracks(key):
        return load_tracks(WORKSPACE / MARKETS[key]["state"], key)

    lines = [f'{msg_tag("아침 브리핑 · 08:30")} '
             f'<b>{esc(now.strftime("%m/%d"))} ({WEEKDAYS[now.weekday()]})</b>',
             ""]

    us = market("us")
    us_surge = us.get("surges") or {}
    lines.append("🇺🇸 <b>간밤 미국장</b>")
    bits = []
    if us.get("universe"):
        bits.append(f'풀 {fnum(us.get("universe"))}종목')
    if us.get("candles_1m"):
        bits.append(f'DB {fnum(us.get("candles_1m"))}봉')
    if us_surge.get("total") is not None:
        bits.append(f'급등 표본 {fnum(us_surge.get("total"))}건'
                    f'(+5% {fnum(us_surge.get("ge5_pct"))})')
    if us.get("collector_errors") is not None:
        bits.append(f'수집 오류 {fnum(us.get("collector_errors"))}')
    if bits:
        lines.append("· " + " · ".join(bits))
    if us.get("last_fetched_at"):
        lines.append(f'· 마지막 수집 {esc(us.get("last_fetched_at"))[11:16]}')
    us_tracks = tracks("us")
    lines.extend(track_line(tr) for tr in us_tracks)
    if not us_tracks:
        lines.append("· (미국 트랙 장부 없음)")

    lines.append("")
    lines.append("🇰🇷 <b>오늘 한국장</b> (09:00 개장)")
    kr_tracks = tracks("kr")
    for tr in kr_tracks:
        if tr["period"] != "daily":
            continue
        label = esc(tr["track"])
        open_bits = track_holdings(tr["open"], tr["track"])
        pend = [sym_label(tr["track"], p.get("symbol"), p.get("name")) for p in tr["pending"]][:4]
        bits = [f'보유 {len(tr["open"])}', f'후보 {tr["signals"]}', f'청산 {tr["n_closed"]}']
        lines.append(f'· {label} ' + " · ".join(bits) + stale_note(tr.get("last_run_at"), 600))
        if open_bits:
            lines.append("   보유: " + ", ".join(esc(b) for b in open_bits))
        if pend:
            lines.append("   대기: " + ", ".join(esc(p) for p in pend))
    intraday = [tr for tr in kr_tracks if tr["period"] != "daily"]
    lines.extend(track_line(tr) for tr in intraday)
    if not kr_tracks:
        lines.append("· (한국 트랙 장부 없음)")

    lines.append("")
    lines.append("🪙 <b>업비트</b>")
    portfolio = load_json(WORKSPACE / MARKETS["upbit"]["state"] / "portfolio.json", {}) or {}
    pstats = portfolio.get("stats") or {}
    pnl = pstats.get("total_pnl_krw")
    lines.append(f'· 모의투자 {fnum(pstats.get("wins"))}승 {fnum(pstats.get("losses"))}패 '
                 f'{(f"{pnl:+,}원" if isinstance(pnl, (int, float)) else "-")}'
                 f' · 보유 {len(portfolio.get("open_positions") or [])}')
    open_pos = portfolio.get("open_positions") or []
    if open_pos:
        lines.append("   " + ", ".join(
            f'{esc(p.get("name") or p.get("market"))}({fsign(p.get("unrealized_pct"))}%)'
            for p in open_pos[:5]))
    up = market("upbit")
    if up.get("candles_1m"):
        lines.append(f'· DB {fnum(up.get("candles_1m"))}봉 · 급등 표본 '
                     f'{fnum((up.get("surges") or {}).get("total"))}건'
                     f'(+5% {fnum((up.get("surges") or {}).get("ge5_pct"))})')
    for tr in tracks("upbit")[:3]:
        lines.append(track_line(tr))

    lines.append("")
    lines.extend(weather_lines())
    return "\n".join(lines)


# ---------------------------------------------------------------- 검수용 현황팩
# GPT가 매일 06:00에 받아 '기술·투자 검수'를 하는 팩. 숫자 + 방법론 + 전략 규칙을
# 함께 담아, 이 팩만 붙여넣어도 맥락 없이 검수할 수 있게 만든다.
STRATEGY_DOC = {
    "UPBIT_S1": ("업비트 1분봉: 5분 거래량 3배·5분 +0.5%·양봉 3개 → 5분 확인 뒤 다음 봉 시가 진입",
                 "-2% 손절 선판정/+5% 익절/30분 만기", "0.30%"),
    "UPBIT_GEN2": ("60분 -2% 이상 하락 & 60분 거래대금 1천만~1억원(낙폭 되돌림 매수) → 다음 봉 시가",
                   "120분 고정청산(익절·손절 없음)", "0.20%"),
    "UPBIT_GEN3": ("UP_MR120: 당일 레인지 하단 15% 이내(종가-저가/고-저≤0.15) & 60분 -1.5% 이하 "
                   "& 60분 거래대금 1천만↑, 종목별 30분 쿨다운 → 다음 봉 시가",
                   "120분 고정청산", "0.20%"),
    "KR_S3": ("한국 1분봉: 60분 +3% 뒤 10분 -0.5% 눌림 & 2분 +0.6% 반등 & 2분 거래량 2.5배 → 5분 확인 뒤 다음 봉 시가",
              "-2% 손절 선판정/+5% 익절/30분 만기", "0.41%(수수료 0.015%+거래세 0.18%+슬리피지 0.2%)"),
    "US_S3": ("미국 1분봉: 같은 S3 규칙. 프리·애프터마켓 신호는 recommendable=false로 기록",
              "-2%/+5%/30분 만기", "0.20%"),
    "UP_ZVOL_GATE": ("업비트 1분봉: 거래대금 5분 Z ≥2.5 & 5분 +1% & 60분 거래대금 ≥10억 & 가격 ≥10원"
                     " → 종목당 30분 쿨다운, 하루 10건 FIFO, 다음 봉 시가",
                     "+5%/-3%/최대 60분", "0.30%(수수료 0.05%×2+슬리피지 0.10%×2)"),
    "US_WAVE_RANK": ("미국 1분봉: ACCEL(5분 +2% & 직전 15분 대비 2배) & 정규장 & 60분 $100k↑ "
                     "→ 동결 파형 템플릿(k=5) 점수 ≥ 동결 문턱 → 하루 5건 예산, 다음 봉 시가",
                     "+5%/-3%/최대 60분", "0.20%"),
    "US_GEN16": ("ATR60/가격 ≥0.60% & 60분 거래대금 ≥ 직전 60분 & 시장 60분 중앙수익률 ≤ -0.38%"
                 "(역추세 반등) → 30분 쿨다운 뒤 다음 봉 시가",
                 "+5%/-3%/최대 60분", "0.20%"),
    "KR_S16": ("일봉: 시총 1,000억↑ · 종가≥20일선 · 10일 고점 대비 -3~-10% 눌림 · 외국인 5일 누적 "
               "순매수강도 f5>0 → f5 내림차순 하루 최대 3종목(동시 10, 종목당 자본 10%), 다음 거래일 종가 진입",
               "진입일+20거래일 종가 청산(손절 없음)", "0.41%"),
    "KR_VCP": ("일봉 VCP: 추세(종가>50>150>200일선·200일선 상승·52주고점 75%↑) + 수축(20일 변동성/60일≤0.80, "
               "5일 거래량/50일≤0.95) + 돌파(20일 고점 & 거래량 1.5배) → 다음 거래일 시가",
               "2.5×ATR14 트레일링 손절 · 최대 60거래일", "0.41%"),
}
SOURCE_DOC = {
    "kr": ("네이버 marketValue 페이지네이션(KOSPI·KOSDAQ 약 3,150종목) + 야후 1분봉 증분(period1=마지막 봉-2분, "
           "야후는 약 20분 지연) + 네이버 실시간 보강 최대 170종목(보유·대기→급등→거래대금 순) · "
           "5분 실행에 약 2,000종목 순환 → 종목별 20~40분 주기, 실시간 최신은 170종목뿐"),
    "us": ("나스닥 스크리너 재구성 1,400종목(시총 상위 1,100+달러거래대금 300, $1미만·ETF·워런트 제외) + "
           "야후 당일 활발 100종목 = 최대 1,500종목 · 프리·정규·애프터(월 18:00~토 10:15 KST) · "
           "32초 예산에 250종목 → 1바퀴 약 40분"),
}


UPBIT_ACTION_DIR = WORKSPACE / "scheduled-actions" / "📈-업비트-모의투자-분석"


def _upbit_check_setting(name):
    """upbit/check.sh의 실제 설정값(숫자)을 읽는다 — 문구에 상수를 박지 않기 위한 것."""
    try:
        text = (UPBIT_ACTION_DIR / "check.sh").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    m = re.search(r"^\s*%s\s*=\s*([0-9]+(?:\.[0-9]+)?)" % re.escape(name), text, re.M)
    if not m:
        return None
    try:
        return float(m.group(1))
    except ValueError:
        return None


def _upbit_interval_min():
    """action.md frontmatter의 every("5m"/"1h")를 분으로."""
    try:
        text = (UPBIT_ACTION_DIR / "action.md").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    m = re.search(r"^\s*every:\s*[\"']?([0-9]+)\s*([mh])", text, re.M)
    if not m:
        return None
    value = int(m.group(1))
    return value * 60 if m.group(2) == "h" else value


def upbit_market_count(market_info, state_dir):
    """감시 마켓 수 — 대시보드 status 실값 우선, 없으면 DB fetch_log 실측."""
    for key in ("universe", "symbols_with_candles"):
        value = (market_info or {}).get(key)
        if isinstance(value, (int, float)) and value > 0:
            return int(value)
    try:
        conn = sqlite3.connect("file:%s?mode=ro" % (Path(state_dir) / "upbit_1m.db"),
                               uri=True, timeout=5)
        try:
            return conn.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        finally:
            conn.close()
    except Exception:
        return None


def source_doc_upbit(now, market_info):
    """업비트 수집 설명 — check.sh 설정·장부 실측으로 매번 새로 만든다.

    (2026-11-19 수리: '15초 예산 · 회차 37~41마켓 · 302마켓 40분' 같은 옛 상수가
    check.sh 실값(45초·회차 300마켓·매 5분 전수)과 어긋나 GPT 검수 전제를 틀리게 했다.)
    """
    state_dir = WORKSPACE / MARKETS["upbit"]["state"]
    budget = _upbit_check_setting("CANDLE_TIME_BUDGET_SEC")
    interval = _upbit_interval_min()
    markets_n = upbit_market_count(market_info, state_dir)
    cursor = load_json(state_dir / "collector_cursor.json", {}) or {}
    per_run = cursor.get("last_batch_processed")
    priority = cursor.get("last_priority_fetched")
    bits = ["Upbit 공개 API /v1/candles/minutes/1",
            "KRW 마켓 전 종목(유의종목·스테이블 제외, BTC/USDT 제외)",
            "증분 수집(count=마지막 봉 이후 경과분+3, keep-alive)"]
    if budget is not None:
        bits.append("%d초 예산" % round(budget))
    if isinstance(per_run, int) and per_run > 0:
        bits.append("회차 실측 %d마켓" % per_run)
        if isinstance(priority, int) and priority > 0:
            bits.append("핫 우선 %d" % priority)
    if markets_n:
        bits.append("%d마켓" % markets_n)
        if isinstance(per_run, int) and per_run > 0:
            if per_run >= markets_n * 0.9:
                bits.append("매 %d분 회차에 전 종목 수집" % interval if interval
                            else "매 회차 전 종목 수집")
            elif interval:
                bits.append("1바퀴 약 %d분" % round(markets_n / float(per_run) * interval))
    last = cursor.get("last_run_at")
    if last:
        bits.append("마지막 수집 %s" % hhmm(last))
    return " · ".join(bits)


def source_doc(key, now, market_info):
    """시장별 수집 설명. 업비트는 실값으로 생성하고 나머지는 정적 문서."""
    if key == "upbit":
        return source_doc_upbit(now, market_info)
    return SOURCE_DOC.get(key, "-")


def heartbeat_stats(path, now, hours=24):
    """check_heartbeat.log(시각<TAB>상태<TAB>소요초)에서 최근 N시간 실행률·공백을 센다."""
    rows = []
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except (FileNotFoundError, OSError):
        return None
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        dt = parse_ts(parts[0].replace(" KST", ""))
        if dt:
            rows.append((dt, parts[1]))
    if not rows:
        return None
    cutoff = now - timedelta(hours=hours)
    recent = [r for r in rows if r[0] >= cutoff]
    if not recent:
        return None
    # 로그가 24시간보다 짧으면 '관측된 구간'만으로 실행률을 낸다(거짓 경보 방지)
    window_start = max(cutoff, recent[0][0])
    window_min = max(5.0, (now - window_start).total_seconds() / 60.0)
    expected = max(1, int(window_min / 5.0))
    gaps = 0
    for prev, cur in zip(recent, recent[1:]):
        if (cur[0] - prev[0]) > timedelta(minutes=15):
            gaps += 1
    return {
        "n": len(recent),
        "expected": expected,
        "rate": round(min(100.0, len(recent) / expected * 100.0), 1),
        "gaps": gaps,
        "since": window_start,
        "last": rows[-1][0],
    }


def in_session(key, now):
    hm = (now.hour, now.minute)
    wd = now.weekday()
    if key == "upbit":
        return True
    if key == "kr":
        return wd < 5 and ((9, 0) <= hm <= (15, 45))
    return ((wd == 0 and hm >= (18, 0))
            or (1 <= wd <= 4 and (hm <= (10, 15) or hm >= (18, 0)))
            or (wd == 5 and hm <= (10, 15)))


def db_freshness(state_dir, db_name, now):
    """fetch_log의 종목별 last_fetched_at으로 p50 지연·15/60분 이내 비율을 낸다."""
    path = Path(state_dir) / db_name
    if not path.exists():
        return None
    try:
        conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
        try:
            rows = conn.execute(
                "SELECT last_fetched_at FROM fetch_log WHERE last_fetched_at IS NOT NULL"
            ).fetchall()
        finally:
            conn.close()
    except Exception:
        return None
    ages = []
    for (value,) in rows:
        dt = parse_ts(value)
        if dt:
            ages.append(max(0.0, (now - dt).total_seconds() / 60.0))
    if not ages:
        return None
    ages.sort()
    n = len(ages)
    return {
        "n": n,
        "p50": ages[n // 2],
        "le15": sum(1 for a in ages if a <= 15) / n * 100.0,
        "le60": sum(1 for a in ages if a <= 60) / n * 100.0,
    }


def script_hashes():
    """핵심 스크립트 SHA256 앞 8자리 — 어떤 코드 버전이 이 숫자를 만들었는지 표시."""
    targets = (
        ("chk:up", "scheduled-actions/📈-업비트-모의투자-분석/check.sh"),
        ("chk:upft", "scheduled-actions/📊-업비트-전진검증-채점/check.sh"),
        ("chk:kr", "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh"),
        ("chk:us", "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh"),
        ("chk:posid", "scheduled-actions/🏛️-우체국금융개발원-이전-감시/check.sh"),
        ("ft", "research/forward_tracker.py"),
        ("ft:s16", "research/forward_tracker_kr_s16.py"),
        ("ft:vcp", "research/forward_tracker_kr_vcp.py"),
        ("export", "research/export_dashboard_json.py"),
        ("tg", "research/telegram_reporter.py"),
    )
    out = []
    for label, rel in targets:
        try:
            digest = hashlib.sha256((WORKSPACE / rel).read_bytes()).hexdigest()[:8]
            out.append(f'{label} {digest}')
        except OSError:
            out.append(f'{label} n/a')
    return out


def public_status_age(now):
    """공개 대시보드 status.json의 generated_at·나이(워치독이 보는 것과 같은 파일)."""
    try:
        req = urllib.request.Request(
            "https://mju1417-max.github.io/market-dashboard/data/status.json?audit=%d" % int(now.timestamp()),
            headers={"User-Agent": "PickleAuditPack/1.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read(3_000_000).decode("utf-8", "replace"))
        gen = parse_ts(data.get("generated_at"))
        age = (now - gen).total_seconds() / 60.0 if gen else None
        return {"generated_at": data.get("generated_at_display") or data.get("generated_at"), "age": age}
    except Exception:
        local = load_json(WORKSPACE / "dashboard-repo" / "data" / "status.json", {}) or {}
        gen = parse_ts(local.get("generated_at"))
        age = (now - gen).total_seconds() / 60.0 if gen else None
        return {"generated_at": local.get("generated_at_display") or local.get("generated_at"),
                "age": age, "local": True}


def watchdog_line(now):
    """외부 감시: GitHub Actions 워크플로 최근 실행 + 로컬 정지 감시 관측."""
    bits = []
    try:
        token = (RESEARCH_DIR / ".dashboard_pat").read_text(encoding="utf-8").strip()
        url = ("https://api.github.com/repos/mju1417-max/market-dashboard/actions/workflows/"
               "watchdog.yml/runs?per_page=1")
        req = urllib.request.Request(url, headers={
            "Authorization": "Bearer " + token,
            "Accept": "application/vnd.github+json",
            "User-Agent": "PickleAuditPack/1.0",
        })
        with urllib.request.urlopen(req, timeout=5) as resp:
            runs = (json.loads(resp.read(300_000).decode("utf-8", "replace")).get("workflow_runs") or [])
        if runs:
            run = runs[0]
            created = parse_ts(run.get("created_at"))
            age = (now - created).total_seconds() / 60.0 if created else None
            bits.append(f'워크플로 {run.get("conclusion") or run.get("status")}'
                        + (f'({age:.0f}분 전)' if age is not None else ''))
        else:
            bits.append("워크플로 실행 기록 없음")
    except Exception:
        bits.append("워크플로 조회 실패")
    local = load_json(WORKSPACE / "scheduled-actions" / "🛡️-파이프라인-정지-감시"
                      / "state" / "last_check.json", {}) or {}
    if local.get("checked_at"):
        age = None
        dt = parse_ts(local.get("checked_at"))
        if dt:
            age = (now - dt).total_seconds() / 60.0
        bits.append(f'로컬감시 {local.get("result") or "-"}'
                    + (f'(status.json {local.get("age_min")}분)' if local.get("age_min") is not None else '')
                    + (f' 관측 {age:.0f}분 전' if age is not None else ''))
    return " · ".join(bits)


def track_metrics(tr):
    """트랙 한 줄에 필요한 계산: PF(전진)·평균/중앙 체결지연·최근 청산·스킵."""
    settled = tr["settled"]
    pnl = [float(t.get("pnl_pct") or 0.0) for t in settled]
    gains = sum(p for p in pnl if p > 0)
    losses = -sum(p for p in pnl if p < 0)
    pf = (gains / losses) if losses > 0 else (None if not gains else float("inf"))
    delays = [float(t.get("entry_delay_sec")) for t in tr["settled"] + tr["open"]
              if isinstance(t.get("entry_delay_sec"), (int, float))]
    delays.sort()
    delay_txt = None
    if delays:
        mean = sum(delays) / len(delays)
        med = delays[len(delays) // 2]
        delay_txt = f'지연 p50 {med:.0f}s/평균 {mean:.0f}s'
    return {"pf": pf, "delay": delay_txt, "recent": settled[-2:], "n": len(settled)}


def parse_daily_md(key, label, limit_chars=260):
    """research/.daily/{key}_latest.md → 폭등공식·OOS·기대값 요약 줄."""
    path = RESEARCH_DIR / ".daily" / ("%s_latest.md" % key)
    if not path.exists():
        return [f'· {label}: 재탐색 기록 없음']
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return [f'· {label}: 읽기 실패']
    stamp = datetime.fromtimestamp(path.stat().st_mtime, KST).strftime("%m-%d %H:%M")
    out = [f'▸ {label} (md {stamp})']
    picked = 0
    for line in text.splitlines():
        raw = line.strip()
        if not raw:
            continue
        if raw.startswith("- 폭등공식 선택") or raw.startswith("- 5대기법 OOS 통과") \
                or raw.startswith("- 신규 통과") or raw.startswith("- 직전 선택") \
                or raw.startswith("- 판정") or raw.startswith("- **"):
            out.append("  " + raw.lstrip("- ").replace("**", "")[:limit_chars])
            picked += 1
            if picked >= 6:
                break
    if picked == 0:
        out.append("  " + " / ".join(
            l.strip().lstrip("#").strip() for l in text.splitlines() if l.strip())[:limit_chars])
    return out


def surge_today(key, now):
    """오늘(KST) +5% 이상 급등 건수와 대표 종목 TOP3."""
    raw = load_json(WORKSPACE / MARKETS[key]["state"] / "surge_patterns.json", {}) or {}
    today = now.strftime("%Y-%m-%d")
    items = []
    for s in (raw.get("surges") or []):
        if not isinstance(s, dict):
            continue
        detected = s.get("detected_at") or ""
        if not detected.startswith(today):
            continue
        jump = s.get("jump_pct_since_prev")
        if not isinstance(jump, (int, float)):
            continue
        name = sym_label(key, s.get("symbol") or s.get("code") or s.get("market"),
                         s.get("name"))
        items.append((float(jump), name, detected[11:16]))
    big = [i for i in items if i[0] >= 5.0]
    top = sorted(big or items, key=lambda x: -x[0])[:3]
    return {"n5": len(big), "total": len(items), "top": top, "date": today}


def all_tracks_now():
    """세 시장 state/의 forward_trades*.json을 모두 읽어 한 목록으로(대시보드·검수팩 공용)."""
    tracks = []
    for key in ("upbit", "us", "kr"):
        tracks.extend(load_tracks(WORKSPACE / MARKETS[key]["state"], key))
    return tracks


def build_audit_blocks(now):
    """섹션 블록 목록. 이후 3800자 단위로 2개 메시지로 나눈다."""
    sys.path.insert(0, str(RESEARCH_DIR))
    status = {}
    try:
        import export_dashboard_json as edj  # noqa: E402
        status = edj.build_status(WORKSPACE)
    except Exception:
        status = {}
    markets = status.get("markets") or {}
    blocks = []

    # ── ① 수집 방식과 한계 ────────────────────────────────────────────────
    lines = ["<b>① 수집 방식 · 신선도 한계</b>"]
    for key, label in (("upbit", "업비트"), ("kr", "한국주식"), ("us", "미국주식")):
        lines.append(f'· {label}: {source_doc(key, now, markets.get(key) or {})}')
    blocks.append("\n".join(lines))

    # ── ② 데이터·인프라 무결성 ────────────────────────────────────────────
    lines = ["<b>② 데이터·인프라 무결성</b>"]
    for key, label, db in (("upbit", "업비트", "upbit_1m.db"), ("kr", "한국주식", "kr_1m.db"),
                           ("us", "미국주식", "us_1m.db")):
        m = markets.get(key) or {}
        bits = [f'봉 {fnum(m.get("candles_1m"))}', f'종목 {fnum(m.get("symbols_with_candles"))}',
                f'감시 {fnum(m.get("universe"))}']
        if m.get("fetch_rows") is not None and m.get("fetch_ok") is not None:
            bits.append(f'fetch_log 오류 {int(m["fetch_rows"]) - int(m["fetch_ok"])}')
        fr = db_freshness(WORKSPACE / MARKETS[key]["state"], db, now)
        if fr:
            if in_session(key, now):
                bits.append(f'신선도 ≤15m {fr["le15"]:.0f}%/≤60m {fr["le60"]:.0f}% · p50 {fr["p50"]:.0f}분')
            else:
                bits.append(f'장외(마지막 수집 p50 {fr["p50"]:.0f}분 전)')
        lines.append(f'· {label}: ' + " · ".join(bits))
    for key, label in (("upbit", "업비트"), ("kr", "한국주식"), ("us", "미국주식")):
        hb = heartbeat_stats(WORKSPACE / MARKETS[key]["state"] / "check_heartbeat.log", now)
        if not hb:
            lines.append(f'· 하트비트 {label}: 기록 없음')
            continue
        cnt = (f'{hb["n"]}회' if hb["n"] >= hb["expected"] else f'{hb["n"]}/{hb["expected"]}회')
        lines.append(f'· 하트비트 {label}: {cnt}({hb["rate"]}%) · 관측 {hb["since"].strftime("%m-%d %H:%M")}~'
                     f' · 15분+ 공백 {hb["gaps"]}회 · 마지막 {hb["last"].strftime("%H:%M")}')
    hb_ft = heartbeat_stats(WORKSPACE / "scheduled-actions" / "📊-업비트-전진검증-채점"
                            / "state" / "check_heartbeat.log", now)
    if hb_ft:
        cnt_ft = (f'{hb_ft["n"]}회' if hb_ft["n"] >= hb_ft["expected"]
                  else f'{hb_ft["n"]}/{hb_ft["expected"]}회')
        lines.append(f'· 하트비트 업비트채점: {cnt_ft}({hb_ft["rate"]}%)'
                     f' · 15분+ 공백 {hb_ft["gaps"]}회 · 마지막 {hb_ft["last"].strftime("%H:%M")}')
    else:
        lines.append("· 하트비트 업비트채점: 기록 없음(📊-업비트-전진검증-채점 액션 미등록/중지 의심)")
    st = public_status_age(now)
    lines.append(f'· 공개 status.json: {esc(st.get("generated_at") or "-")}'
                 + (f' ({st["age"]:.0f}분 전)' if st.get("age") is not None else '')
                 + (" · 로컬 사본" if st.get("local") else ''))
    lines.append("· 코드 SHA256(앞8): " + " · ".join(script_hashes()))
    lines.append("· 외부 감시: " + watchdog_line(now))
    blocks.append("\n".join(lines))

    # ── ③ 분석 파이프라인 ────────────────────────────────────────────────
    blocks.append("\n".join([
        "<b>③ 분석 파이프라인</b>",
        "· surge_miner: 실제 +5% 급등 사례를 역추적해 '직전 조건'의 반복 공식을 탐색(Train/Test 분리, "
        "Test 30건 미만은 채택 금지).",
        "· strategy_lab: 1분봉 시간분할 IS/OOS 재채점 + 왕복비용 차감(업비트 0.20%·한국 0.41%·미국 0.20%) "
        "· 기준선(f30) 대비 초과수익만 채택.",
        "· daily_rerun: 위 두 개를 하루 1회 시장별로 실행해 research/.daily/{시장}_latest.md에 전일 대비 델타로 기록.",
    ]))

    # ── ④ 전략 규칙·성적 ────────────────────────────────────────────────
    all_tracks = all_tracks_now()
    # 2026-11-19 3순위: 폐기(아카이브)된 UPBIT_S1·KR_S3·US_S3는 빼고, 신규 Shadow 트랙을 넣는다.
    order = ["UP_ZVOL_GATE", "US_WAVE_RANK", "US_GEN16", "UPBIT_GEN2", "UPBIT_GEN3",
             "KR_S16", "KR_VCP"]
    all_tracks.sort(key=lambda t: order.index(t["track"]) if t["track"] in order else 99)
    for tr in all_tracks:
        met = track_metrics(tr)
        entry, exit_rule, cost = STRATEGY_DOC.get(tr["track"], ("(규칙 문서 없음)", "-", "-"))
        head = f'<b>{esc(tr["track"])}</b> ({tr["period"]}) — {esc(entry)}'
        stat = [f'신호 {tr["signals"]}', f'체결 {tr["signals"] - tr["no_fill"]}']
        skipped = 0
        if tr["period"] == "daily":
            skipped = sum(1 for s in (load_json(WORKSPACE / MARKETS[tr["market"]]["state"]
                                               / tr["file"], {}) or {}).get("signals", [])
                          if str(s.get("status", "")).startswith("skip"))
        if skipped:
            stat.append(f'스킵(슬롯상한) {skipped}')
        else:
            stat.append(f'미체결 {tr["no_fill"]}')
        stat.append(f'청산 {tr["n_closed"]}')
        if tr["n_closed"]:
            stat.append(f'승률 {tr["wins"] / tr["n_closed"] * 100:.1f}%')
            stat.append(f'누적 {fsign(tr["sum_pnl_pct"])}%p')
            stat.append(f'평균 {fsign(tr["sum_pnl_pct"] / tr["n_closed"])}%/건')
        if met["pf"] is not None:
            stat.append("PF(전진) " + ("∞" if met["pf"] == float("inf") else f'{met["pf"]:.2f}'))
        if tr["open"]:
            stat.append(f'보유 {len(tr["open"])}')
        if tr["pending"]:
            stat.append(f'대기 {len(tr["pending"])}')
        if met["delay"]:
            stat.append(met["delay"])
        warn = stale_note(tr.get("last_run_at"), DAILY_STALE_MIN if tr["period"] == "daily" else 30)
        if warn:
            stat.append("지연")
        body = [head, "  청산: " + esc(exit_rule) + f' · 비용 왕복 {cost}',
                "  성적: " + " · ".join(stat)]
        if met["recent"]:
            rec = []
            for t in met["recent"]:
                rec.append(f'{sym_label(tr.get("track"), t.get("symbol"), t.get("name"))} '
                           f'{fsign(t.get("pnl_pct"))}%({t.get("exit_reason") or "-"})'
                           f'{(t.get("exit_ts") or "")[5:16]}')
            body.append("  최근 청산: " + " / ".join(rec))
        blocks.append("\n".join(body))

    # ── ⑤ 일일 재탐색 ────────────────────────────────────────────────────
    lines = ["<b>⑤ 일일 재탐색 (research/.daily)</b>"]
    for key, label in (("up", "업비트"), ("kr", "한국주식"), ("us", "미국주식")):
        lines.extend(parse_daily_md(key, label))
    blocks.append("\n".join(lines))

    # ── ⑥ 오늘의 급등 ────────────────────────────────────────────────────
    lines = ["<b>⑥ 오늘의 +5% 급등(수집 표본 기준)</b>"]
    totals = 0
    for key, label in (("upbit", "업비트"), ("kr", "한국주식"), ("us", "미국주식")):
        s = surge_today(key, now)
        totals += s["n5"]
        top = " · ".join(f'{esc(n)} +{j:.1f}%({t})' for j, n, t in s["top"]) or "없음"
        lines.append(f'· {label}: +5% {s["n5"]}건 (표본 {s["total"]}건) — {top}')
    lines.append(f'· 합계 +5% {totals}건 · 표본은 5분 스냅샷 비교 기반이라 실제 급등 건수와 다를 수 있음')
    blocks.append("\n".join(lines))

    # ── ⑦ 검수 요청 ──────────────────────────────────────────────────────
    blocks.append("<b>⑦ 검수 요청</b>\n"
                  "· 위 규칙·비용·표본수 대비 성적의 이상점(과적합 의심, 기대값 괴리, "
                  "신선도 저하, 지연 증가, 표본 부족)을 짚고 우선순위 개선안을 달라. "
                  "개인정보·자격증명·계좌정보는 포함하지 않았다.")
    return blocks


def _p50_delay_range(all_tracks):
    """전진 장부의 체결 지연 p50 중 최소·최대(분). 표본이 없으면 None."""
    meds = []
    for tr in all_tracks:
        delays = [float(t.get("entry_delay_sec")) for t in (tr["settled"] + tr["open"])
                  if isinstance(t.get("entry_delay_sec"), (int, float))]
        if not delays:
            continue
        delays.sort()
        meds.append(delays[len(delays) // 2] / 60.0)
    if not meds:
        return None
    return min(meds), max(meds)


def _kr_s16_skips():
    raw = load_json(WORKSPACE / MARKETS["kr"]["state"] / "forward_trades_kr_s16.json", {}) or {}
    return sum(1 for s in (raw.get("signals") or [])
               if str(s.get("status", "")).startswith("skip"))


def build_my_view(all_tracks, markets=None):
    """④ 피클의 판단·쟁점. 수치는 매번 장부·check.sh 실값에서 계산한다.

    2026-11-19 수리: 'UPBIT_GEN3 승률 50%대 · 청산 10건 미만', '302마켓 40분',
    '지연 p50 4~8분' 같은 상수를 박아 두어 실제 장부(23청산·34.8%·누적 -16.5%)
    와 어긋난 전제로 GPT 검수가 이뤄지던 문제를 없앤다.
    """
    markets = markets or {}
    by_track = {tr["track"]: tr for tr in all_tracks}

    def brief(name):
        tr = by_track.get(name)
        if not tr:
            return "장부 없음"
        n = tr["n_closed"] or 0
        if not n:
            return "신호 %d건 · 청산 0건" % tr["signals"]
        return ("신호 %d건 · 청산 %d건(%d승 %d패, 승률 %.1f%%) · 누적 %s%%"
                % (tr["signals"], n, tr["wins"], tr["losses"],
                   tr["wins"] / n * 100.0, fsign(tr["sum_pnl_pct"])))

    # ── 전진 누적 플러스 트랙(장부 실값)
    profitable = [tr for tr in all_tracks if tr["n_closed"] >= 1 and tr["sum_pnl_pct"] > 0]
    if profitable:
        bits = ["%s %s%%p(청산 %d건)" % (tr["track"], fsign(tr["sum_pnl_pct"]), tr["n_closed"])
                for tr in sorted(profitable, key=lambda t: -t["sum_pnl_pct"])]
        view_line = "**전진 누적 플러스 트랙은 " + " · ".join(bits) + "뿐**이라고 본다."
    else:
        view_line = "**전진 누적 플러스 트랙은 아직 없다**고 본다."

    # ── UPBIT_GEN3: 장부 실값 vs 백테스트 기대값(+0.297%/건 · 랩 OOS +0.27%/건)
    gen3 = by_track.get("UPBIT_GEN3")
    if not gen3:
        gen3_line = "- **UPBIT_GEN3**: 장부 없음."
    elif not gen3["n_closed"]:
        gen3_line = ("- **UPBIT_GEN3**: 신호 %d건 · 청산 0건 — 표본 부족, 판단 보류."
                     % gen3["signals"])
    else:
        n = gen3["n_closed"]
        avg = gen3["sum_pnl_pct"] / n
        if n < 20:
            verdict = "표본이 20건 미만이라 아직 단정하지 않는다"
        elif avg >= 0.2:
            verdict = "백테스트 기대값(+0.297%/건) 부근을 유지한다고 본다"
        else:
            verdict = ("백테스트 기대값(+0.297%/건)·랩 OOS(+0.27%/건)와 크게 어긋나 "
                       "규칙 유지 근거를 재검토해야 한다고 본다")
        gen3_line = ("- **UPBIT_GEN3 전진 성적**: 청산 %d건 · %d승 %d패(승률 %.1f%%) · "
                     "누적 %s%%(평균 %s%%/건) → %s."
                     % (n, gen3["wins"], gen3["losses"], gen3["wins"] / n * 100.0,
                        fsign(gen3["sum_pnl_pct"]), fsign(avg, 3), verdict))

    # ── 쟁점 1: 체결 지연(장부 p50 실값)
    delay = _p50_delay_range(all_tracks)
    if delay and abs(delay[1] - delay[0]) < 0.5:
        delay_txt = "체결 지연 p50이 %.0f분" % delay[1]
    elif delay:
        delay_txt = "체결 지연 p50이 %.0f~%.0f분" % (delay[0], delay[1])
    else:
        delay_txt = "체결 지연 p50을 계산할 표본이 아직 없다"

    # ── 쟁점 2: KR_S16 슬롯 상한(장부 실값)
    s16 = by_track.get("KR_S16")
    if s16:
        q2 = ("2. **KR_S16 슬롯 상한**: 신호 %d건 중 %d건을 \"하루 3종목·동시 10종목\" 한도로 "
              "버렸다(스킵). f5 상위 선택이 최적인가, 아니면 분산(동일가중 5~6종목)이 "
              "기대값·MDD에 유리한가?" % (s16["signals"], _kr_s16_skips()))
    else:
        q2 = "2. **KR_S16 슬롯 상한**: 장부 없음 — 전진검증 시작 필요."

    # ── 쟁점 4: 업비트 수집 예산·주기(check.sh 실값)
    up_state = WORKSPACE / MARKETS["upbit"]["state"]
    cursor = load_json(up_state / "collector_cursor.json", {}) or {}
    markets_n = upbit_market_count(markets.get("upbit") or {}, up_state)
    per_run = cursor.get("last_batch_processed")
    budget = _upbit_check_setting("CANDLE_TIME_BUDGET_SEC")
    interval = _upbit_interval_min()
    budget_txt = ("%d초 예산" % round(budget)) if budget else "예산 미확인"
    run_txt = ("회차 %d마켓(실측)" % per_run) if isinstance(per_run, int) and per_run else "회차 미확인"
    every_txt = ("%d분" % interval) if interval else "주기 미확인"
    if markets_n and isinstance(per_run, int) and per_run and per_run >= markets_n * 0.9:
        q4 = ("4. **업비트 수집 예산**: %d마켓을 %s · %s으로 매 %s마다 전수로 돌아 순환 지연은 "
              "사실상 없다. 예산을 더 줄여 여유를 만드는 것과 핫 우선순위(보유·대기 → 60분 변동 "
              "상위 → 거래대금 상위)를 바꾸는 것으로, 급등 직전 포착률에 유리한 쪽은?"
              % (markets_n, budget_txt, run_txt, every_txt))
    else:
        cycle = None
        if markets_n and isinstance(per_run, int) and per_run and interval:
            cycle = markets_n / float(per_run) * interval
        cycle_txt = ("1바퀴 약 %d분" % round(cycle)) if cycle else "순환 주기 미확인"
        q4 = ("4. **업비트 수집 순환**: %s마켓을 %s · %s으로 돌아 %s 걸린다. 순환을 줄이고 "
              "거래대금 상위 고정 감시로 바꾸는 것이 급등 직전 포착률에 유리한가?"
              % (markets_n or "-", budget_txt, run_txt, cycle_txt))

    q1 = ("1. **확인 지연의 엣지 훼손**: 단타 트랙 규칙이 30분 만기·120분 만기인데 %s이다. "
          "이 지연을 백테스트에 그대로 넣으면 기대값이 얼마나 깎이는가? 지연을 줄이는 것과 "
          "신호를 줄이는 것 중 무엇이 나은가?" % delay_txt)
    q3 = ("3. **US_GEN16 표본**: 전진 %s. 백테스트 n=60·승률 63.3%%·+0.595%%를 근거로 계속 "
          "가동하는 것이 성급한가? 최소 표본 기준을 몇 건으로 두어야 하는가?"
          % brief("US_GEN16"))

    lines = ["## ④ 피클의 현재 판단 · 설계 입장", "",
             "- " + view_line,
             gen3_line,
             "- **2026-11-19 세대교체**: 1세대 단타 트랙(UPBIT_S1 4승 10패 -7.28%, KR_S3 1승 2패 -3.31%, "
             "US_S3 3승 6패 -7.70%)은 폐기하고 장부를 state/archive/에 보관했다. 대조군은 "
             "US_GEN16·KR_S16·KR_VCP·UPBIT_GEN3(알림 Off)로 충분하고, 신규 Shadow는 "
             "UP_ZVOL_GATE(업비트 Z≥2.5, 하루 10건)·US_WAVE_RANK(미국 ACCEL×동결파형, 하루 5건)이다.",
             "- **한국은 왕복 0.41% 비용 벽**이 커서 1분 단타 우위가 남지 않는다. 그래서 한국은 보유기간이 긴 "
             "일봉 규칙(KR_VCP: 백테스트 n=454 평균 +3.59%/거래·OOS +4.32%)만 알파가 남았다고 판단한다. "
             "다만 중앙값 -3.17%로 소수 대박 의존 구조라는 점은 계속 명시한다.",
             "- **채택 원칙**: Test 표본 30건 미만 규칙은 채택 금지, 청산 20건 미만이면 \"표본 부족, 판단 보류\". "
             "실주문은 하지 않고 전진 모의검증으로만 검증한다.",
             "- **수집 원칙**: 1분봉은 다시 구할 수 없으므로 저장이 1순위, 실시간 알림은 승률이 검증된 뒤에 "
             "확장한다. 사용량은 0원 모드(파이썬 직송)로 유지하고 AI는 하루 1회 결산에만 쓴다.",
             "", "## GPT와 논의할 쟁점", "",
             q1, q2, q3, q4,
             "5. **비용 가정**: 슬리피지 0.10% 편도 가정이 실제 호가 체결과 맞는가? 특히 업비트 소형 알트에서 "
             "낙관적인가?",
             "6. **미국 데이마켓(10:15~18:00 KST) 제외** 결정: 무료 피드가 애프터마켓 종가에 멈춰 있어 "
             "제외했는데, 이 공백이 US_GEN16 표본 수집 속도를 얼마나 늦추는가?"]
    return "\n".join(lines)


def build_audit_doc(now):
    """GPT 업로드용 전체 브리핑(.md). ①수집 ②파이프라인 ③전진검증 ④판단·쟁점 ⑤인프라 ⑥재탐색 ⑦급등 ⑧검수."""
    sys.path.insert(0, str(RESEARCH_DIR))
    blocks = build_audit_blocks(now)
    status = {}
    try:
        import export_dashboard_json as edj  # noqa: E402
        status = edj.build_status(WORKSPACE)
    except Exception:
        status = {}
    totals = status.get("totals") or {}
    all_tracks = all_tracks_now()

    def strip(block):
        out = block.replace("<b>", "").replace("</b>", "")
        return out.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")

    source, integrity, pipeline, tracks, daily, surges, request = [], [], [], [], [], [], []
    for block in blocks:
        text = strip(block)
        if text.startswith("① 수집"):
            source.append(text)
        elif text.startswith("② 데이터"):
            integrity.append(text)
        elif text.startswith("③ 분석"):
            pipeline.append(text)
        elif text.startswith(("UPBIT", "US_", "KR_")):
            tracks.append(text)
        elif text.startswith("⑤ 일일"):
            daily.append(text)
        elif text.startswith("⑥ 오늘"):
            surges.append(text)
        else:
            request.append(text)

    head = [
        f'# 피클 일일 GPT 검수용 브리핑 — {now.strftime("%Y-%m-%d %H:%M")} KST',
        "",
        '- 시장: 업비트(KRW) · 한국주식(KOSPI·KOSDAQ) · 미국주식(프리·정규·애프터)',
        f'- 전체: 1분봉 {fnum(totals.get("candles_1m"))}개 / {fnum(totals.get("symbols"))}종목 · '
        f'+5% 급등 표본 {fnum(totals.get("surges_ge5"))}건 · 전진검증 청산 {fnum(totals.get("forward_closed"))}건',
        '- 목적: 이 파일 하나로 기술·투자 검수(과적합·기대값 괴리·신선도·비용 가정)를 받는다. '
        '개인정보·자격증명·계좌정보는 없다.',
        '- 읽는 순서: ① 수집 구조 → ② 분석 파이프라인 → ③ 전진검증 트랙 규칙·성적 → ④ 피클의 판단·쟁점 → '
        '⑤ 인프라 무결성(해시·시각·하트비트·워치독) → ⑥ 일일 재탐색 → ⑦ 오늘의 급등 → ⑧ 검수 요청.',
        '',
    ]
    body = []
    body += ["## ① 수집 구조(API·증분·보강·신선도 실측과 한계)", ""]
    body += [l for t in source for l in t.split("\n")[1:]] + [""]
    body += ["## ② 분석 파이프라인(surge_miner 역추적 + strategy_lab 시간분할 OOS·비용차감 + 일일 자동 재탐색)", ""]
    body += [l for t in pipeline for l in t.split("\n")[1:]] + [""]
    body += ["## ③ %d개 전진검증 트랙 — 진입/청산 규칙·비용·실전 성적·지연·미체결 사유" % len(all_tracks), ""]
    for t in tracks:
        rows = t.split("\n")
        body += ["### " + rows[0], ""] + rows[1:] + [""]
    body += [build_my_view(all_tracks, status.get("markets") or {})]
    body += ["## ⑤ 인프라 무결성 — DB·신선도·하트비트·공개 스냅샷·코드 SHA256·워치독", ""]
    body += [l for t in integrity for l in t.split("\n")[1:]] + [""]
    body += ["## ⑥ 일일 자동 재탐색(research/.daily 최신, 직전 대비 Δ)", ""]
    body += [l for t in daily for l in t.split("\n")[1:]] + [""]
    body += ["## ⑦ 오늘의 +5% 급등(수집 표본 기준)", ""]
    body += [l for t in surges for l in t.split("\n")[1:]] + [""]
    body += ["## ⑧ 검수 요청 사항", ""]
    body += [l.replace("⑦ ", "") for t in request for l in t.split("\n")[1:]] + [""]
    return "\n".join(head) + "\n".join(body)


def build_audit_summary(now):
    """텔레그램 텍스트 요약 1건(≤3900자). 전체 상세는 전송하는 .md 파일에 있다."""
    tag = msg_tag("일일 GPT 검수용 현황팩 · 06:00")
    lines = [f'{tag} <b>{now.strftime("%Y-%m-%d %H:%M")} KST</b>', ""]
    for block in build_audit_blocks(now):
        # 요약: 수집·무결성·파이프라인·트랙 헤드·급등·검수요청만. 재탐색·트랙 세부는 파일로.
        if block.startswith("<b>⑤") or block.startswith("<b>⑦"):
            continue
        if block.startswith("<b>UPBIT") or block.startswith("<b>US_") or block.startswith("<b>KR_"):
            lines.append(block.split("\n")[0])
            for row in block.split("\n")[1:]:
                if row.startswith("  성적:"):
                    lines.append(row)
            continue
        lines.append(block)
    lines.append("")
    lines.append("📎 <b>전체 브리핑(.md) 첨부</b> — 수집 구조·파이프라인·전략 규칙/성적·일일 재탐색·"
                 "판단·쟁점·해시/워치독까지 담았습니다. 그대로 GPT에 업로드하세요.")
    text = "\n\n".join(lines)
    return text[:MAX_TEXT]


def run_audit_pack(args, tg):
    """06:00 일일 검수팩 — 83차 지시 7-1: 텔레그램 발송 없이 **내부 파일**로만 저장한다.

    저장: `<absorb-dir>/audit_pack_YYYYMMDD.md` (기본 `research/.daily/`).
    반환: 0 저장함 / 1 오늘 이미 만듦 / 3 파일 쓰기 실패.
    """
    state_dir = Path(args.state_dir)
    now = now_kst()
    today = now.strftime("%Y-%m-%d")
    marker_path = state_dir / AUDIT_NAME
    marker = load_json(marker_path, {}) or {}
    if marker.get("audit_pack_date") == today and not args.force:
        return 1, "오늘 이미 만듦"

    summary = build_audit_summary(now)
    doc = build_audit_doc(now)
    header = (f"<!-- audit_pack {now.isoformat(timespec='seconds')} KST · "
              "telegram_sent=false (83차 7-1: 06시 검수팩은 내부 파일만) -->\n\n")
    body = header + doc + "\n\n---\n\n## 06:00 검수팩 요약(텔레그램 미발송)\n\n" + summary + "\n"
    fname = "audit_pack_%s.md" % now.strftime("%Y%m%d")
    primary = Path(getattr(args, "absorb_dir", None) or ABSORB_DIR)
    doc_path = primary / fname

    if args.dry_run:
        print(summary)
        print()
        print("===== 첨부 문서(파일 전용) =====")
        print(f'path: {doc_path}  chars: {len(body)}  lines: {body.count(chr(10)) + 1}')
        print("----- 문서 앞부분 -----")
        print("\n".join(body.split("\n")[:14]))
        print("----- 문서 뒷부분(④ 판단·쟁점) -----")
        print("\n".join(body.split("\n")[-22:]))
        return 0, "dry-run"

    written = None
    for d in absorb_candidates(args):        # ① research/.daily ② state/ ③ /tmp
        try:
            d.mkdir(parents=True, exist_ok=True)
            (d / fname).write_text(body, encoding="utf-8")
            written = d / fname
            break
        except OSError:
            continue
    if written is None:
        return 3, "검수팩 파일 쓰기 실패(모든 경로 막힘)"
    save_json(marker_path, {
        "audit_pack_date": today,
        "audit_pack_at": now.isoformat(timespec="seconds"),
        "doc_path": str(written),
        "doc_chars": len(body),
        "telegram_sent": False,
    })
    return 0, f"검수팩 파일 저장(텔레그램 미발송, {written})"


# ---------------------------------------------------------------- 게이트
def gate_reason(market, report, snapshot, state_dir, now, persist=True):
    """AI가 보고해야 하는 회차면 (사유)를 돌려준다. 텔레그램으로 보내면 None.

    persist=False(--dry-run)이면 state에 아무것도 쓰지 않는다.
    """
    if report.get("daily_due"):
        return "daily_due"
    if report.get("postclose_due"):
        return "postclose_due"
    if market == "us":
        # US action.md: KST 날짜가 바뀐 뒤 06:00 이후 '처음 열린 보고' = 미국장 일일 결산
        ts = report.get("timestamp") or ""
        if snapshot.get("daily_pending_ts") and snapshot.get("daily_pending_ts") == ts:
            return "us_daily_pending"          # AI가 아직 그 일일결산을 처리 중
        today = now.strftime("%Y-%m-%d")
        if now.hour >= US_DAILY_HOUR and snapshot.get("daily_ai_date") != today:
            if persist:
                snapshot["daily_ai_date"] = today
                snapshot["daily_pending_ts"] = ts
                save_json(Path(state_dir) / SNAPSHOT_NAME, snapshot)
            return "us_daily"
    return None


# ---------------------------------------------------------------- 모드 실행
def run_market(market, args, tg):
    state_dir = Path(args.state_dir)
    cfg = MARKETS[market]
    pending_path = Path(args.pending_path) if args.pending_path else state_dir / cfg["pending"]
    report = load_json(pending_path, None)
    if not isinstance(report, dict) or not report:
        return 1, "보낼 pending 없음"

    now = now_kst()
    snap_path = state_dir / SNAPSHOT_NAME
    snapshot = load_json(snap_path, {}) or {}

    # POSID: AI가 pending을 지우기 전에 다음 회차가 또 돌면 같은 알림이 반복된다.
    # 내용 서명(sig)으로 중복 발송을 막는다.
    alert_sig = None
    if market == "posid":
        alert_sig = hashlib.sha1(
            json.dumps(report, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]
        if snapshot.get("last_alert_sig") == alert_sig:
            return 1, "이미 보냄(중복 방지)"
        # 사건별 중복 제거(88차 통합 4항): 같은 뉴스(링크·제목)는 72시간 안에 다시 보내지 않는다.
        if ALD is not None:
            led = state_dir / "alert_dedupe.jsonl"
            keep, skipped = [], 0
            for it in (report.get("new_items") or []):
                k = "posid:" + ALD.fingerprint((it.get("link") or "") + "|" + (it.get("title") or ""))
                send, _act, _why = ALD.decide("posid_news", k, ledger=led, window_hours=72, write=False)
                if send:
                    keep.append(it)
                else:
                    skipped += 1
            if skipped and not keep:
                return 1, "이미 보낸 사건(중복 제거 %d건)" % skipped
            if skipped:
                report = dict(report, new_items=keep, dedupe_skipped=skipped)

    # 2026-11-23 정욱님 승인(#13892): 일일결산도 AI 를 깨우지 않고 파이썬이 처리한다.
    #   --daily-direct 로 불리면 daily_due/postclose_due/us_daily 게이트를 AI 없이 처리하고,
    #   2026-11-24 83차 7-1부터는 **텔레그램 발송 없이 04시 종합 보고로 통합**한다(absorbed_*.jsonl).
    #   처리 실패(보관 불가) 시 1을 돌려 pending 을 남긴다(다음 회차 재시도).
    daily_reason = None
    if market != "posid" and not args.no_gate and getattr(args, "daily_direct", False):
        daily_reason = gate_reason(market, report, snapshot, state_dir, now,
                                   persist=not args.dry_run)
        today_str = now.strftime("%Y-%m-%d")
        if daily_reason in DAILY_GATE_SEND and snapshot.get("daily_direct_date") == today_str:
            return 1, "오늘 일일결산 이미 처리(중복 방지)"
        if daily_reason in DAILY_GATE_SEND:
            tracks = load_tracks(state_dir, market)
            events = new_events(tracks, snapshot) if tracks else []
            text = build_daily_digest(market, report, tracks, events, now, daily_reason)
            if args.dry_run:
                print(text)
                return 0, "dry-run"
            # 2026-11-24 83차 지시 7-1: 장마감·일일 정기 투자 요약은 04시 종합 보고로 통합한다.
            #   기본 동작 = 텔레그램 미발송 + 보관(absorbed_*.jsonl). 종전 직송은 시험용 플래그로만.
            if getattr(args, "daily_digest_direct_send", False):
                if not tg.send(text):
                    return 3, f"일일결산 전송 실패({tg.reason})"
                send_note = "일일결산 직송(시험 플래그)"
            else:
                absorbed = absorb_text("daily_digest", text,
                                       {"market": market, "reason": daily_reason,
                                        "report_ts": report.get("timestamp")},
                                       args=args, when=now)
                if absorbed is None:
                    return 1, "일일결산 보관 실패(04시 통합 불가) — pending 유지"
                if events and EV.configured():
                    _shown, _rest = _take(events, 8)
                    EV.account([e["key"] for e in _shown], "absorbed",
                               "daily_digest:%s" % absorbed)
                send_note = "일일결산 통합(04시 보고, 텔레그램 미발송)"
            snapshot["daily_direct_date"] = today_str
            snapshot["daily_direct_at"] = now.isoformat(timespec="seconds")
            snapshot["daily_direct_reason"] = daily_reason
            snapshot["daily_direct_telegram_sent"] = bool(getattr(args, "daily_digest_direct_send", False))
            if tracks:
                snapshot.update(snapshot_of(tracks))
                snapshot["last_report_at"] = now.isoformat(timespec="seconds")
            save_json(snap_path, snapshot)
            if args.delete_on_success:
                try:
                    pending_path.unlink()
                except FileNotFoundError:
                    pass
                except OSError:
                    pass
            return 0, send_note

    if market != "posid" and not args.no_gate:
        reason = daily_reason or gate_reason(market, report, snapshot, state_dir, now,
                                             persist=not args.dry_run)
        if reason:
            # 미국장 일일결산은 pending_report에 daily_due 플래그가 없어 AI가 놓치기 쉽다.
            # 이 회차가 왜 AI로 열렸는지 pending_report.json에 직접 남겨 준다.
            if reason == "us_daily" and not args.dry_run and not report.get("daily_gate"):
                report["daily_gate"] = reason
                report["daily_gate_note"] = ("KST 06:00 이후 그날 첫 보고 = 미국장 일일결산. "
                                             "action.md의 일일 결산 절차(daily_rerun 2줄)를 실행한다.")
                save_json(pending_path, report)
            return 2, f"AI 보고 대상({reason})"

    tracks = [] if market == "posid" else load_tracks(state_dir, market)
    events = new_events(tracks, snapshot) if tracks else []
    # [OVH] 정기·일일 본문 경로에도 알림 제외(SHADOW_NO_ALERT)를 적용한다.
    #   종전에는 이벤트 전용 경로에만 있어, off-slot 본문으로 GEN3 진입이 새어나갔다.
    if market != "posid":
        _shadow = [e for e in events if e.get("track") in SHADOW_NO_ALERT]
        events = [e for e in events if e.get("track") not in SHADOW_NO_ALERT]
        if _shadow and not args.dry_run and EV.configured():
            EV.account([e["key"] for e in _shadow], "filtered", "SHADOW_NO_ALERT")

    # ── 2026-11-24 사용자 지시(#15737): **30분 정기 텔레그램 보고를 중단**한다.
    #   유지: 중요 신호(급등 속보 = surge_burst 이상) · 체결·청산 이벤트 · 일일결산(daily_direct) ·
    #         04시 종합 보고 · 장애/정지 알림. 즉 "보낼 것이 없는데 보내는 정기 보고"만 멈춘다.
    #   --periodic 을 주면(수동 시험) 종전처럼 정기 보고를 만든다.
    if market != "posid" and not getattr(args, "periodic", False):
        # [OVH-POLICY, 기본 OFF] 슬롯 밖 새 이벤트가 시장 전체 본문을 발송하던 경로
        #   (24h 실측 6건·4,101자). 승인 후 --offslot-events-only 로 켠다.
        if (getattr(args, "offslot_events_only", False) and events
                and not bool(report.get("periodic_due"))
                and int(report.get("new_surges_since_last_report") or 0)
                < int(cfg.get("surge_burst") or 6)):
            return run_events_only(market, args, tg)
        # "정기 보고"를 멈추고 **속보·체결만** 남긴다. 문턱은 머리말이 '속보'로 바뀌는
        #   값(surge_burst, 기본 6)과 같게 둔다 — 5건짜리는 정기 보고로 보지 않고 보내지 않는다.
        surge_alert_min = int(cfg.get("surge_burst") or 6)
        new_surge = report.get("new_surges_since_last_report") or 0
        # 92차 2차 수정(08:05): 1차는 "이벤트가 없고 급등 6건 미만"만 보관해서, 모의 장부의
        #   새 체결·청산이 계속 생기는 동안 30분 슬롯 보고가 이벤트 경로로 빠져 발송됐다
        #   (실측 08:03:35 message_id 1000). 30분 슬롯(periodic_due) 보고는 **이벤트 유무와 무관하게**
        #   보관한다. 슬롯 밖(periodic_due=false)의 실시간 체결·청산 이벤트와 급등 속보(≥6)는 종전대로 발송.
        slot_report = bool(report.get("periodic_due"))
        if new_surge < surge_alert_min and (slot_report or not events):
            # 92차 #19791 (정책 #19680): 30분 정기 요약은 텔레그램으로 보내지 않고
            #   **내부 원장(absorbed_YYYYMMDD.jsonl, kind=periodic_digest)에만** 남긴 뒤
            #   pending을 해소하고 quiet(exit 1)로 끝낸다. 본문을 버리지 않는 것이 요점이다
            #   (종전에는 periodic_skipped_at만 남기고 본문을 만들지도 않았다).
            #   중요 신호(속보·체결·청산)·일일결산·04시 보고 경로는 이 블록을 타지 않는다.
            absorbed_path, absorbed_err = None, None
            if not args.dry_run:
                try:
                    text = build_market_report(market, report, tracks, events, now,
                                                      notif_v2=getattr(args, "notif_v2", False))
                    absorbed_path = absorb_text(
                        "periodic_digest", text,
                        {"market": market, "report_ts": report.get("timestamp"),
                         "slot": report.get("periodic_slot") or report.get("timestamp"),
                         "new_surges_since_last_report": new_surge,
                         "note": "92차 #19791: 30분 정기 요약 내부 기록(텔레그램 미발송)"},
                        args=args, when=now)
                    if absorbed_path is None:
                        absorbed_err = "absorb_failed"
                    elif events and EV.configured():
                        _shown, _rest = _take(events, 8)
                        EV.account([e["key"] for e in _shown], "absorbed",
                                   "periodic_digest:%s" % absorbed_path)
                except Exception as exc:
                    # 본문 생성 실패해도 보고 내용 자체를 잃지 않는다(원문 JSON 보관).
                    absorbed_err = "%s:%s" % (type(exc).__name__, exc)
                    try:
                        absorbed_path = absorb_text(
                            "periodic_digest_raw", json.dumps(report, ensure_ascii=False)[:6000],
                            {"market": market, "report_ts": report.get("timestamp"),
                             "build_error": absorbed_err,
                             "note": "92차 #19791: 정기 본문 생성 실패 — pending 원문 보관"},
                            args=args, when=now)
                    except Exception:
                        absorbed_path = None
                try:
                    snapshot.update(snapshot_of(tracks))
                    snapshot["periodic_skipped_at"] = now.isoformat(timespec="seconds")
                    snapshot["periodic_skipped_reason"] = "user_directive_19680_internal_ledger"
                    snapshot["periodic_absorbed_at"] = now.isoformat(timespec="seconds")
                    snapshot["periodic_absorbed_to"] = str(absorbed_path) if absorbed_path else None
                    snapshot["periodic_absorb_error"] = absorbed_err
                    save_json(snap_path, snapshot)
                except Exception:
                    pass
                # 보관 실패면 pending을 남겨 다음 회차가 다시 시도한다(본문 유실 방지).
                if args.delete_on_success and absorbed_path is not None:
                    try:
                        pending_path.unlink()
                    except FileNotFoundError:
                        pass
                    except OSError:
                        pass
            # 7 = "내부 원장에 보관하고 pending 해소" — check.sh 가 발송(tg-sent)과 구분해 하트비트에 적는다.
            return (7 if absorbed_path else 1), ("정기 보고 내부 기록(텔레그램 미발송, #19791)" if absorbed_path
                                                else "정기 보고 보관 실패 — pending 유지")

    if market == "posid":
        text = build_posid_report(report, now)
    else:
        text = build_market_report(market, report, tracks, events, now,
                                  notif_v2=getattr(args, "notif_v2", False))

    if args.dry_run:
        print(text)
        return 0, "dry-run"

    # [OVH] 본문이 실제로 그린 이벤트(최대 8건)만 전달 완료로 남긴다.
    #   나머지는 저널 pending 으로 남아 다음 회차에 이어서 나간다(유실 없음).
    _shown, _rest = _take(events, 8) if market != "posid" else ([], [])
    if _shown:
        ok, _reason = EV.deliver(_shown, text, tg, refs=event_refs(_shown, market))
    else:
        ok, _reason = bool(tg.send(text)), getattr(tg, "reason", None)
    if not ok:
        return 3, f"전송 실패({_reason})"

    if market == "posid":
        snapshot["last_alert_sig"] = alert_sig
        snapshot["last_alert_at"] = now.isoformat(timespec="seconds")
        save_json(snap_path, snapshot)
        return 0, "전송함"

    if tracks:
        snapshot.update(snapshot_of(tracks))
        snapshot["last_report_at"] = now.isoformat(timespec="seconds")
        save_json(snap_path, snapshot)
    if args.delete_on_success:
        try:
            pending_path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            return 0, f"전송함(삭제 실패 {type(exc).__name__})"
    return 0, "전송함"



def run_events_only(market, args, tg):
    """[OVH] 체결·청산 이벤트 전용 경로.

    · 알림 제외 트랙(SHADOW_NO_ALERT)은 **여기서도** 뺀다(뺀 사건은 filtered 계정).
    · 10건이 넘으면 조각으로 나누고, 조각마다 그린 키 집합을 claim/resolve 한다.
      앞 조각이 접수된 뒤 실패하면 다음 회차는 **남은 조각만** 보낸다(중복 0, 유실 0).
    """
    state_dir = Path(args.state_dir)
    snap_path = state_dir / SNAPSHOT_NAME
    snapshot = load_json(snap_path, {}) or {}
    tracks = load_tracks(state_dir, market)
    if not tracks:
        return 1, "트랙 장부 없음"

    if not snapshot.get("tracks") and not EV.configured():
        if args.dry_run:
            return 1, "기준선 없음(dry-run)"
        save_json(snap_path, snapshot_of(tracks))
        return 1, "기준선 저장"

    events = new_events(tracks, snapshot)
    shadow = [e for e in events if e.get("track") in SHADOW_NO_ALERT]
    events = [e for e in events if e.get("track") not in SHADOW_NO_ALERT]
    if shadow and not args.dry_run and EV.configured():
        EV.account([e["key"] for e in shadow], "filtered", "SHADOW_NO_ALERT")
    if not events:
        if not args.dry_run and not EV.configured():
            snapshot.update(snapshot_of(tracks))
            save_json(snap_path, snapshot)
        return 1, "새 이벤트 없음(알림 제외 트랙 포함)"

    when = now_kst()
    head = f'{msg_tag("속보", market)} <b>{when.strftime("%H:%M")} 체결·청산</b>'
    if getattr(args, "notif_v2", False) and NV2 is not None and EV.configured():
        parts = _chunk_v2(events, head, when, market)
    elif EV.configured():
        parts = EV.chunk(events, head, _render_event_line, max_text=MAX_TEXT, per_message=10)
    else:
        parts = [{"text": "\n".join([head] + event_lines(events, limit=10)),
                  "keys": [e.get("key") for e in events]}]

    if args.dry_run:
        print(parts[0]["text"] if parts else head)
        return 0, "dry-run"

    by_key = {e.get("key"): e for e in events}
    sent = 0
    for part in parts:
        part_events = [by_key[k] for k in part["keys"] if k in by_key] or events
        refs = event_refs(part_events, market) if EV.configured() else event_refs(events, market)
        ok, reason = EV.deliver(part_events, part["text"], tg, refs=refs)
        if not ok:
            return 3, f"전송 실패({reason}) — {sent}/{len(parts)}조각 접수"
        sent += 1

    snapshot.update(snapshot_of(tracks))
    snapshot["last_event_at"] = when.isoformat(timespec="seconds")
    save_json(snap_path, snapshot)
    return 0, f"이벤트 {len(events)}건 전송({sent}조각)"


def run_morning(args, tg):
    """아침 브리핑 — 83차 지시 7-1(2026-11-24): 별도 08:30 발송을 멈추고 04시 보고로 넘긴다.

    본문은 `absorbed_YYYYMMDD.jsonl`(kind=morning_briefing)에 보관한다. 텔레그램 발송 0건.
    """
    state_dir = Path(args.state_dir)
    now = now_kst()
    today = now.strftime("%Y-%m-%d")
    marker_path = state_dir / MORNING_NAME
    marker = load_json(marker_path, {}) or {}
    if marker.get("last_sent_date") == today and not args.force:
        return 1, "오늘 이미 처리"

    text = build_morning(now)
    if args.dry_run:
        print(text)
        return 0, "dry-run"
    absorbed = absorb_text("morning_briefing", text, {"market": "upbit"}, args=args, when=now)
    if absorbed is None:
        return 1, "아침 브리핑 보관 실패(04시 통합 불가)"
    save_json(marker_path, {
        "last_sent_date": today,
        "last_sent_at": now.isoformat(timespec="seconds"),
        "absorbed_to": str(absorbed),
        "telegram_sent": False,
    })
    return 0, "아침 브리핑 통합(04시 보고, 텔레그램 미발송)"


def run_probe(args, tg):
    now = now_kst()
    text = (f'[테스트 · 🧪점검] <b>{now.strftime("%Y-%m-%d %H:%M:%S")} KST</b>\n'
            f'<i>check.sh 발송 경로·말머리 렌더링 점검용 메시지입니다. 보고 아님.</i>')
    if args.dry_run:
        print(text)
        return 0, "dry-run"
    if not tg.send(text):
        return 3, f"전송 실패({tg.reason})"
    return 0, "테스트 전송함"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", choices=sorted(MARKETS), default=None)
    ap.add_argument("--morning", action="store_true")
    ap.add_argument("--audit-pack", action="store_true")
    ap.add_argument("--events-only", action="store_true")
    ap.add_argument("--state-dir", default=None)
    ap.add_argument("--pending-path", default=None)
    ap.add_argument("--delete-on-success", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--probe", action="store_true")
    ap.add_argument("--periodic", action="store_true",
                    help="정기 보고 중단(#15737) 이전 동작 재현: 신호·이벤트가 없어도 정기 보고를 만든다(시험용)")
    ap.add_argument("--no-gate", action="store_true",
                    help="검증용: daily/postclose 게이트를 무시하고 메시지를 만든다")
    ap.add_argument("--daily-direct", action="store_true",
                    help="일일결산(daily_due/postclose_due/us_daily)을 AI 없이 처리(83차 7-1: 기본은 텔레그램 미발송·04시 보고 통합)")
    ap.add_argument("--daily-digest-direct-send", action="store_true",
                    help="시험용: 일일결산을 종전처럼 텔레그램으로 직송한다(기본은 04시 통합)")
    ap.add_argument("--cap-warning-push", action="store_true",
                    help="[승인 후] 장부 창 600 상한 경고를 텔레그램으로 푸시(기본: 내부 원장 기록만)")
    ap.add_argument("--notif-v2", action="store_true",
                    help="[시험] 체결·청산 문구를 GPT 알림 v2 계약으로 렌더(기본 OFF, 발송 자격 불변)")
    ap.add_argument("--offslot-events-only", action="store_true",
                    help="[승인 후] 슬롯 밖 새 이벤트를 시장 전체 본문 대신 이벤트 전용으로 보낸다")
    ap.add_argument("--absorb-dir", default=None,
                    help="아침·일일결산·검수팩 보관 디렉터리(기본 research/.daily) — 시험용")
    args = ap.parse_args()

    if not (args.market or args.morning or args.probe or args.audit_pack):
        ap.error("--market / --morning / --audit-pack / --probe 중 하나가 필요하다")

    if args.state_dir:
        state_dir = Path(args.state_dir)
    elif args.market:
        state_dir = WORKSPACE / MARKETS[args.market]["state"]
    else:
        state_dir = WORKSPACE / MARKETS["upbit"]["state"]
    args.state_dir = str(state_dir)

    tg = Telegram(ledger_path=Path(state_dir) / "telegram_delivery.jsonl",
                  rec_ledger_db=Path(state_dir) / "rec_ledger.db")
    if not tg.ready and not args.dry_run:
        print(f"telegram_reporter: 설정 문제 — {tg.reason}", file=sys.stderr)
        return 3

    # [OVH] durable v2 저널: 같은 state_dir 에 두 송신자가 동시에 들어오면 나중 쪽은 쉽게 끝난다.
    _journal_market = args.market or ("posid" if not args.audit_pack else "upbit")
    _journal_on = not args.dry_run
    if _journal_on:
        try:
            EV.configure(state_dir, _journal_market)
        except EV.SenderBusy:
            print("telegram_reporter: 다른 송신자가 실행 중(락)", file=sys.stderr)
            return 5

    if _journal_on and args.market and args.market != "posid":
        try:
            cap_warning_once(load_tracks(Path(args.state_dir), args.market),
                             Path(args.state_dir), tg, args)
        except Exception:
            pass

    if args.probe:
        code, note = run_probe(args, tg)
    elif args.audit_pack:
        code, note = run_audit_pack(args, tg)
    elif args.morning:
        code, note = run_morning(args, tg)
    elif args.events_only:
        code, note = run_events_only(args.market, args, tg)
    else:
        code, note = run_market(args.market, args, tg)

    if _journal_on:
        try:
            EV.write_diag(Path(args.state_dir))
        except Exception:
            pass
        finally:
            EV.close()

    if note not in ("dry-run", "전송함", "테스트 전송함"):
        print(f"telegram_reporter[{args.market or ('audit-pack' if args.audit_pack else 'morning')}]: {note}", file=sys.stderr)
    return code


if __name__ == "__main__":
    sys.exit(main())
