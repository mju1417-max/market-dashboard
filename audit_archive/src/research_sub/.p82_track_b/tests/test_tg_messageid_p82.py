#!/usr/bin/env python3
"""82차 트랙B #15 — 텔레그램 message_id 원장 시험(모의 API, **실발송 0**).

T1 성공: message_id 기록·서버접수 true·단말/열람 unmeasured·chat 마스킹·토큰 미기록
T2 refs: 실린 추천 3건이 원장 줄과 rec_ledger.message_link 에 남는다
T3 HTTP 429: 실패·상태기록·message_id 없음
T4 ok=false: 사유 남김
T5 설정 없음: 발송 시도 없음·원장 미기록
T6 원장 경로 쓰기 불가: 발송 결과(True)는 유지
T7 3단 요약 계수
"""
import importlib.util
import json
import sys
import tempfile
from pathlib import Path

WS = Path("<WORKSPACE>")
TG = WS / "research" / "telegram_reporter.py"
checks = []


def ck(n, ok, d=""):
    checks.append({"name": n, "ok": bool(ok), "detail": str(d)})


def load(tmp):
    spec = importlib.util.spec_from_file_location("tg_p82", TG)
    m = importlib.util.module_from_spec(spec)
    sys.modules["tg_p82"] = m
    spec.loader.exec_module(m)
    return m


class FakeResp:
    def __init__(self, payload, status=200):
        self.payload = payload
        self.status = status

    def read(self, n=None):
        return json.dumps(self.payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def main():
    tmp = Path(tempfile.mkdtemp())
    m = load(tmp)
    m.CONFIG_PATH = tmp / "no_config.json"          # 실제 토큰을 절대 읽지 않는다
    tg = m.Telegram(ledger_path=tmp / "ledger.jsonl", rec_ledger_db=tmp / "rec.db")
    tg.token = "123:FAKE"
    tg.chat_id = "<CHAT_ID_REDACTED>"
    tg.reason = None
    tg._config_ok = True          # 실제 실행에서는 정상 설정이면 __init__ 이 True 로 둔다
    calls = []

    def ok_urlopen(req, timeout=None):
        calls.append(req.full_url)
        return FakeResp({"ok": True, "result": {"message_id": 4711}})

    m.urllib.request.urlopen = ok_urlopen
    refs = [{"rec_id": "rid1", "trade_id": "UPBIT_GEN3-00001", "track": "UPBIT_GEN3", "symbol": "KRW-A"},
            {"rec_id": "rid2", "trade_id": "UPBIT_GEN3-00002", "track": "UPBIT_GEN3", "symbol": "KRW-B"},
            {"rec_id": "rid3", "trade_id": "UPBIT_GEN3-00003", "track": "UPBIT_GEN3", "symbol": "KRW-C"}]
    ok = tg.send("[속보 · 업비트] 체결 3건", refs=refs)
    line = json.loads((tmp / "ledger.jsonl").read_text(encoding="utf-8").strip())
    ck("T1a 성공·message_id", ok is True and line["message_id"] == "4711", line.get("message_id"))
    ck("T1b 서버접수 true·단말/열람 unmeasured",
       line["stages"]["server_accepted"] is True
       and line["stages"]["terminal_received"] == "unmeasured"
       and line["stages"]["user_read"] == "unmeasured", line["stages"])
    ck("T1c chat 마스킹·토큰 미기록", line["chat_tail"] == "9987"
       and "123:FAKE" not in json.dumps(line, ensure_ascii=False), (line["chat_tail"],))
    rl = importlib.util.spec_from_file_location("rl_t", WS / "research" / "rec_ledger.py")
    rlm = importlib.util.module_from_spec(rl)
    rl.loader.exec_module(rlm)
    con = rlm.connect(str(tmp / "rec.db"))
    n = con.execute("select count(*) from message_link where message_id='4711'").fetchone()[0]
    ck("T2a 한 메시지 3신호 → rec_ledger 3행", n == 3, n)
    ck("T2b 원장 줄에 refs 3건", len(line.get("refs") or []) == 3, line.get("refs"))

    def err_urlopen(req, timeout=None):
        raise m.urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", {}, None)

    m.urllib.request.urlopen = err_urlopen
    ok2 = tg.send("둘째")
    line2 = json.loads((tmp / "ledger.jsonl").read_text(encoding="utf-8").splitlines()[-1])
    ck("T3a HTTP 429 실패 기록", ok2 is False and line2["ok"] is False
       and line2["http_status"] == 429 and line2["message_id"] is None, line2.get("http_status"))

    m.urllib.request.urlopen = lambda req, timeout=None: FakeResp({"ok": False, "description": "nope"})
    ok3 = tg.send("셋째")
    line3 = json.loads((tmp / "ledger.jsonl").read_text(encoding="utf-8").splitlines()[-1])
    ck("T4a ok=false 사유 기록", ok3 is False and line3["error"] == "API 응답 ok=false", line3.get("error"))

    tg2 = m.Telegram(ledger_path=tmp / "ledger2.jsonl")
    before = len(calls)
    ok4 = tg2.send("설정없음")
    ck("T5a 설정 없으면 발송 시도·원장 없음", ok4 is False and len(calls) == before
       and not (tmp / "ledger2.jsonl").exists(), (ok4, len(calls) - before))

    tg3 = m.Telegram(ledger_path=Path("/proc/definitely/not/writable/x.jsonl"))
    tg3.token, tg3.chat_id, tg3.reason = "1:x", "-1", None
    tg3._config_ok = True
    m.urllib.request.urlopen = ok_urlopen
    ok5 = tg3.send("원장불가")
    ck("T6a 원장 쓰기 불가여도 발송 결과 유지", ok5 is True, ok5)

    stages = {}
    for ln in (tmp / "ledger.jsonl").read_text(encoding="utf-8").splitlines():
        d = json.loads(ln)
        for k, v in d["stages"].items():
            stages.setdefault(k, {"true": 0, "false": 0, "unmeasured": 0})
            if v is True:
                stages[k]["true"] += 1
            elif v is False:
                stages[k]["false"] += 1
            else:
                stages[k]["unmeasured"] += 1
    ck("T7a 3단 요약 계수", stages.get("server_accepted", {}).get("true") == 1
       and stages.get("terminal_received", {}).get("unmeasured") == 3, stages)
    okall = all(c["ok"] for c in checks)
    print(json.dumps({"suite": "p82_tg_messageid", "checks": checks,
                      "passed": sum(c["ok"] for c in checks), "total": len(checks),
                      "all_pass": okall, "real_sends": 0}, ensure_ascii=False, indent=1))
    return 0 if okall else 1


if __name__ == "__main__":
    sys.exit(main())
