#!/usr/bin/env python3
"""#15 텔레그램 message_id 원장화 — 격리 시험.

실제 발송은 하지 않는다. urllib.request.urlopen 을 가짜 응답으로 바꿔
  ①성공(ok=true + result.message_id) ②HTTP 429 ③ok=false ④설정없음
네 경우의 원장 기록과 반환값을 검사한다. 토큰은 더미값만 쓴다.
"""
import importlib.util
import json
import os
import sys
import tempfile
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("tg_patched", os.path.join(HERE, "tg_patched.py"))
TR = importlib.util.module_from_spec(spec)
spec.loader.exec_module(TR)

checks = []


def ok(name, cond, detail=""):
    checks.append((name, bool(cond), str(detail)))


class FakeResp:
    def __init__(self, status, payload):
        self.status = status
        self._b = json.dumps(payload).encode()

    def read(self, n=None):
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def make_tg(ledger):
    tg = TR.Telegram.__new__(TR.Telegram)
    tg.token = "123456:DUMMY"
    tg.chat_id = "<CHAT_ID_REDACTED>"
    tg.config = {}
    tg.reason = None
    tg.last = {}
    tg.ledger_path = ledger
    return tg


def read_ledger(path):
    if not os.path.exists(path):
        return []
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]


def run():
    d = tempfile.mkdtemp(prefix="tgled_")
    led = os.path.join(d, "telegram_delivery.jsonl")

    # ① 성공 — message_id 4711
    tg = make_tg(led)
    TR.urllib.request.urlopen = lambda req, timeout=None: FakeResp(
        200, {"ok": True, "result": {"message_id": 4711}})
    r = tg.send("[속보 · 🇺🇸미국주식] ANVS 진입\n본문")
    rows = read_ledger(led)
    ok("S1 성공 반환 True", r is True)
    ok("S1b 원장 1행", len(rows) == 1, len(rows))
    ok("S1c message_id 기록", rows and rows[0]["message_id"] == "4711", rows)
    ok("S1d 서버접수 stage=True", rows and rows[0]["stages"]["server_accepted"] is True)
    ok("S1e 단말/열람 unmeasured",
       rows and rows[0]["stages"]["terminal_received"] == "unmeasured"
       and rows and rows[0]["stages"]["user_read"] == "unmeasured")
    ok("S1f chat 마스킹", rows and rows[0]["chat_tail"] == "9999")
    ok("S1g 토큰 미기록", rows and "DUMMY" not in json.dumps(rows[0]))

    # ② HTTP 429
    tg2 = make_tg(led)

    def boom(req, timeout=None):
        raise urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", {}, None)
    TR.urllib.request.urlopen = boom
    r = tg2.send("둘째")
    rows = read_ledger(led)
    ok("S2 429 실패 반환", r is False)
    ok("S2b 원장 2행", len(rows) == 2, len(rows))
    ok("S2c http_status 기록", rows[-1]["http_status"] == 429 and rows[-1]["ok"] is False, rows[-1])
    ok("S2d 실패 message_id 없음", rows[-1]["message_id"] is None)

    # ③ ok=false (200이지만 거부)
    tg3 = make_tg(led)
    TR.urllib.request.urlopen = lambda req, timeout=None: FakeResp(
        200, {"ok": False, "description": "chat not found"})
    r = tg3.send("셋째")
    rows = read_ledger(led)
    ok("S3 ok=false 실패", r is False and rows[-1]["ok"] is False)
    ok("S3b 사유 남김", rows[-1].get("error") == "API 응답 ok=false", rows[-1].get("error"))

    # ④ 설정 없음(토큰 없음) → 발송 시도 자체를 안 하고 반환 False, 원장 기록 없음
    tg4 = make_tg(led)
    tg4.token = ""
    tg4.reason = "bot_token/chat_id 누락"
    before = len(read_ledger(led))
    r = tg4.send("넷째")
    ok("S4 미설정 False", r is False)
    ok("S4b 미설정은 원장 미기록", len(read_ledger(led)) == before)

    # ⑤ 원장 경로가 쓰기 불가여도 발송 결과는 유지(예외 없음)
    tg5 = make_tg("/proc/nonexistent_dir/x.jsonl")
    TR.urllib.request.urlopen = lambda req, timeout=None: FakeResp(
        200, {"ok": True, "result": {"message_id": 9}})
    r = tg5.send("다섯째")
    ok("S5 원장 실패에도 True", r is True and tg5.last.get("message_id") == "9")

    # ⑥ 3단 요약 보고서
    TR.urllib.request.urlopen = lambda req, timeout=None: FakeResp(
        200, {"ok": True, "result": {"message_id": 4712}})
    tg6 = make_tg(led)
    tg6.send("여섯째")
    rows = read_ledger(led)
    summary = {
        "lines": len(rows),
        "ok": sum(1 for r in rows if r["ok"]),
        "fail": sum(1 for r in rows if not r["ok"]),
        "with_message_id": sum(1 for r in rows if r["message_id"]),
        "stage_server_accepted": sum(1 for r in rows if r["stages"]["server_accepted"]),
        "stage_terminal": sorted({r["stages"]["terminal_received"] for r in rows}),
    }
    # S5는 원장 경로가 쓰기 불가라 기록되지 않는 것이 정상(발송 결과만 유지)
    ok("S6 요약 계수", summary["ok"] == 2 and summary["fail"] == 2
       and summary["with_message_id"] == 2 and summary["lines"] == 4, summary)
    return summary, led


def main():
    summary, led = run()
    passed = sum(1 for _, c, _ in checks if c)
    for name, c, detail in checks:
        print("%s %s%s" % ("PASS" if c else "FAIL", name, "" if c else "  <- " + detail))
    print("selftest: %d/%d PASS" % (passed, len(checks)))
    out = {"checks": [{"name": n, "ok": c, "detail": d} for n, c, d in checks],
           "passed": passed, "total": len(checks), "all_pass": passed == len(checks),
           "ledger_summary": summary, "ledger_path": led}
    json.dump(out, open(os.path.join(HERE, "tg_messageid_selftest.json"), "w"),
              ensure_ascii=False, indent=1)
    return 0 if out["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
