#!/usr/bin/env python3
"""82차 트랙B #15 — 텔레그램 message_id ↔ 추천 원장 연결 시험(모의 API, 실발송 0).

T1 한 메시지 다중 신호: 1 message_id → 3 rec_id(seq 1..3)
T2 재시도: 같은 신호가 두 번째 메시지로 나가면 message_id 2개가 남는다
T3 만료/취소/청산: 같은 rec_id 로 이어진 결과(outcome)가 체인 조회에 나온다
T4 멱등: 같은 (rec_id, message_id, seq, kind) 재기록은 중복 0
T5 append-only: UPDATE/DELETE 거부
T6 서버 접수 실패(ok=0): message_id NULL 로 남고 성공 행과 섞이지 않는다
T7 trade:TRADE_ID 로도 조회된다(거래→추천→메시지)
"""
import importlib.util
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

RL = Path(__file__).resolve().parents[2] / "rec_ledger.py"
checks = []


def ck(n, ok, d=""):
    checks.append({"name": n, "ok": bool(ok), "detail": str(d)})


def rec(con, rid_symbol, ts, tier="실험 후보"):
    return con.execute("select 1")


def main():
    spec = importlib.util.spec_from_file_location("rl_p82", RL)
    rl = importlib.util.module_from_spec(spec)
    sys.modules["rl_p82"] = rl
    spec.loader.exec_module(rl)
    tmp = tempfile.mkdtemp()
    db = Path(tmp) / "rec.db"
    con = rl.connect(str(db))
    con.executescript(rl.SCHEMA)
    con.executescript(rl.APPEND_ONLY)
    ids = []
    for i, sym in enumerate(("KRW-A", "KRW-B", "KRW-C")):
        rid, st = rl.record_recommendation(
            con, market="UP", symbol=sym, strategy="UPBIT_GEN3/UP_MR120", signal_ts=1000 + i * 300,
            recommend_ts=1060 + i * 300, entry_ref=100.0 + i, pred_prob=0.55, cost_bp=20,
            target_pct=2.0, stop_pct=1.5, valid_sec=7200, tier="실험 후보",
            tier_reason="grid:0", source="selftest", origin="test")
        ids.append(rid)
    ck("T0a 추천 3건 생성", len(set(ids)) == 3 and st == "inserted", ids)
    links = [{"rec_id": ids[0], "trade_id": "UPBIT_GEN3-00010", "track": "UPBIT_GEN3", "symbol": "KRW-A"},
             {"rec_id": ids[1], "trade_id": "UPBIT_GEN3-00011", "track": "UPBIT_GEN3", "symbol": "KRW-B"},
             {"rec_id": ids[2], "trade_id": "UPBIT_GEN3-00012", "track": "UPBIT_GEN3", "symbol": "KRW-C"}]
    n = rl.record_message_links(con, links, message_id=4711, chat_tail="9987", sent_at="2026-11-24T07:40:00",
                               text_sha256="abc123", kind="sendMessage", ok=True)
    ck("T1a 한 메시지에 3신호 기록", n == 3, n)
    ch = rl.message_chain(con, rec_id=ids[1])
    ck("T1b 체인 조회: 해당 추천만", ch["n"] == 1 and ch["links"][0]["message_id"] == "4711"
       and ch["links"][0]["seq"] == 2, ch["links"])
    n2 = rl.record_message_links(con, links, message_id=4712, sent_at="2026-11-24T07:45:00",
                                kind="sendMessage", ok=True)
    ch0 = rl.message_chain(con, rec_id=ids[0])
    ck("T2a 재시도: 같은 신호에 메시지 2개", n2 == 3 and ch0["messages"] == 2,
       [l["message_id"] for l in ch0["links"]])
    n3 = rl.record_message_links(con, links, message_id=4711, sent_at="2026-11-24T07:40:00",
                                text_sha256="abc123", kind="sendMessage", ok=True)
    ck("T4a 멱등(같은 메시지 재기록 0행)", n3 == 0, n3)
    nf = rl.record_message_links(con, links[:1], message_id=None, sent_at="2026-11-24T07:50:00",
                                kind="sendMessage", ok=False)
    fail = con.execute("select count(*) from message_link where ok=0 and message_id is null").fetchone()[0]
    ck("T6a 서버 접수 실패는 message_id NULL·ok=0", nf == 1 and fail == 1, (nf, fail))
    rl.record_outcome(con, ids[0], horizon_sec=7200, entry_px=100.0, exit_px=102.0,
                      mfe_pct=2.5, mae_pct=-0.4, realized_pct=1.8, target_pct=2.0, stop_pct=1.5,
                      pred_prob=0.55, settle_basis="bar_close")
    ch1 = rl.message_chain(con, rec_id=ids[0])
    ck("T3a 청산 결과가 체인에 함께 나온다", len(ch1.get("outcomes") or []) == 1
       and ch1["outcomes"][0]["win"] == 1, ch1.get("outcomes"))
    ckt = rl.message_chain(con, trade_id="UPBIT_GEN3-00092")   # 존재하지 않는 거래
    ckt2 = rl.message_chain(con, trade_id="UPBIT_GEN3-00011")
    ck("T7a trade_id 로도 추적(재시도 2건 모두 같은 추천)", ckt["n"] == 0 and ckt2["n"] == 2
       and {l["rec_id"] for l in ckt2["links"]} == {ids[1]}, (ckt["n"], ckt2["n"]))
    blocked = 0
    for sql in ("update message_link set ok=0", "delete from message_link"):
        try:
            con.execute(sql)
        except sqlite3.IntegrityError:
            blocked += 1
        except sqlite3.DatabaseError:
            blocked += 1
    ck("T5a message_link append-only", blocked == 2, blocked)
    ok = all(c["ok"] for c in checks)
    print(json.dumps({"suite": "p82_rec_message_link", "checks": checks,
                      "passed": sum(c["ok"] for c in checks), "total": len(checks),
                      "all_pass": ok}, ensure_ascii=False, indent=1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
