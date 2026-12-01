#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 KR 예산 A/B 실험용 프로브 생성기.

`🇰🇷-한국주식-패턴-분석/check.sh` 의 **파이썬 본문을 그대로** 떼어내 다음 3가지만 바꾼다.
  1) TIME_BUDGET_SEC  ← 환경변수 KR_PROBE_BUDGET (20/36/42 …)
  2) in_session       ← 강제 True (07시대 preopen 에서도 수집 루프를 돌리기 위해)
  3) 계측 삽입        ← 방문 종목·요청 종류·신규 봉·루프 종료 시각·유니버스 해시

그 밖의 코드(우선순위 큐·야후 증분/전량 분기·네이버 보강·커서 저장)는 한 글자도 바꾸지 않는다.
생성물은 `research/.p91_kr/probe.py` 이며, 운영 check.sh 는 건드리지 않는다.
"""
from pathlib import Path
import re
import sys

WS = Path("<WORKSPACE>")
SRC = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh"
OUT = Path(__file__).with_name("probe.py")

text = SRC.read_text(encoding="utf-8")
m = re.search(r"python3 - <<'PY'\n(.*?)\nPY\n", text, re.S)
if not m:
    sys.exit("python heredoc not found")
body = m.group(1)

# ── 1) 예산
assert "TIME_BUDGET_SEC = 42.0" in body
body = body.replace(
    "TIME_BUDGET_SEC = 42.0",
    'TIME_BUDGET_SEC = float(os.environ.get("KR_PROBE_BUDGET", "42"))')
# ── 2) in_session 강제
anchor_in = "    in_session = (not test_postclose) and trading_day and ((9, 0) <= hm <= (15, 45))"
assert anchor_in in body
body = body.replace(anchor_in, "    in_session = True  # PROBE")

# ── 3) 계측
anchor_conn = ('    conn = sqlite3.connect(DB_PATH, timeout=30)\n'
               '    conn.execute("PRAGMA busy_timeout=30000")\n'
               '    init_db(conn)')
assert anchor_conn in body
body = body.replace(anchor_conn, anchor_conn + """
    # ── PROBE 계측 시작
    import hashlib as _hl
    _probe_visited, _probe_prio = [], []
    _probe_uni_sha = _hl.sha1(",".join(sorted(universe)).encode()).hexdigest()[:16]
    _probe_started_ep = int(time.time())
    _probe_t_conn = time.monotonic() - START_MONO""")

anchor_loop = '        info = universe[code]\n        ysym = info["yahoo_sym"]'
assert anchor_loop in body
body = body.replace(anchor_loop, anchor_loop + """
        _probe_visited.append(ysym)
        if is_priority:
            _probe_prio.append(ysym)""")

anchor_end = ('\n    db_tot, db_syms = conn.execute("SELECT COALESCE(SUM(candles_saved), 0), '
              'COUNT(CASE WHEN candles_saved > 0 THEN 1 END) FROM fetch_log").fetchone()')
assert body.count(anchor_end) == 1, body.count(anchor_end)
body = body.replace(anchor_end, """
    _probe_loop_end = time.monotonic() - START_MONO
    _probe_new_receipts = conn.execute("SELECT COUNT(*) FROM bar_receipts WHERE received_at >= ?",
                                       (_probe_started_ep,)).fetchone()[0]
""" + anchor_end)

anchor_while = '    while (pq_idx < len(priority_queue) or processed < len(rotation_order))'
assert body.count(anchor_while) == 1
body = body.replace(anchor_while, '    _probe_loop_start = round(time.monotonic() - START_MONO, 2)\n' + anchor_while)
body = body.replace('''    slot_key = f"{today_str}-{now.hour:02d}-{now.minute // 30}"''', '''    save_json(Path(os.environ.get("KR_PROBE_OUT", "probe_result.json")), {
        "budget_s": TIME_BUDGET_SEC,
        "py_elapsed_s": round(time.monotonic() - START_MONO, 2),
        "loop_end_s": round(_probe_loop_end, 2),
        "tail_s": round(time.monotonic() - START_MONO - _probe_loop_end, 2),
        "t_conn_s": round(_probe_t_conn, 2),
        "universe_size": len(universe),
        "universe_sha16": _probe_uni_sha,
        "visited": len(_probe_visited),
        "visited_unique": len(set(_probe_visited)),
        "priority_visited": len(_probe_prio),
        "rotation_processed": processed,
        "idx_start": cursor.get("next_idx", 0) % len(sorted_codes),
        "idx_end": idx,
        "errors": errors,
        "yahoo_requests": yahoo_requests,
        "yahoo_window": yahoo_window,
        "yahoo_full": yahoo_full,
        "yahoo_429": yahoo_429,
        "naver_targets": len(hot_infos),
        "naver_symbols": naver_syms,
        "naver_rows": naver_rows,
        "naver_errors": naver_errors,
        "naver_skipped": naver_skipped,
        "naver_seconds": naver_sec,
        "new_receipts": _probe_new_receipts,
        "loop_start_s": _probe_loop_start,
        "visited_syms": _probe_visited,
    }, )

    slot_key = f"{today_str}-{now.hour:02d}-{now.minute // 30}"''')

OUT.write_text(body + "\n", encoding="utf-8")
print("wrote", OUT, len(body), "bytes")
