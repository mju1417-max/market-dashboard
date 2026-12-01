#!/usr/bin/env python3
"""P121 — 미래봉 절단·교란 불변성 검증(US 1h). P120 inv120 코드를 그대로 쓰되 출력만 .p121로."""
import sys

sys.path.insert(0, "<WORKSPACE>/research/.p120")
import inv120  # noqa: E402

if __name__ == "__main__":
    inv120.P.BASE = "<WORKSPACE>/research/.p121/"
    inv120.main("hourly", "US")
