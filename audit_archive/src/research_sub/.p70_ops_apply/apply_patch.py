#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p70_ops_apply/apply_patch.py — `patch`/`git` 가 없는 환경에서 unified diff 적용.

`patch --check` 와 같은 방식으로 **모든 hunk 의 context/old line 이 정확히 일치할 때만** 쓴다.
불일치가 하나라도 있으면 아무것도 쓰지 않고 실패(exit 2)한다.

사용: python3 research/.p70_ops_apply/apply_patch.py --patch P --target T [--check] [--out O]
"""
import argparse
import re
import sys
from pathlib import Path

HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def parse(text):
    files = []
    cur = None
    i = 0
    lines = text.splitlines(keepends=False)
    while i < len(lines):
        ln = lines[i]
        if ln.startswith("--- "):
            old = ln[4:].strip()
            new = lines[i + 1][4:].strip() if i + 1 < len(lines) and lines[i + 1].startswith("+++ ") else None
            cur = {"old": old, "new": new, "hunks": []}
            files.append(cur)
            i += 2
            continue
        m = HUNK.match(ln)
        if m and cur is not None:
            os_, oc, ns, nc = m.group(1), m.group(2), m.group(3), m.group(4)
            h = {"old_start": int(os_), "old_len": int(oc) if oc is not None else 1,
                 "new_start": int(ns), "new_len": int(nc) if nc is not None else 1, "lines": []}
            i += 1
            while i < len(lines):
                b = lines[i]
                if b.startswith("@@") or b.startswith("--- "):
                    break
                if b.startswith("diff ") or b.startswith("index "):
                    break
                if b.startswith("\\"):
                    i += 1
                    continue
                tag, body = (b[:1], b[1:]) if b[:1] in (" ", "+", "-") else (" ", b)
                h["lines"].append((tag, body))
                i += 1
            cur["hunks"].append(h)
            continue
        i += 1
    return files


def apply_hunks(src_lines, hunks):
    out = []
    pos = 0          # 0-based index into src_lines
    for h in hunks:
        start = h["old_start"] - 1 if h["old_len"] > 0 else h["old_start"]
        if start < pos:
            raise SystemExit("hunk 순서 역전: @@ -%d" % h["old_start"])
        # context/old 가 src 의 start 위치와 정확히 일치하는지 확인
        idx = start
        body_old = [body for tag, body in h["lines"] if tag in (" ", "-")]
        window = src_lines[start:start + len(body_old)]
        if window != body_old:
            # 앞쪽으로 살짝 밀린 경우(펌웨어 diff 관용) 허용하지 않는다 — 정확 적용만.
            raise SystemExit("hunk 불일치 @@ -%d :\n  want=%r\n  got =%r"
                             % (h["old_start"], body_old[:3], window[:3]))
        out.extend(src_lines[pos:start])
        for tag, body in h["lines"]:
            if tag in (" ", "-"):
                idx += 1
            if tag == " ":
                out.append(body)
            elif tag == "+":
                out.append(body)
            # '-' 는 버린다
        pos = start + len(body_old)
    out.extend(src_lines[pos:])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--patch", required=True)
    ap.add_argument("--target", required=True)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    pf = parse(Path(a.patch).read_text(encoding="utf-8"))
    if len(pf) != 1:
        raise SystemExit("patch 파일에 대상이 %d개 — 1개만 지원" % len(pf))
    src = Path(a.target).read_text(encoding="utf-8").splitlines(keepends=False)
    new = apply_hunks(src, pf[0]["hunks"])
    print("OK hunks=%d lines %d -> %d" % (len(pf[0]["hunks"]), len(src), len(new)))
    if a.check:
        return 0
    outp = Path(a.out) if a.out else Path(a.target)
    outp.write_text("\n".join(new) + "\n", encoding="utf-8")
    print("wrote", outp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
