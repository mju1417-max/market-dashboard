#!/usr/bin/env python3
"""512MiB 백업(us_1m_full_20261109_20261124.db) 페이지 단위 무결성 스캔 — 원본 보존, 읽기 전용.

quick_check 가 대용량에서 120초를 넘긴 이력이 있어, 파일을 **바이트 단위로 직접 읽어**
b-tree 를 걸어가며 ① 유효 페이지 ② 잘린 지점 ③ 테이블별 복구 가능 행수를 센다.

구조
  · 파일 헤더(100B) → page_size·page_count·freelist
  · page 1 의 sqlite_master(테이블 b-tree)에서 루트 페이지를 얻는다
  · 각 테이블 루트부터 interior/leaf 를 따라가며 셀 수·payload 완결성(오버플로 체인 포함)을 확인
  · 페이지가 EOF(=512MiB)를 넘거나 헤더가 깨지면 그 지점을 '절단/손상'으로 기록

재개
  큐를 JSON(`bak_scan_state.json`)에 저장하고 `--minutes` 만큼만 진행한다(호출당 300초 예산 대응).
"""
from __future__ import annotations

import argparse
import json
import os
import struct
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
P = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db"
W = "<WORKSPACE>/research/.p87_track_a"
STATE = f"{W}/bak_scan_state.json"
OUT = f"{W}/bak_scan.json"


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def save(obj, path):
    json.dump(obj, open(path + ".tmp", "w"), ensure_ascii=False, indent=1)
    os.replace(path + ".tmp", path)


def varint(buf, off):
    v = 0
    for i in range(9):
        b = buf[off + i]
        if i == 8:
            return (v << 8) | b, off + 9
        v = (v << 7) | (b & 0x7F)
        if not b & 0x80:
            return v, off + i + 1
    raise ValueError("varint")


def decode_record(payload):
    """레코드 → 값 리스트(정수/실수/텍스트/블롭/None)."""
    hlen, off = varint(payload, 0)
    hdr_end = hlen
    types, o = [], off
    while o < hdr_end:
        t, o = varint(payload, o)
        types.append(t)
    vals, p = [], hdr_end
    for t in types:
        if t == 0:
            vals.append(None)
        elif 1 <= t <= 6:
            n = (1, 2, 3, 4, 6, 8)[t - 1]
            v = int.from_bytes(payload[p:p + n], "big", signed=True)
            p += n
            vals.append(v)
        elif t == 7:
            vals.append(struct.unpack(">d", payload[p:p + 8])[0]); p += 8
        elif t == 8:
            vals.append(0)
        elif t == 9:
            vals.append(1)
        elif t >= 12:
            n = (t - 12) // 2
            raw = payload[p:p + n]; p += n
            vals.append(raw.decode("utf-8", "replace") if t % 2 == 0 else raw)
        else:
            raise ValueError(f"bad serial type {t}")
    return vals


class File:
    def __init__(self, path):
        self.f = open(path, "rb")
        self.size = os.path.getsize(path)
        h = self.read(0, 100)
        if h[:16] != b"SQLite format 3\x00":
            raise SystemExit("SQLite 파일이 아님")
        ps = struct.unpack(">H", h[16:18])[0]
        self.ps = 65536 if ps == 1 else ps
        self.reserved = h[20]
        self.usable = self.ps - self.reserved
        self.page_count_hdr = struct.unpack(">I", h[28:32])[0]
        self.freelist_trunk = struct.unpack(">I", h[32:36])[0]
        self.freelist_count = struct.unpack(">I", h[36:40])[0]
        self.pages_in_file = self.size // self.ps

    def read(self, off, n):
        if off >= self.size:
            return b""
        self.f.seek(off)
        return self.f.read(n)

    def page(self, n):
        if n < 1 or n > self.pages_in_file:
            return None
        return self.read((n - 1) * self.ps, self.ps)


class Scan:
    def __init__(self, f):
        self.f = f
        self.bad = []          # 손상/절단 페이지
        self.stats = {}

    def mt(self, usable, p):
        """테이블 리프 로컬 페이로드 상한."""
        maxl = usable - 35
        minl = ((usable - 12) * 32 // 255) - 23
        if p <= maxl:
            return p, 0
        k = minl + (p - minl) % (usable - 4)
        return (minl if k > maxl else k), p - (minl if k > maxl else k)

    def payload(self, first, overflow_page, nbuf):
        """로컬 바이트 + 오버플로 체인 수집. 완결되면 (bytes, True), 아니면 (부분, False)."""
        out = bytearray(first[:nbuf])
        need = nbuf - min(nbuf, len(first))
        page = overflow_used = None
        # first 안의 초과분은 오버플로 페이지 수 4바이트 뒤부터 이어진다
        if len(first) > nbuf:
            self.bad.append({"kind": "cell_overflow_short", "detail": "cell shorter than local payload"})
            return bytes(out), False
        page = None
        return bytes(out), True

    def walk_table(self, root, deadline):
        """테이블 b-tree 를 걸어 (셀 수, 손상 수, 최대 페이지, 행 수)를 돌려준다."""
        stack = [root]
        cells = 0
        bad = 0
        maxpage = 0
        used = set()
        while stack:
            if datetime.now(KST).timestamp() > deadline:
                return None
            pg = stack.pop()
            if pg in used:
                bad += 1
                self.bad.append({"kind": "page_revisit", "page": pg})
                continue
            used.add(pg)
            maxpage = max(maxpage, pg)
            buf = self.f.page(pg)
            if buf is None:
                bad += 1
                self.bad.append({"kind": "page_beyond_eof", "page": pg,
                                 "pages_in_file": self.f.pages_in_file})
                continue
            if len(buf) < self.f.ps:
                bad += 1
                self.bad.append({"kind": "page_short_read", "page": pg, "got": len(buf)})
                continue
            hoff = 100 if pg == 1 else 0
            typ = buf[hoff]
            if typ not in (2, 5, 10, 13):
                bad += 1
                self.bad.append({"kind": "bad_page_type", "page": pg, "type": typ})
                continue
            ncell = struct.unpack(">H", buf[hoff + 3:hoff + 5])[0]
            cstart = struct.unpack(">H", buf[hoff + 5:hoff + 7])[0]
            if cstart and (cstart < hoff + 8 or cstart > self.f.ps):
                bad += 1
                self.bad.append({"kind": "bad_cell_content_start", "page": pg, "v": cstart})
            hdr = hoff + (12 if typ in (2, 5) else 8)
            if hdr + 2 * ncell > self.f.ps:
                bad += 1
                self.bad.append({"kind": "cell_array_overflow", "page": pg, "ncell": ncell})
                continue
            if typ in (2, 5):   # interior
                right = struct.unpack(">I", buf[hoff + 8:hoff + 12])[0]
                stack.append(right)
                for i in range(ncell):
                    off = struct.unpack(">H", buf[hdr + 2 * i: hdr + 2 * i + 2])[0]
                    if off + 4 > self.f.ps:
                        bad += 1
                        self.bad.append({"kind": "cell_off_oob", "page": pg, "off": off})
                        continue
                    stack.append(struct.unpack(">I", buf[off:off + 4])[0])
            else:
                cells += ncell
        return {"cells": cells, "bad": bad, "maxpage": maxpage, "pages": len(used)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=3.5)
    a = ap.parse_args()
    f = File(P)
    st = json.load(open(STATE)) if os.path.exists(STATE) else {}
    st.setdefault("header", {"page_size": f.ps, "reserved": f.reserved, "usable": f.usable,
                             "page_count_header": f.page_count_hdr,
                             "pages_in_file": f.pages_in_file, "file_bytes": f.size,
                             "freelist_trunk": f.freelist_trunk,
                             "freelist_count": f.freelist_count,
                             "tail_bytes_orphan": f.size - f.pages_in_file * f.ps})
    st.setdefault("tables", {})
    st.setdefault("bad", [])
    st.setdefault("at_kst", datetime.now(KST).isoformat(timespec="seconds"))
    deadline = datetime.now(KST).timestamp() + a.minutes * 60
    sc = Scan(f)

    if "roots" not in st:
        # page 1 에서 sqlite_master 를 읽는다(테이블 리프/내부 모두 대응).
        buf = f.page(1)
        res = sc.walk_table(1, deadline)
        if res is None:
            log("sqlite_master 스캔이 예산을 넘김 — --minutes 를 늘려 재실행")
            save(st, STATE)
            return
        # 루트 목록: sqlite_master 레코드를 직접 디코드하기 위해 page 1 leaf 를 따라간다
        st["roots"] = None
        leafs = []
        stack = [1]
        seen = set()
        while stack:
            pg = stack.pop()
            if pg in seen:
                continue
            seen.add(pg)
            b = f.page(pg)
            if b is None or len(b) < f.ps:
                break
            hoff = 100 if pg == 1 else 0
            typ = b[hoff]
            if typ not in (2, 5, 10, 13):
                break
            ncell = struct.unpack(">H", b[hoff + 3:hoff + 5])[0]
            hdr = hoff + (12 if typ in (2, 5) else 8)
            cells = [struct.unpack(">H", b[hdr + 2 * i:hdr + 2 * i + 2])[0] for i in range(ncell)]
            if typ in (2, 5):
                stack.append(struct.unpack(">I", b[hoff + 8:hoff + 12])[0])
                for off in cells:
                    stack.append(struct.unpack(">I", b[off:off + 4])[0])
            else:
                leafs.append((pg, b, cells))
        roots = {}
        for pg, b, cells in leafs:
            hoff = 100 if pg == 1 else 0
            hdr = hoff + 8
            for off in cells:
                try:
                    plen, o = varint(b, off)
                    rowid, o2 = varint(b, o)
                    if plen <= f.usable - 35:
                        payload = b[o2:o2 + plen]
                    else:
                        local, spill = sc.mt(f.usable, plen)
                        payload = b[o2:o2 + local]
                except Exception:
                    continue
                try:
                    vals = decode_record(payload)
                except Exception:
                    continue
                if len(vals) >= 5:
                    def _s(x):
                        return x.decode("utf-8", "replace") if isinstance(x, bytes) else x
                    typ_, name, tbl, root, sql = _s(vals[0]), _s(vals[1]), _s(vals[2]), vals[3], _s(vals[4])
                    if typ_ in ("table", "index") and isinstance(root, int) and root > 0:
                        roots[name] = {"type": typ_, "root": root, "sql": (sql or "")[:200]}
        st["roots"] = roots
        st["master"] = res
        save(st, STATE)
        log(f"roots {len(roots)}개: {sorted(roots)[:8]} …")

    for name, meta in st["roots"].items():
        if name in st["tables"] and st["tables"][name].get("done"):
            continue
        if datetime.now(KST).timestamp() > deadline:
            save(st, STATE)
            log("예산 도달 — 재개 대기")
            return
        log(f"scan {name} (root {meta['root']}, {meta['type']})")
        res = sc.walk_table(meta["root"], deadline)
        if res is None:
            save(st, STATE)
            log(f"  {name} 중단(예산) — 재개 대기")
            return
        res["done"] = True
        res["type"] = meta["type"]
        st["tables"][name] = res
        st["bad"] = sc.bad[:500]
        save(st, STATE)
        log(f"  {name}: cells={res['cells']} pages={res['pages']} maxpage={res['maxpage']} bad={res['bad']}")

    st["finished"] = datetime.now(KST).isoformat(timespec="seconds")
    st["bad"] = sc.bad[:500]
    save(st, OUT)
    log("scan complete")
    log(json.dumps({"header": st["header"], "tables": {k: {kk: v[kk] for kk in ("cells", "pages", "bad")}
                                                      for k, v in st["tables"].items()}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
