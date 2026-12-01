#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 패널 입출력 — 작업공간 단일 파일 512MiB 한도 때문에 큰 패널은 조각(part)으로 저장한다."""
from __future__ import annotations

import glob
import json
import os

import numpy as np

OUT = os.path.join("<WORKSPACE>", "research", ".p98")
ROW_KEYS = ["sym", "ts", "day", "tod", "F", "X", "NF", "c", "ent1", "ent3", "ent5",
            "lab0", "labd", "diag", "net", "rs60", "rs15", "breadth"]
META_KEYS = ["FN", "NFN", "NETN", "DIAGN", "symbols"]
SHARD_ROWS = 600_001


def save_panel(mkt, out):
    n = len(out["ts"])
    nsh = max(1, int(np.ceil(n / SHARD_ROWS)))
    for f in glob.glob(os.path.join(OUT, f"panel_{mkt}_part*.npz")) + [os.path.join(OUT, f"panel_{mkt}.npz")]:
        if os.path.exists(f):
            os.remove(f)
    paths = []
    for s in range(nsh):
        a, b = s * SHARD_ROWS, min((s + 1) * SHARD_ROWS, n)
        d = {k: out[k][a:b] for k in ROW_KEYS}
        if s == 0:
            for k in META_KEYS:
                d[k] = out[k]
        p = os.path.join(OUT, f"panel_{mkt}_part{s + 1}of{nsh}.npz")
        np.savez_compressed(p, **d)
        paths.append(p)
        assert os.path.getsize(p) < 512 * 1024 * 1024, f"{p} exceeds 512MiB"
    return paths


def load_panel(mkt, keys=None):
    parts = sorted(glob.glob(os.path.join(OUT, f"panel_{mkt}_part*.npz")))
    if not parts:
        single = os.path.join(OUT, f"panel_{mkt}.npz")
        d = np.load(single)
        ks = keys or (ROW_KEYS + META_KEYS)
        return {k: d[k] for k in ks if k in d}
    ks = keys or (ROW_KEYS + META_KEYS)
    out = {}
    for i, p in enumerate(parts):
        d = np.load(p)
        for k in ks:
            if k not in d:
                continue
            if k in META_KEYS:
                if i == 0:
                    out[k] = d[k]
            else:
                out.setdefault(k, []).append(d[k])
    for k in list(out):
        if isinstance(out[k], list):
            out[k] = np.concatenate(out[k])
    return out


def load_meta():
    p = os.path.join(OUT, "build_meta.json")
    return json.load(open(p)) if os.path.exists(p) else {}
