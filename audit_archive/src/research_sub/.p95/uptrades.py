"""95차 — UP 전진검증 장부 통합 로더 (읽기 전용). 94차 §1-1 방식과 동일."""
import json, os, datetime

BASE = "scheduled-actions/📊-업비트-전진검증-채점/state/"
KST = datetime.timezone(datetime.timedelta(hours=9))


def _norm_ts(s):
    if not s:
        return None
    s = s.replace("+09:00", "").replace("Z", "")
    return s[:19].replace(" ", "T")


def load_all():
    """union of the three ledgers' closed rows + archive jsonl, keyed by id."""
    rows = []
    for f in ["forward_trades_gen3.json", "forward_trades_zvol.json", "forward_trades_gen2.json"]:
        p = os.path.join(BASE, f)
        if os.path.exists(p):
            rows += json.load(open(p)).get("closed", [])
    ap = os.path.join(BASE, "forward_trades_closed_archive.jsonl")
    arch = [json.loads(l) for l in open(ap) if l.strip()]
    uni = {}
    for r in rows + arch:
        rid = r.get("id")
        if not rid:
            continue
        prev = uni.get(rid)
        if prev is None or (len(json.dumps(r)) > len(json.dumps(prev))):
            uni[rid] = r
    return uni, arch, rows


def closed_list(uni):
    out = []
    for r in uni.values():
        if r.get("status") != "closed":
            continue
        if r.get("pnl_pct") is None:
            continue
        r = dict(r)
        r["entry_ts"] = _norm_ts(r.get("entry_ts"))
        r["exit_ts"] = _norm_ts(r.get("exit_ts"))
        r["settled_at"] = _norm_ts(r.get("settled_at")) or r["exit_ts"]
        out.append(r)
    out.sort(key=lambda r: (r["settled_at"] or "", r["id"]))
    return out
