#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_b_common.py — 제68차 트랙B 공용 엔진.

경계(절대): 운영 수집기·동결전략·`D70c`·예산·모의투자/실거래 코드·운영 원본 원장은
**읽기/임포트만** 한다. 쓰기는 `research/.p68_track_b/` 및 p68 산출물 경로에만 한다.
자동주문 0 · 유료 0 · 신규 예약 0 · GitHub push 0 · 원본 삭제 0.

제공
  · 경로·상수·해시·JSON·통계 도우미
  · p65 트랙B 90일 패널/p67 사건 읽기(읽기 전용) → 전략 사건 dict 생성
  · 업비트 1분봉/수신기록 읽기(읽기 전용, temp_store=MEMORY: /tmp 128MB tmpfs 회피)
  · 시간순 5분 포트폴리오 엔진(p67 공용, 무수정 임포트)
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p67_track_b_common as P           # noqa: E402  (읽기 전용 재사용)
import p66_track_b_tracker as T          # noqa: E402

ROOT = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT68 = ROOT / ".p68_track_b"
DATA = ROOT / ".p64_long_data"
P65B = ROOT / ".p65_track_b"
P67OUT = ROOT / ".p67_track_b"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc

SHADOW_DB = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
SHADOW_STATE = SHADOW_DB.parent
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
KR_DB = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
US_DB = WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db"
OP_STATE = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
FROZEN_P54 = ROOT / ".p54_shadow" / "frozen_prototypes.json"
P54_PY = ROOT / "p54_track_b_precursor_chasing.py"
TG_CFG = ROOT / ".telegram_config.json"

REPORT = ROOT / "reports" / "gpt_68th_track_b_20261123.md"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_68th_track_b_20261123.json"
VERIFY = ROOT / "test_results" / "verify_p68_track_b_20261123.json"

# 사건 정의(p67·p65 사전 고정과 동일)
CUT = 0.861486
COOLDOWN_MIN = 360
CAPITAL = 100.0
HORIZONS = {"2h": 7200, "6h": 21600, "24h": 86400, "72h": 259200}
HBINS = {"2h": 24, "6h": 72, "24h": 288, "72h": 864}
LEVELS = (5.0, 10.0, 20.0)
SPLITS = ("DEV", "VAL", "OOS", "RETRO")


def now_kst() -> str:
    return datetime.now(KST).replace(microsecond=0).isoformat()


def kst(ts) -> str:
    return datetime.fromtimestamp(int(ts), KST).replace(microsecond=0).isoformat()


def r_(x, d=4):
    if x is None:
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return round(v, d) if np.isfinite(v) else None


def jsave(path: Path, obj) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=_jd), encoding="utf-8")
    tmp.replace(path)
    return path


def _jd(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.ndarray,)):
        return o.tolist()
    return str(o)


def jload(path: Path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def sha_obj(obj) -> str:
    s = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=_jd)
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def ro(path: Path, timeout: float = 30.0) -> sqlite3.Connection:
    """읽기 전용 연결. /tmp(128MB tmpfs) 회피를 위해 temp_store=MEMORY."""
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=timeout)
    con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA query_only=1")
    return con


# ─────────────────────────────────────────────────────────────── 통계
def auc(x, y):
    x = np.asarray(x, float)
    y = np.asarray(y, int)
    ok = np.isfinite(x)
    x, y = x[ok], y[ok]
    if y.sum() == 0 or (1 - y).sum() == 0:
        return None
    order = np.argsort(x, kind="stable")
    ranks = np.empty(x.size)
    ranks[order] = np.arange(1, x.size + 1)
    n1 = int(y.sum())
    n0 = x.size - n1
    return float((ranks[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def spearman(a, b):
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    ok = np.isfinite(a) & np.isfinite(b)
    a, b = a[ok], b[ok]
    if a.size < 3:
        return None
    ra = np.argsort(np.argsort(a, kind="stable"), kind="stable").astype(float)
    rb = np.argsort(np.argsort(b, kind="stable"), kind="stable").astype(float)
    ra -= ra.mean()
    rb -= rb.mean()
    den = np.sqrt((ra * ra).sum() * (rb * rb).sum())
    return float((ra * rb).sum() / den) if den > 0 else None


def ece(pred, obs, k=10):
    p = np.asarray(pred, float)
    y = np.asarray(obs, float)
    ok = np.isfinite(p) & np.isfinite(y)
    p, y = p[ok], y[ok]
    if p.size == 0:
        return None, []
    edges = np.quantile(p, np.linspace(0, 1, k + 1))
    edges[0], edges[-1] = -1e-9, 1 + 1e-9
    bins = []
    e = 0.0
    for i in range(k):
        m = (p >= edges[i]) & (p < edges[i + 1] if i < k - 1 else p <= edges[i + 1])
        if m.sum() == 0:
            continue
        conf, acc = float(p[m].mean()), float(y[m].mean())
        e += m.sum() / p.size * abs(conf - acc)
        bins.append({"n": int(m.sum()), "conf": r_(conf, 4), "acc": r_(acc, 4),
                     "gap": r_(conf - acc, 4)})
    return float(e), bins


def boot_mean(values, groups=None, n=5000, seed=68, cluster=True):
    v = np.asarray(values, float)
    ok = np.isfinite(v)
    v = v[ok]
    if v.size == 0:
        return None
    if cluster and groups is not None:
        g = np.asarray(groups)[ok]
        ug = np.unique(g)
        idx = {u: np.where(g == u)[0] for u in ug}
        rng = np.random.default_rng(seed)
        out = []
        for _ in range(n):
            pick = rng.choice(ug, size=ug.size, replace=True)
            vv = np.concatenate([v[idx[u]] for u in pick])
            out.append(vv.mean())
        b = np.array(out)
    else:
        rng = np.random.default_rng(seed)
        b = v[rng.integers(0, v.size, size=(n, v.size))].mean(axis=1)
    return [r_(float(np.percentile(b, 2.5))), r_(float(np.percentile(b, 97.5)))]


def mdd(eq):
    eq = np.asarray(eq, float)
    if eq.size == 0:
        return None
    peak = np.maximum.accumulate(eq)
    with np.errstate(invalid="ignore", divide="ignore"):
        dd = eq / peak - 1.0
    v = np.nanmin(dd)
    return r_(float(v * 100)) if np.isfinite(v) else None


# ─────────────────────────────────────────────────────────────── p65 패널(읽기 전용)
def load_panel(feats=False, splits=SPLITS):
    S = P.load_panel(splits=splits, feats=feats)
    return S


def build_event(S, i, split):
    """패널 행 → p67 공용 포트폴리오 엔진이 먹는 사건 dict."""
    e = int((int(S["ts"][i]) - T.MIN0) // 60 // T.TICK) + 1
    s24 = P._strat24(S, i, e)
    s72 = P._strat72(S, i, e)
    return {
        "market": str(S["market"][i]), "split": str(split), "ts": int(S["ts"][i]),
        "bin": e - 1, "entry_bin": e, "score": float(S["p5_72h"][i]) if np.isfinite(S["p5_72h"][i]) else 0.0,
        "gidx": int(S["gidx"][i]), "i": int(i),
        "entry_px": float(S["entry_px"][i]) if np.isfinite(S["entry_px"][i]) else None,
        "cost_bps": float(S["cost_base"][i]) if np.isfinite(S["cost_base"][i]) else 63.248,
        "cost_stress_bps": float(S["cost_stress"][i]) if np.isfinite(S["cost_stress"][i]) else 66.427,
        "fill_ok": int(S["fill_ok"][i]) if "fill_ok" in S else 1,
        "slot": int(S["slot"][i]),
        "s24": s24, "s72": s72,
        "mfe72_pct": r_(float(S["mfe_72h"][i]) * 100) if np.isfinite(S["mfe_72h"][i]) else None,
        "mae72_pct": r_(float(S["mae_72h"][i]) * 100) if np.isfinite(S["mae_72h"][i]) else None,
        "r24_pct": r_(float(S["r_24h"][i]) * 100) if np.isfinite(S["r_24h"][i]) else None,
        "r72_pct": r_(float(S["r_72h"][i]) * 100) if np.isfinite(S["r_72h"][i]) else None,
        "pend24": int(S["pend_24h"][i]), "pend72": int(S["pend_72h"][i]),
        "p_up5_72h": r_(float(S["p5_72h"][i]), 6) if np.isfinite(S["p5_72h"][i]) else None,
    }


# ─────────────────────────────────────────────────────────────── 업비트 1분봉(읽기 전용)
def _iso_utc(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def bars_from_db(db: Path, key: str, syms, t_from: int, t_to: int):
    """1분봉 → {sym: {ts(epoch),open,...,volume}}. ts_utc TEXT/INT 둘 다 지원."""
    con = ro(db)
    ttype = con.execute("select typeof(ts_utc) from candles_1m limit 1").fetchone()[0]
    want = sorted(set(map(str, syms)))
    is_txt = (ttype == "text")
    a = _iso_utc(t_from) if is_txt else int(t_from)
    b = _iso_utc(t_to) if is_txt else int(t_to)
    out = {}
    CH = 400
    for i in range(0, len(want), CH):
        chunk = want[i:i + CH]
        marks = ",".join("?" * len(chunk))
        rows = con.execute(
            f"select {key}, ts_utc, open, high, low, close, volume from candles_1m "
            f"where {key} in ({marks}) and ts_utc>=? and ts_utc<=? order by {key}, ts_utc",
            (*chunk, a, b)).fetchall()
        for k, ts, o, h, l, c, v in rows:
            d = out.setdefault(k, {k2: [] for k2 in ("ts", "open", "high", "low", "close", "volume")})
            d["ts"].append(int(datetime.fromisoformat(ts).replace(tzinfo=UTC).timestamp())
                            if is_txt else int(ts))
            d["open"].append(o)
            d["high"].append(h)
            d["low"].append(l)
            d["close"].append(c)
            d["volume"].append(v)
    con.close()
    for d in out.values():
        for k2 in d:
            d[k2] = np.asarray(d[k2], dtype=np.float64)
    return out


def up_bars(markets, t_from, t_to):
    """업비트 1분봉 → {market: {ts,open,high,low,close,volume}}. 읽기 전용."""
    return bars_from_db(UP_DB, "market", markets, t_from, t_to)


def up_receipts(markets, t_from, t_to):
    """봉별 최초 수신시각 → {(market, bar_ts): first_received}. bar_receipts.bar_ts 는 epoch int."""
    con = ro(UP_DB)
    want = sorted(set(map(str, markets)))
    out = {}
    CH = 400
    for i in range(0, len(want), CH):
        chunk = want[i:i + CH]
        marks = ",".join("?" * len(chunk))
        for mk, bt, rc in con.execute(
                "select market, bar_ts, min(received_at) from bar_receipts "
                f"where market in ({marks}) and bar_ts>=? and bar_ts<=? group by market, bar_ts",
                (*chunk, int(t_from), int(t_to))):
            out[(mk, int(bt))] = int(rc)
    con.close()
    return out


# ─────────────────────────────────────────────────────────────── 텔레그램(0원)
def send_telegram(text: str, dry: bool = False):
    cfg = jload(TG_CFG) or {}
    token = cfg.get("bot_token") or os.environ.get("TELEGRAM_BOT_TOKEN")
    chat = cfg.get("chat_id") or os.environ.get("TELEGRAM_CHAT_ID")
    if dry or not token or not chat:
        return {"sent": False, "reason": "dry" if dry else "no_config"}
    import urllib.parse
    import urllib.request
    data = urllib.parse.urlencode({"chat_id": chat, "text": text,
                                   "disable_web_page_preview": "true"}).encode()
    try:
        with urllib.request.urlopen(
                f"https://api.telegram.org/bot{token}/sendMessage", data, timeout=12) as r:
            return {"sent": True, "status": r.status}
    except Exception as e:                       # noqa: BLE001
        return {"sent": False, "reason": str(e)[:200]}
