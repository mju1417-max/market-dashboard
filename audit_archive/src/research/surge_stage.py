#!/usr/bin/env python3
"""research/surge_stage.py — surge_miner 단계 실행기(state machine + 체크포인트 + 분할 재개).

왜 필요한가 (제30차 P0-A)
  2세대 엔진은 한국 기준 125초(실측)가 걸려 60초 예약 창에서 완주할 수 없었다. 그래서 29차까지는
  "45초에서 잘림 → not_finished" 로 남는 것이 최선이었고, 폭등공식의 일일 자동 갱신은 비어 있었다.

  이 모듈은 같은 계산을 **단계(state machine)** 와 **배치(chunk)** 로 나눠 40초 안에 끝나는 회차를
  여러 번 쌓아 완성한다. 계산 정의는 일괄 실행과 한 자리도 다르지 않다(종목 단위로 독립 계산,
  규칙 격자는 (beam,pool) 순서를 보존한 채 분할). 파리티는 verify_kr_surge_miner_stage.py 가
  실데이터로 검증한다.

상태 머신
  PENDING → PREPARED → FEATURES_DONE → SEARCH_DONE → EVALUATED → VERIFIED → PUBLISHED
  중단/예산소진 INCOMPLETE, 오류 ERROR (마지막 정상 산출물은 그대로 보존)

체크포인트 키(전부 기록)
  market, experiment_id, data_cutoff, last_complete_session, universe_hash, source_db_id,
  feature_version, label_version, cost_version, session_calendar_version, hypothesis_family_hash,
  code_sha, chunk_id, completed_count, total_count, file_hash, started_at, completed_at
  + stage, status, units(단계별 진행·시각·산출물 해시), db_read(읽기전용 증적), history

원칙
  · 입력 시점/시그니처가 바뀌면 이전 청크를 재사용하지 않고 **새 실험으로 분기**한다.
  · 산출물은 임시파일 → fsync → os.replace 로만 쓴다(중간 실패 시 이전 것 유지).
  · 수집 DB 는 mode=ro + query_only 로만 연다(읽기 전용, 스냅숏도 만들지 않는다).
  · 중복 실행은 flock 으로 즉시 양보한다(중복 계산 금지).
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

try:                                    # surge_miner.py 로 직접 실행될 때는 __main__ 이 엔진이다
    import __main__ as _main_mod
    if not (hasattr(_main_mod, "MARKETS") and hasattr(_main_mod, "process_market")):
        raise ImportError
    sm = _main_mod
    sys.modules.setdefault("surge_miner", _main_mod)
except ImportError:
    import surge_miner as sm

KST = timezone(timedelta(hours=9))
STAGES = ("PENDING", "PREPARED", "FEATURES_DONE", "SEARCH_DONE",
          "EVALUATED", "VERIFIED", "PUBLISHED")
TEST_KEYS = ["F", "mfe", "mae", "ev5", "ev10", "ev20", "ts", "sym", "turn",
             "f5", "f15", "f30", "bench30", "bench45", "bench60"] + sm.PKEYS
TRAIN_KEYS = ["F", "mfe", "mae", "ev5", "ev10", "ev20", "ts", "sym", "w"] + sm.PKEYS
SEARCH_PCTS = (10, 25, 50, 75, 90)
SEARCH_DEPTHS = (2, 3)
SEARCH_BEAM = 14
SEARCH_TOP_B = 400


# ── 원자적 파일 쓰기 ───────────────────────────────────────────────────────────
def atomic_write_bytes(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp%d" % os.getpid())
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, p)
    finally:
        # 교체 실패(중간 취소·디스크 오류) 시 임시파일을 남기지 않는다. 정본은 건드리지 않았다.
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
    return hashlib.sha256(data).hexdigest()


def atomic_write_json(path, obj):
    return atomic_write_bytes(path, json.dumps(obj, ensure_ascii=False, indent=1).encode())


def sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha_file(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            b = fh.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


# ── 입력 서명 ────────────────────────────────────────────────────────────────
def _h(obj):
    return sha_bytes(json.dumps(obj, sort_keys=True, ensure_ascii=False).encode())


def feature_version():
    return _h(dict(features=sm.FEATURES, W=sm.W_SURGE, H=sm.H_TRADE, D=sm.DELAY,
                   MAXFILL=sm.MAXFILL, CTRL_STRIDE=sm.CTRL_STRIDE))[:16]


def label_version():
    return _h(dict(policies=sm.POLICIES, TP=sm.TP, SL=sm.SL,
                   ev=[5, 10, 20]))[:16]


def cost_version(code):
    cfg = sm.MARKETS[code]
    return _h(dict(fee=cfg["fee"], min_turnover=cfg["min_turnover"]))[:16]


def session_calendar_version():
    p = sm.ROOT / "research" / "krx_calendar.py"
    return sha_file(p)[:16] if p.exists() else "none"


def hypothesis_family_hash():
    return _h(dict(pcts=SEARCH_PCTS, depths=SEARCH_DEPTHS, beam=SEARCH_BEAM, top_b=SEARCH_TOP_B,
                   reg_chunk=sm.REG_CHUNK, reg_min_syms=sm.REG_MIN_SYMS,
                   reg_turn_frac=sm.REG_TURN_FRAC))[:16]


def code_sha():
    out = []
    for name in ("surge_miner.py", "surge_stage.py"):
        p = sm.ROOT / "research" / name
        if p.exists():
            out.append(sha_file(p))
    return sha_bytes("|".join(out).encode())[:16]


# ── DB 읽기(읽기 전용) ────────────────────────────────────────────────────────
def ro_connect(dbp):
    conn = sqlite3.connect("file:%s?mode=ro" % dbp, uri=True, timeout=10)
    conn.execute("PRAGMA query_only=1")
    return conn


def db_info(code, cfg):
    """데이터 시점·유니버스·소스 식별자. 시그니처가 바뀌면 새 실험으로 분기한다."""
    dbp = sm.market_db(code, cfg)
    key, is_upbit = cfg["key"], code == "upbit"
    tsx = "CAST(strftime('%s', ts_utc) AS INTEGER)" if is_upbit else "ts_utc"
    if not dbp.exists():
        return dict(error="DB 없음: %s" % cfg["db"])
    conn = ro_connect(dbp)
    try:
        st = os.stat(dbp)
        mn, mx, cnt = conn.execute(
            "SELECT min(%s), max(%s), count(*) FROM candles_1m" % (tsx, tsx)).fetchone()
        syms = [r[0] for r in conn.execute("SELECT DISTINCT %s FROM candles_1m" % key)]
        per_day = conn.execute(
            "SELECT (%s+32400)/86400 AS d, count(DISTINCT %s) FROM candles_1m "
            "GROUP BY d ORDER BY d" % (tsx, key)).fetchall()
        sym_rows = conn.execute(
            "SELECT count(*), sum(n), max(n) FROM (SELECT {k}, count(*) n FROM candles_1m "
            "GROUP BY {k} HAVING count(*)>=40)".format(k=key)).fetchone()
    finally:
        conn.close()
    if not syms or mx is None:
        return dict(error="빈 DB")
    ns = len(syms)
    last_day = int(mx + 32400) // 86400
    last_session = None
    for d, n in per_day:
        if int(n) >= max(400, int(ns * 0.90)):
            last_session = int(d)
    universe_hash = sha_bytes("\n".join(map(str, syms)).encode())
    source_db_id = sha_bytes(("%s|%s|%s|%s|%s" % (dbp, st.st_size, st.st_mtime_ns, mx, cnt)).encode())[:16]
    cut = datetime.fromtimestamp(int(mx), KST)
    return dict(db=str(cfg["db"]), nsyms=ns, bars=int(cnt),
                sym_total=int(sym_rows[0] or 0), bars_read=int(sym_rows[1] or 0),
                max_bars=int(sym_rows[2] or 0),
                data_cutoff=cut.strftime("%Y-%m-%dT%H:%M+09:00"),
                data_cutoff_day=last_day,
                last_complete_session=(datetime.fromtimestamp(last_session * 86400, KST)
                                       .strftime("%Y-%m-%d") if last_session else None),
                universe_hash=universe_hash, source_db_id=source_db_id,
                day_counts={str(int(d)): int(n) for d, n in per_day})


def signatures(code, cfg):
    info = db_info(code, cfg)
    if "error" in info:
        return info
    return dict(inputs=dict(
        market=code, data_cutoff=info["data_cutoff"],
        last_complete_session=info["last_complete_session"],
        universe_hash=info["universe_hash"], source_db_id=info["source_db_id"],
        feature_version=feature_version(), label_version=label_version(),
        cost_version=cost_version(code), session_calendar_version=session_calendar_version(),
        hypothesis_family_hash=hypothesis_family_hash(), code_sha=code_sha()),
        db=info)


# ── 승격 게이트(31차 P0-7) ──────────────────────────────────────────────────
def promotion_gate(payload: dict, *, min_oos_n: int = 30) -> dict:
    """OOS(테스트 구간) 순손익이 음수인 세대는 승격하지 않는다.

    입력: 조립된 시장 결과(payload) — `rules[*].test` 의 n·ev·pos_days 를 n 가중으로 합산한다.
    출력: `{promoted, verdict, gate, oos_n, oos_ev, oos_pos_days, oos_days, reasons}`
      verdict: promoted | rejected_negative_oos | rejected_insufficient_oos | no_rules
    """
    rules = payload.get("rules") or []
    n_tot, ev_w, pos_days, days = 0, 0.0, 0, 0
    detail = []
    for r in rules:
        t = (r or {}).get("test") or {}
        n = int(t.get("n") or 0)
        ev = t.get("ev")
        if n <= 0 or ev is None:
            continue
        n_tot += n
        ev_w += float(ev) * n
        pos_days += int(t.get("pos_days") or 0)
        days += int(t.get("days") or 0)
        detail.append(dict(stage=r.get("stage"), rank=r.get("rank"), n=n, ev=ev,
                           pos_days=t.get("pos_days"), days=t.get("days")))
    oos_ev = round(ev_w / n_tot, 4) if n_tot else None
    reasons = []
    if not rules:
        verdict = "no_rules"
    elif n_tot < min_oos_n:
        verdict = "rejected_insufficient_oos"
        reasons.append("oos_n_%d<%d" % (n_tot, min_oos_n))
    elif oos_ev is None or oos_ev <= 0:
        verdict = "rejected_negative_oos"
        reasons.append("oos_ev_%s<=0" % oos_ev)
    elif pos_days < 1:
        verdict = "rejected_negative_oos"
        reasons.append("oos_pos_days_0")
    else:
        verdict = "promoted"
    return dict(promoted=(verdict == "promoted"), verdict=verdict,
                gate="oos_ev>0 and oos_pos_days>=1 and oos_n>=%d" % min_oos_n,
                oos_n=n_tot, oos_ev=oos_ev, oos_pos_days=pos_days, oos_days=days,
                reasons=reasons, per_rule=detail,
                rule=("OOS 순손익(비용 차감)이 0 이하이거나 OOS 양수 거래일이 하나도 없으면 승격하지 않는다. "
                      "규칙 자체는 후보로 게시하되 promoted=false 로 소비자(전진검증·알림)가 쓰지 않게 한다."),
                at=datetime.now(KST).isoformat(timespec="seconds"))


def experiment_id_for(code, sg):
    key = "|".join(str(sg["inputs"][k]) for k in
                   ("data_cutoff", "universe_hash", "feature_version", "hypothesis_family_hash"))
    return "%s_%s_%s" % (code, sg["inputs"]["data_cutoff"][:10].replace("-", ""), sha_bytes(key.encode())[:8])


# ── 체크포인트 ───────────────────────────────────────────────────────────────
class Runner:
    def __init__(self, market, ws, max_seconds=40.0, exp_id=None, quiet=False):
        self.code = market
        self.cfg = sm.MARKETS[market]
        self.max_seconds = float(max_seconds)
        self.t0 = time.monotonic()
        self.deadline = self.t0 + max(5.0, self.max_seconds - 2.5)
        self.quiet = quiet
        self.ws = Path(ws)
        self.ws.mkdir(parents=True, exist_ok=True)
        (self.ws / "units").mkdir(exist_ok=True)
        (self.ws / "features").mkdir(exist_ok=True)
        (self.ws / "merged").mkdir(exist_ok=True)
        self.cp_path = self.ws / "checkpoint.json"
        cp = read_json(self.cp_path, None)
        if cp is None and self.cp_path.exists():
            # 손상된 체크포인트 → 직전 정상본(.bak)으로 복구(없으면 PENDING 부터 다시)
            cp = read_json(self.ws / "checkpoint.bak.json", None)
            if cp is not None:
                atomic_write_json(self.cp_path, cp)
        self.cp = cp or {}
        self.log_lines = []
        self._lock_fh = None
        self.exp_id = exp_id

    # 로그
    def log(self, msg):
        line = "[%s] %s" % (datetime.now(KST).strftime("%H:%M:%S"), msg)
        self.log_lines.append(line)
        if not self.quiet:
            print(msg, flush=True)

    # 실행 락(중복 실행 방지) — 잡혀 있으면 즉시 양보
    def acquire(self):
        fh = open(self.ws / ".lock", "w")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            return False
        fh.write(str(os.getpid()))
        fh.flush()
        self._lock_fh = fh
        return True

    def release(self):
        if self._lock_fh:
            try:
                fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
                self._lock_fh.close()
            except Exception:
                pass
            self._lock_fh = None

    def save(self, status=None, stage=None):
        cp = self.cp
        cp["market"] = self.code
        cp["last_written_at"] = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
        if status:
            cp["status"] = status
        st = self.stage()
        cp["stage"] = st
        if stage:
            cp["stage"] = stage
        cp["completed_at"] = (cp.get("completed_at") if st == "PUBLISHED" else
                              datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
        cp["chunk_id"] = self.next_task()[0] if self.next_task() else "ALL_DONE"
        old = read_json(self.cp_path, None)
        if old:
            atomic_write_json(self.ws / "checkpoint.bak.json", old)
        atomic_write_json(self.cp_path, cp)
        return cp

    # 남은 예산
    def left(self):
        return self.deadline - time.monotonic()

    # ── 단계/진행 ──
    def unit(self, uid):
        return (self.cp.get("units") or {}).get(uid) or {}

    def unit_ok(self, uid):
        u = self.unit(uid)
        if u.get("status") != "done":
            return False
        art = u.get("artifact")
        if not art:
            return True
        p = self.ws / art
        if not p.exists():
            return False
        if u.get("file_hash") and sha_file(p) != u["file_hash"]:
            return False                     # 손상된 산출물 = 없는 것으로 본다(재계산)
        return True

    def mark(self, uid, status, **kw):
        u = self.cp.setdefault("units", {}).setdefault(uid, {})
        u["status"] = status
        u.update({k: v for k, v in kw.items() if v is not None})
        u["at"] = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")

    def stage(self):
        cp = self.cp
        if not self.unit_ok("plan"):
            return "PENDING"
        if not self.unit_ok("regime"):
            return "PREPARED"
        cur = int(self.unit("features").get("cursor") or 0)
        if cur < int((self.cp.get("plan") or {}).get("nsyms") or 0):
            return "PREPARED"
        if not (self.unit_ok("merge") and self.unit_ok("prep")):
            return "FEATURES_DONE"
        if not all(self.unit_ok(u) for u in ("search:1", "search:2:2", "search:2:5")):
            return "SEARCH_DONE"
        if not all(self.unit_ok(u) for u in ("stage1", "stage2", "diag", "evmodel", "prevgen", "assemble")):
            return "EVALUATED"
        if not self.unit_ok("verify"):
            return "EVALUATED"
        if not self.unit_ok("publish"):
            return "VERIFIED"
        return "PUBLISHED"

    # ── 다음 할 일 ──
    def next_task(self):
        if not self.unit_ok("plan"):
            return ("plan", None)
        if not self.unit_ok("regime"):
            return ("regime", None)
        cur = int(self.unit("features").get("cursor") or 0)
        nsyms = int((self.cp.get("plan") or {}).get("nsyms") or 0)
        if cur < nsyms or not self.unit_ok("merge"):
            if cur < nsyms:
                return ("features", {"cursor": cur})
            return ("merge", None)
        if not self.unit_ok("prep"):
            return ("prep", None)
        for uid in ("search:1", "score", "search:2:2", "search:2:5", "stage1", "stage2",
                    "diag", "evmodel", "prevgen", "assemble"):
            if not self.unit_ok(uid):
                return (uid, None)
        if not self.unit_ok("verify"):
            return ("verify", None)
        if not self.unit_ok("publish"):
            return ("publish", None)
        return None

    # ── 데이터 로딩 ──
    def regime(self):
        p = self.ws / "regime.npz"
        z = np.load(p, allow_pickle=False)
        R = {k: z[k] for k in z.files}
        meta = read_json(self.ws / "regime_meta.json", {}) or {}
        R.update({k: v for k, v in meta.items() if not isinstance(v, (list, dict))})
        R["elapsed"] = meta.get("elapsed")
        return R

    def merged(self):
        """검증/평가용 Test 행 dict — npy 를 mmap 으로 연다(복사 없음)."""
        d = self.ws / "merged"
        mem = {}
        for k in TEST_KEYS:
            f = d / ("test_%s.npy" % k)
            if f.exists():
                mem[k] = np.load(f, mmap_mode="r")
        up = int((read_json(d / "meta.json", {}) or {}).get("test_rows") or 0)
        return mem, up

    def train(self):
        d = self.ws / "merged"
        out = {}
        for k in TRAIN_KEYS:
            f = d / ("train_%s.npy" % k)
            if f.exists():
                out[k] = np.load(f, mmap_mode="r")
        return out if out.get("F") is not None else None

    def old_markets(self):
        prev = read_json(sm.OUT_JSON, {}) or {}
        return prev.get("markets", {}) or {}, prev

    # ── 입력 가드: 매 회차 데이터 시점이 바뀌었는지 싸게 확인한다 ──
    def cheap_sig(self):
        dbp = sm.market_db(self.code, self.cfg)
        st = os.stat(dbp)
        tsx = "CAST(strftime('%s', ts_utc) AS INTEGER)" if self.code == "upbit" else "ts_utc"
        conn = ro_connect(dbp)
        try:
            mx = conn.execute("SELECT max(%s) FROM candles_1m" % tsx).fetchone()[0]
        finally:
            conn.close()
        return dict(size=st.st_size, mtime=st.st_mtime_ns, max_ts=int(mx))

    def inputs_changed(self):
        """계획 이후 수집 DB 가 바뀌었나(새 봉·크기 변경). 바뀌었으면 이전 청크 재사용 금지."""
        if not self.unit_ok("plan"):
            return False
        old = (self.cp.get("inputs") or {}).get("db_sig")
        if not old:
            return False
        try:
            now = self.cheap_sig()
        except Exception:
            return False
        return any(old.get(k) != now.get(k) for k in ("size", "max_ts"))

    def branch(self, why):
        """입력이 바뀌었거나 실험이 낡았을 때: 이전 산출물을 보관하고 새 실험으로 넘긴다."""
        import shutil
        name = "%s_%s" % (self.cp.get("experiment_id") or "exp",
                           datetime.now(KST).strftime("%Y%m%d_%H%M%S"))
        arch = self.ws / "branches" / name
        arch.mkdir(parents=True, exist_ok=True)
        atomic_write_json(arch / "checkpoint.json", self.cp)
        for sub in ("units", "features", "merged", "regime"):
            if (self.ws / sub).exists():
                shutil.move(str(self.ws / sub), str(arch / sub))
        for f in ("regime.npz", "regime_meta.json", "checkpoint.json"):
            (self.ws / f).unlink(missing_ok=True)
        self.cp = dict(branched_from=name, branch_reason=why)
        atomic_write_json(arch / "reason.json", dict(why=why, at=datetime.now(KST).isoformat(timespec="seconds")))
        self.log("입력/실험 변경(%s) → 이전 산출물 보관 후 새 실험 시작: %s" % (why, name))
        (self.ws / "units").mkdir(exist_ok=True)
        (self.ws / "features").mkdir(exist_ok=True)
        (self.ws / "merged").mkdir(exist_ok=True)

    # ── 공통 계산 조각 ──
    def split_ab(self, train):
        order = np.argsort(train["ts"], kind="mergesort")
        cutpos = int(len(order) * 0.6)
        A = {k: train[k][order[:cutpos]] for k in train}
        B = {k: train[k][order[cutpos:]] for k in train}
        return A, B

    def day_bases(self):
        return (read_json(self.ws / "units" / "prep.json", {}) or {}).get("day_bases") or {}

    # ── 실행 루프 ──
    def run_next(self):
        task = self.next_task()
        if task is None:
            self.save(status="COMPLETE")
            return dict(action="already_done", stage="PUBLISHED")
        kind, params = task
        uid = kind if not params else "%s:%d" % (kind, params.get("cursor", 0))
        uid = kind if kind != "features" else "features"
        fn = {"plan": self.task_plan, "regime": self.task_regime, "features": self.task_features,
              "merge": self.task_merge, "prep": self.task_prep, "search:1": self.task_search_1,
              "score": self.task_score, "search:2:2": self.task_search_2,
              "search:2:5": self.task_search_5, "stage1": self.task_stage1,
              "stage2": self.task_stage2, "diag": self.task_diag, "evmodel": self.task_evmodel,
              "prevgen": self.task_prevgen, "assemble": self.task_assemble,
              "verify": self.task_verify, "publish": self.task_publish}.get(kind)
        if fn is None:
            raise RuntimeError("unknown task %s" % kind)
        t_start = time.time()
        try:
            res = fn(params or {})
        except Exception as exc:
            import traceback
            tb = traceback.format_exc()[-1200:]
            self.mark(uid, "error", last_error="%s: %s" % (type(exc).__name__, exc), tail=tb,
                      seconds=round(time.time() - t_start, 1))
            self.cp.setdefault("errors", []).append(
                dict(unit=uid, at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                     error="%s: %s" % (type(exc).__name__, str(exc)[:300])))
            self.cp["errors"] = self.cp["errors"][-20:]
            self.save(status="ERROR")
            self.log("[오류] %s: %s" % (uid, exc))
            return dict(action="error", unit=uid, error="%s: %s" % (type(exc).__name__, exc), tail=tb)
        secs = round(time.time() - t_start, 1)
        done = res.pop("_done", True)
        status = "done" if done else "partial"
        self.mark(uid, status, seconds=secs, **res.pop("_meta", {}))
        self.cp.setdefault("history", []).append(
            dict(unit=uid, at=datetime.now(KST).strftime("%H:%M:%S"), seconds=secs, done=bool(done)))
        self.cp["history"] = self.cp["history"][-60:]
        st = self.stage()
        self.save(status="RUNNING" if not done or self.next_task() else "COMPLETE")
        self.log("%s %s (%.1fs) → stage %s" % (uid, "완료" if done else "부분", secs, st))
        return dict(action="unit", unit=uid, done=bool(done), seconds=secs, stage=st,
                    left=round(self.left(), 1))

    # ══ 단계 구현 ══════════════════════════════════════════════════════════════
    def task_plan(self, params):
        """PENDING → PREPARED: 입력 서명·유니버스·계획을 확정한다."""
        sg = signatures(self.code, self.cfg)
        if "error" in sg:
            raise RuntimeError(sg["error"])
        info = sg["db"]
        exp = experiment_id_for(self.code, sg)
        cp = self.cp
        changed = [k for k, v in sg["inputs"].items()
                   if cp.get("inputs", {}).get(k) not in (None, v)]
        if cp.get("inputs") and changed:
            # 입력이 바뀌면 이전 청크를 재사용하지 않는다 → 새 실험 ID 로 분기(이전 산출물은 보존)
            old = dict(cp)
            arch = self.ws / "branches" / ("%s_%s" % (cp.get("experiment_id", "exp"),
                                                     datetime.now(KST).strftime("%Y%m%d_%H%M%S")))
            arch.mkdir(parents=True, exist_ok=True)
            atomic_write_json(arch / "checkpoint.json", old)
            cp.clear()
            self.log("입력 변경(%s) → 새 실험으로 분기: %s" % (",".join(sorted(changed)), arch.name))
        cp["experiment_id"] = cp.get("experiment_id") or exp
        if self.exp_id:
            cp["experiment_id"] = self.exp_id
        cp.setdefault("started_at", datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
        cp["inputs"] = sg["inputs"]
        cp["last_complete_session"] = info["last_complete_session"]
        cp["data_cutoff"] = info["data_cutoff"]
        cp["universe_hash"] = info["universe_hash"]
        cp["source_db_id"] = info["source_db_id"]
        cp["feature_version"] = sg["inputs"]["feature_version"]
        cp["label_version"] = sg["inputs"]["label_version"]
        cp["cost_version"] = sg["inputs"]["cost_version"]
        cp["session_calendar_version"] = sg["inputs"]["session_calendar_version"]
        cp["hypothesis_family_hash"] = sg["inputs"]["hypothesis_family_hash"]
        cp["code_sha"] = sg["inputs"]["code_sha"]
        cp["db_read"] = dict(mode="ro", query_only=True,
                             db=sg["db"]["db"], bars=sg["db"]["bars"], nsyms=sg["db"]["nsyms"])
        try:
            cp["inputs"]["db_sig"] = self.cheap_sig()
        except Exception:
            cp["inputs"]["db_sig"] = None
        # Train/Test 분할일(일괄 실행과 같은 규칙: 누적 봉 60%)
        dd = sorted((int(k), int(v)) for k, v in info["day_counts"].items())
        tot = sum(c for _, c in dd)
        acc, cut_day = 0, dd[-1][0] + 1
        for d_, c_ in dd:
            acc += c_
            if acc >= tot * sm.TRAIN_FRAC:
                cut_day = d_ + 1
                break
        plan = dict(nsyms=info["nsyms"], cut_day=int(cut_day), bars=info["bars"],
                    bars_read=info.get("bars_read"), sym_total=info.get("sym_total"),
                    max_bars=info.get("max_bars"),
                    first_day=dd[0][0], last_day=dd[-1][0],
                    chunk_symbols=400, feature_chunk_est=400)
        atomic_write_json(self.ws / "units" / "plan.json", plan)
        self.cp["plan"] = plan
        self.cp["total_count"] = int(info["nsyms"])
        self.cp["completed_count"] = 0
        self.cp["file_hash"] = sha_file(self.ws / "units" / "plan.json")
        self.mark("plan", "done", artifact="units/plan.json",
                  file_hash=self.cp["file_hash"], seconds=0.0)
        self.log("계획: 유니버스 %s종목 · 분할일 %s · data_cutoff %s · 실험 %s"
                 % (info["nsyms"], cut_day, info["data_cutoff"], self.cp["experiment_id"]))
        return {"_done": True, "_meta": {"note": "plan"}}

    def task_regime(self, params):
        """시장 방향 1패스 — 종목 배치(원자료)와 분 단위 블록(집계)으로 나눠 이어간다.

        sm.market_regime 과 **같은 계산**이다: 같은 종목 순서(ORDER BY key), 같은 REG_CHUNK 경계
        (0,360,720,…)로 집계한다. 나누는 지점만 다르다. 원자료는 배치별 npz(평면 배열)로 두고,
        집계할 때 360분 창마다 밀집 행렬을 만든다 — 큰 memmap 을 r+ 로 무작위 쓰는 비용을 없앴다.
        """
        d = self.ws / "regime"
        d.mkdir(exist_ok=True)
        st = read_json(d / "prog.json", {}) or {}
        cfg = self.cfg
        key, is_upbit = cfg["key"], self.code == "upbit"
        dbp = sm.market_db(self.code, cfg)
        tsx = "CAST(strftime('%s', ts_utc) AS INTEGER)" if is_upbit else "ts_utc"
        if not st:
            conn = ro_connect(dbp)
            try:
                syms = [r[0] for r in conn.execute(
                    "SELECT DISTINCT %s FROM candles_1m ORDER BY %s" % (key, key))]
                mn = int(conn.execute("SELECT min(%s) FROM candles_1m" % tsx).fetchone()[0]) // 60
                mx = int(conn.execute("SELECT max(%s) FROM candles_1m" % tsx).fetchone()[0]) // 60
            finally:
                conn.close()
            nm = mx - mn + 1
            np.save(d / "syms.npy", np.array(syms, dtype=object), allow_pickle=True)
            st = dict(phase="fill", ns=len(syms), mn=mn, nm=nm, cursor=0,
                      b_cursor=0, fill_chunk=600, seq=0)
            atomic_write_json(d / "prog.json", st)
            self.log("regime 준비: %s분 × %s종목" % (f"{nm:,}", f"{len(syms):,}"))
        syms = list(np.load(d / "syms.npy", allow_pickle=True))
        mn = int(st["mn"]); nm = int(st["nm"]); ns = len(syms)
        if st["phase"] == "fill":
            conn = ro_connect(dbp)
            cur = int(st["cursor"])
            end = min(ns, cur + int(st.get("fill_chunk") or 600))
            t0 = time.time()
            SI, OFF, CL, TU = [], [], [], []
            try:
                for si in range(cur, end):
                    if si > cur and self.left() < 3.0:
                        end = si
                        break
                    dl = sm.read_symbol_light(conn, key, syms[si], is_upbit)
                    if dl is None:
                        continue
                    ts, c, v = dl
                    for a, b in sm.blocks_of(ts):
                        tss = ts[a:b + 1]
                        if len(tss) < 2:
                            continue
                        ii = (int(tss[0] // 60) - mn) + ((tss - tss[0]) // 60).astype(np.int64)
                        m = (ii >= 0) & (ii < nm)
                        if not m.any():
                            continue
                        cc = c[a:b + 1][m]
                        vv = v[a:b + 1][m]
                        SI.append(np.full(int(m.sum()), si, np.int32))
                        OFF.append(ii[m].astype(np.int32))
                        CL.append(cc.astype(np.float32))
                        TU.append((cc * vv).astype(np.float32))
            finally:
                conn.close()
            seq = int(st.get("seq") or 0)
            art = d / ("fill_%03d.npz" % seq)
            tmp = d / ("fill_%03d.tmp.npz" % seq)
            np.savez(tmp,
                     si=np.concatenate(SI) if SI else np.zeros(0, np.int32),
                     off=np.concatenate(OFF) if OFF else np.zeros(0, np.int32),
                     close=np.concatenate(CL) if CL else np.zeros(0, np.float32),
                     turn=np.concatenate(TU) if TU else np.zeros(0, np.float32),
                     i0=cur, i1=end)
            os.replace(tmp, art)
            secs = time.time() - t0
            st["cursor"] = end
            st["seq"] = seq + 1
            rate = (end - cur) / max(secs, 0.01)
            st["fill_chunk"] = max(150, min(1500, int(rate * 22) or 150))
            if end >= ns:
                st["phase"] = "agg"
            atomic_write_json(d / "prog.json", st)
            if st["phase"] == "fill":
                return {"_done": False, "_meta": {"note": "regime fill %d/%d" % (end, ns)}}
            self.log("regime 원자료 %s분 × %s종목 (배치 %d개)"
                     % (f"{nm:,}", f"{ns:,}", st["seq"]))
        # ── 집계(REG_CHUNK 경계 고정) ──
        thr = cfg["min_turnover"] * sm.REG_TURN_FRAC
        names = ("b30", "b60", "med30", "med60", "fwd30", "fwd45", "fwd60")
        part = d / "agg.npz"
        if part.exists():
            z = np.load(part)
            out = {k: z[k] for k in z.files if k in names + ("nval",)}
        else:
            out = {k: np.full(nm, np.nan) for k in names}
            out["nval"] = np.zeros(nm)
        if "_raw" not in st:
            SI, OFF, CL, TU = [], [], [], []
            for i in range(int(st.get("seq") or 0)):
                z = np.load(d / ("fill_%03d.npz" % i))
                SI.append(z["si"]); OFF.append(z["off"])
                CL.append(z["close"]); TU.append(z["turn"])
            st["_raw"] = True
            raw_si = np.concatenate(SI) if SI else np.zeros(0, np.int32)
            raw_off = np.concatenate(OFF) if OFF else np.zeros(0, np.int32)
            raw_c = np.concatenate(CL) if CL else np.zeros(0, np.float32)
            raw_t = np.concatenate(TU) if TU else np.zeros(0, np.float32)
            np.savez(d / "raw.npz", si=raw_si, off=raw_off, close=raw_c, turn=raw_t)
            atomic_write_json(d / "prog.json", st)
            del SI, OFF, CL, TU
        z = np.load(d / "raw.npz")
        raw_si, raw_off, raw_c, raw_t = z["si"], z["off"], z["close"], z["turn"]
        pos = np.arange(nm + 61)
        b0 = int(st.get("b_cursor") or 0)
        nblk = (nm + sm.REG_CHUNK - 1) // sm.REG_CHUNK
        import warnings as _w
        _w.simplefilter("ignore", RuntimeWarning)
        while b0 < nblk:
            if b0 > int(st.get("b_cursor") or 0) and self.left() < 3.0:
                break
            a = b0 * sm.REG_CHUNK
            bb = min(a + sm.REG_CHUNK, nm)
            w0 = max(0, a - 60)
            w1 = bb + 61
            R0 = w1 - w0
            sel = (raw_off >= w0) & (raw_off < w1)
            p = np.full((ns, R0), np.nan, np.float64)
            t = np.zeros((ns, R0), np.float32)
            if sel.any():
                loc = (raw_off[sel] - w0).astype(np.int64)
                p[raw_si[sel], loc] = raw_c[sel]
                t[raw_si[sel], loc] = raw_t[sel]
            obs = np.isfinite(p)
            lastobs = np.maximum.accumulate(np.where(obs, pos[None, :R0], -1), axis=1)
            filled = np.take_along_axis(p, np.maximum(lastobs, 0), axis=1)
            filled[lastobs < 0] = np.nan
            cs = np.concatenate([np.zeros((ns, 1)), np.cumsum(t, axis=1, dtype=np.float64)], axis=1)
            rows = np.arange(a - w0, bb - w0)
            to60 = cs[:, rows + 1] - cs[:, np.maximum(rows + 1 - 60, 0)]
            curp = filled[:, rows]
            ago = rows[None, :] - lastobs[:, rows]
            liq = to60 >= thr
            for h, kb, km in ((30, "b30", "med30"), (60, "b60", "med60")):
                r = (curp / filled[:, rows - h] - 1.0) * 100.0
                valid = np.isfinite(r) & (ago <= h) & liq
                cnt = valid.sum(0)
                up = ((r > 0) & valid).sum(0)
                rr = np.where(valid, r, np.nan)
                med = np.nanmedian(rr, axis=0)
                out[kb][a:bb] = np.where(cnt >= sm.REG_MIN_SYMS, up / np.maximum(cnt, 1), np.nan)
                out[km][a:bb] = np.where(cnt >= sm.REG_MIN_SYMS, med, np.nan)
                del r, valid, rr
            for h, kf in ((30, "fwd30"), (45, "fwd45"), (60, "fwd60")):
                fwd = (filled[:, rows + h] / curp - 1.0) * 100.0
                valid = np.isfinite(fwd) & (ago <= 30) & liq
                cnt = valid.sum(0)
                ff = np.where(valid, fwd, np.nan)
                med = np.nanmedian(ff, axis=0)
                out[kf][a:bb] = np.where(cnt >= sm.REG_MIN_SYMS, med, np.nan)
                out["nval"][a:bb] = cnt
                del fwd, valid, ff
            del p, t, obs, lastobs, filled, cs, curp, liq, ago
            b0 += 1
            st["b_cursor"] = b0
            tmp = d / "agg.tmp.npz"
            np.savez(tmp, **out)
            os.replace(tmp, part)
            atomic_write_json(d / "prog.json", st)
        if b0 < nblk:
            return {"_done": False, "_meta": {"note": "regime agg %d/%d" % (b0, nblk)}}
        ok = np.isfinite(out["b30"])
        res = dict(mn=int(mn), nm=int(nm), ns=int(ns), min_syms=sm.REG_MIN_SYMS,
                   turn_thr=float(thr), coverage=round(float(ok.mean()), 3),
                   breadth_p50=round(float(np.nanmedian(out["b30"])), 3) if ok.any() else None,
                   medret30_p50=round(float(np.nanmedian(out["med30"])), 3) if ok.any() else None,
                   n_syms_med=float(np.nanmedian(out["nval"][ok])) if ok.any() else None)
        res["elapsed"] = round(sum(h.get("seconds") or 0 for h in (self.cp.get("history") or [])
                                   if h.get("unit") == "regime"), 1)
        arrays = {k: out[k] for k in names}
        arrays["nval"] = out["nval"]
        tmp = self.ws / "regime.npz.tmp.npz"
        np.savez(tmp, **arrays)
        os.replace(tmp, self.ws / "regime.npz")
        atomic_write_json(self.ws / "regime_meta.json", res)
        for f in ("raw.npz", "agg.npz", "prog.json", "syms.npy"):
            (d / f).unlink(missing_ok=True)
        for i in range(int(st.get("seq") or 0)):
            (d / ("fill_%03d.npz" % i)).unlink(missing_ok=True)
        self.mark("regime", "done", artifact="regime.npz", file_hash=sha_file(self.ws / "regime.npz"))
        self.log("regime 완성: 유효 %.1f%% / breadth30 중앙 %s / 시장중앙30분 %s%%"
                 % (ok.mean() * 100, res["breadth_p50"], res["medret30_p50"]))
        return {"_done": True, "_meta": {"note": "regime"}}

    def task_features(self, params):
        """종목 배치 단위 피처·라벨 계산. 마감에 닿으면 종목 경계에서 멈추고 커서를 저장한다."""
        plan = self.cp["plan"]
        nsyms = int(plan["nsyms"])
        cur = int(params.get("cursor") or 0)
        if cur >= nsyms:
            return {"_done": True, "_meta": {"cursor": nsyms}}
        R = self.regime()
        seq = int(self.unit("features").get("seq") or 0)
        chunk = int(self.unit("features").get("chunk_symbols") or plan.get("chunk_symbols") or 400)
        chunk = max(60, min(900, chunk))
        end = min(nsyms, cur + chunk)
        # 상한은 '이 배치 종목의 봉 수 최대치'로 잡는다 — 유지 행은 후보 분(≤봉)을 넘을 수 없다.
        max_bars = int(plan.get("max_bars") or 1500)
        cap = min(int(max_bars * (end - cur) * 1.05) + 5000, 460000)
        tdir = self.ws / "features" / (".tmp_%03d" % seq)
        if tdir.exists():
            for f in tdir.glob("*.npy"):
                f.unlink()
        t0 = time.time()
        res = sm.process_market(self.code, self.cfg, plan["cut_day"], R, cap=cap,
                                log=self.log, sym_start=cur, deadline=self.deadline - 3.0,
                                tdir=tdir)
        if "error" in res:
            raise RuntimeError(res["error"])
        if res.get("st", {}).get("cap_hit"):
            raise RuntimeError("배치 memmap 상한 도달(cap=%s) — chunk_symbols 를 줄여 재시도 필요" % cap)
        up = int(res["upto"])
        art = self.ws / "features" / ("chunk_%03d.npz" % seq)
        payload = {}
        for k in TEST_KEYS:
            payload["test_" + k] = np.asarray(res["mem"][k][:up])
        tr = res["train"] or {}
        for k in TRAIN_KEYS:
            payload["train_" + k] = np.asarray(tr[k]) if k in tr else np.zeros(0, np.float32)
        tmp = art.with_name(art.name + ".tmp%d.npz" % os.getpid())
        np.savez(tmp, **payload)
        os.replace(tmp, art)
        secs = time.time() - t0
        ntest = up
        ntrain = len(payload["train_ts"])
        cnt = read_json(self.ws / "units" / "counters.json", {}) or {}
        cnt["cand_rows"] = int(cnt.get("cand_rows") or 0) + int(res["st"].get("cand") or 0)
        cnt["bars_read"] = int(cnt.get("bars_read") or 0) + int(res["st"].get("bars") or 0)
        cnt["symbols"] = int(cnt.get("symbols") or 0) + int(res["st"].get("symbols") or 0)
        atomic_write_json(self.ws / "units" / "counters.json", cnt)
        if ntest + ntrain > 0:
            self.cp["plan"]["kept_est"] = int((ntest + ntrain) * max(nsyms, 1) / max(end - cur, 1))
        nxt = int(res["next_index"])
        done = nxt >= nsyms
        meta = dict(cursor=nxt, seq=seq + 1, chunk_symbols=chunk,
                    rows_this=ntest + ntrain, symbols_this=nxt - cur,
                    artifact="features/%s" % art.name, file_hash=sha_file(art),
                    rate=round((nxt - cur) / secs, 2) if secs > 0 else None)
        if secs > 0 and nxt - cur > 0:
            # 다음 배치 = 측정 속도 × 25초(예약 창 40초에서 안전한 한 회차 분량)
            meta["chunk_symbols"] = max(80, min(900, int((nxt - cur) / secs * 25)))
        self.cp["completed_count"] = nxt
        self.cp["file_hash"] = meta["file_hash"]
        if not self.quiet:
            print("    [배치 %03d] 종목 %d~%d · 행 %d · %.1fs" % (seq, cur, nxt, ntest + ntrain, secs),
                  flush=True)
        for f in tdir.glob("*.npy"):
            f.unlink()
        try:
            tdir.rmdir()
        except Exception:
            pass
        return {"_done": bool(done), "_meta": meta}

    def task_merge(self, params):
        """배치 npz → 병합 npy(순서 보존: 배치 순서, 배치 안에서는 종목 순서)."""
        n = int(self.unit("features").get("seq") or 0)
        files = [self.ws / "features" / ("chunk_%03d.npz" % i) for i in range(n)]
        missing = [f.name for f in files if not f.exists()]
        if missing:
            raise RuntimeError("배치 파일 누락: %s" % missing[:3])
        counts = dict(test_rows=0, train_rows=0)
        for f in files:
            z = np.load(f)
            counts["test_rows"] += int(z["test_ts"].shape[0])
            counts["train_rows"] += int(z["train_ts"].shape[0])
        d = self.ws / "merged"
        for k in TEST_KEYS:
            self._merge_into(files, "test_" + k, d / ("test_%s.npy" % k), "test_ts")
        for k in TRAIN_KEYS:
            self._merge_into(files, "train_" + k, d / ("train_%s.npy" % k), "train_ts")
        meta = dict(counts, chunks=n, upto=counts["test_rows"], merged_at=datetime.now(KST).isoformat(timespec="seconds"))
        atomic_write_json(d / "meta.json", meta)
        h = sha_file(d / "meta.json")
        self.mark("merge", "done", artifact="merged/meta.json", file_hash=h)
        self.cp["file_hash"] = h
        self.log("병합: Test %s행 / Train %s행" % (f"{counts['test_rows']:,}", f"{counts['train_rows']:,}"))
        return {"_done": True, "_meta": {"note": "merge"}}

    def _merge_into(self, files, key, out_path, length_key):
        tmpl = None
        for f in files:
            z = np.load(f)
            a = z[key]
            if a.shape[0] == 0:
                continue
            tmpl = (a.dtype, a.shape[1:] if a.ndim > 1 else ())
            break
        if tmpl is None:
            tmpl = (np.float32, ())
        dtype, sub = tmpl
        total = 0
        for f in files:
            z = np.load(f)
            total += int(z[key].shape[0])
        tmp = out_path.with_name(out_path.name + ".tmp.npy")
        arr = np.lib.format.open_memmap(tmp, mode="w+", dtype=dtype, shape=(total,) + sub)
        pos = 0
        for f in files:
            z = np.load(f)
            a = z[key]
            if a.shape[0] == 0:
                continue
            arr[pos:pos + a.shape[0]] = a
            pos += a.shape[0]
        arr.flush()
        del arr
        os.replace(tmp, out_path)

    def task_prep(self, params):
        """기준선·일별 기준선·특징 역추적·Train A/B 분할·청산정책 선택."""
        mem, up = self.merged()
        train = self.train()
        if not train or up == 0:
            raise RuntimeError("병합 산출물 없음")
        allmask = np.ones(up, bool)
        k_all = sm.sim_core(mem, allmask, up)
        base_by_pol = {}
        for pk in sm.PKEYS:
            net = np.asarray(mem[pk][:up], dtype=np.float64)[k_all]
            base_by_pol[pk] = sm.stats_of(net, k_all, mem, up,
                                          bench_key="bench%d" % sm.PHOR[pk], with_path=True)
            base_by_pol[pk]["_day"] = {d: v["ev"] for d, v in base_by_pol[pk]["by_day"].items()}
        day_bases = {pk: base_by_pol[pk]["_day"] for pk in sm.PKEYS}
        base_clean = {pk: {k: v for k, v in base_by_pol[pk].items() if k != "_day"} for pk in sm.PKEYS}
        Ftr = train["F"]; ev_m = np.asarray(train["ev5"]).astype(bool); ctrl_m = ~ev_m
        tops = []
        for i, k in enumerate(sm.FKEYS):
            a = np.asarray(Ftr[ev_m, i]); b = np.asarray(Ftr[ctrl_m, i])
            a = a[np.isfinite(a)]; b = b[np.isfinite(b)]
            if len(a) < 15 or len(b) < 100:
                continue
            if np.nanstd(a) == 0 and np.nanstd(b) == 0:
                continue
            allv = np.concatenate([a, b])
            uniq, inv, cnts = np.unique(allv, return_inverse=True, return_counts=True)
            cum = np.cumsum(cnts)
            avg = cum - (cnts - 1) / 2.0
            ranks = avg[inv]
            auc = float((ranks[:len(a)].sum() - len(a) * (len(a) + 1) / 2) / (len(a) * len(b)))
            tops.append(dict(key=k, label=sm.FLABEL[k], auc=round(auc, 3),
                             eff=round(float(2 * auc - 1), 3),
                             med_ev=round(float(np.median(a)), 3),
                             med_ctrl=round(float(np.median(b)), 3)))
        tops.sort(key=lambda d: -abs(d["eff"]))
        A, B = self.split_ab(train)
        polA = {pk: sm.evaluate(np.ones(len(A["ts"]), bool), A[pk], A["w"]) for pk in sm.PKEYS}
        disc_pk = max([pk for pk in sm.PKEYS if polA[pk]], key=lambda pk: polA[pk]["ev"])
        baseA = sm.evaluate(np.ones(len(train["fix30"]), bool), train["fix30"], train["w"])
        base_ctrl = sm.evaluate(ctrl_m, train["fix30"], train["w"])
        base_ev = sm.evaluate(ev_m, train["fix30"], train["w"])
        payload = dict(day_bases=day_bases, base_clean=base_clean, base_full=base_by_pol,
                       tops=tops[:16],
                       disc_pk=disc_pk, polA={pk: (polA[pk] or {}).get("ev") for pk in sm.PKEYS},
                       base_train=dict(train_all=baseA, train_control=base_ctrl, train_event=base_ev),
                       rows=dict(train=len(train["ts"]), A=len(A["ts"]), B=len(B["ts"]), test=up))
        atomic_write_json(self.ws / "units" / "prep.json", payload)
        self.mark("prep", "done", artifact="units/prep.json",
                  file_hash=sha_file(self.ws / "units" / "prep.json"))
        self.log("기준선(전 후보·fix30) ev=%s · Train A %s / B %s · 청산정책 %s"
                 % (base_clean["fix30"].get("ev"), f"{len(A['ts']):,}", f"{len(B['ts']):,}", disc_pk))
        return {"_done": True, "_meta": {"note": "prep"}}

    # ── 규칙 격자 탐색(분할 재개) ──
    def _disc_save(self, st, p):
        """탐색 진행 상태를 원자적으로 저장(중단·재개 단위)."""
        atomic_write_json(p, st)

    def discover(self, uid, min_trades, netkey, mask_a=None, mask_b=None, tag=""):
        """sm.discover 와 **같은 계산**을 단계 단위로 나눠 실행한다.

        batch 와의 차이는 '언제 계산하는가'뿐이다:
          · pool 순서, (beam,pool) 순서, 정렬 안정성(같은 키의 동률은 삽입 순서)을 그대로 보존한다.
          · best dict 는 depth1(pool 순서) → depth2(정규 순서) → depth3(정규 순서)로 조립해
            삽입 순서까지 일치시킨다.
        """
        train = self.train()
        A, B = self.split_ab(train)
        if mask_a is not None:
            AA = {k: np.asarray(A[k])[mask_a] for k in A}
            BB = {k: np.asarray(B[k])[mask_b] for k in B}
        else:
            AA, BB = A, B
        FA, nA, wA, eA = AA["F"], AA[netkey], AA["w"], np.asarray(AA["ev5"]).astype(bool)
        FB, nB, wB = BB["F"], BB[netkey], BB["w"]
        if FA.shape[0] < 50 or FB.shape[0] < 50:
            return [], dict(tested=0, a_passed=0, b_passed=0, base_A=None, base_B=None,
                            note="표본 부족")
        p = self.ws / "units" / (uid.replace(":", "_") + ".json")
        st = read_json(p, {}) or {}
        if not st:
            feats = [i for i, k in enumerate(sm.FKEYS)
                     if k not in sm.SEARCH_SKIP and np.nanstd(FA[:, i]) > 0 and np.nanstd(FB[:, i]) > 0]
            pool, seen = [], set()
            for f in feats:
                vals = FA[eA, f]
                vals = vals[np.isfinite(vals)]
                if len(vals) < 20:
                    continue
                for t in np.unique(np.percentile(vals, list(SEARCH_PCTS))):
                    for op in (">=", "<="):
                        c = (f, op, float(t))
                        if c not in seen:
                            seen.add(c)
                            pool.append(list(c))
            baseA_ev = (sm.evaluate(np.ones(len(nA), bool), nA, wA) or {}).get("ev", 0.0)
            baseB = sm.evaluate(np.ones(len(nB), bool), nB, wB)
            st = dict(tag=tag, phase="d1", pool=pool,
                      d1={"cursor": 0, "res": []},
                      base_A=baseA_ev, base_B=(baseB or {}).get("ev"),
                      best_keys=[], beams={}, cands=None, checked=None, out=None,
                      tested=0)
            self._disc_save(st, p)
            self.log("  %s후보 조건 %d개 / 탐색 피처 %d개" % (tag, len(pool), len(feats)))

        def cond(rule_list):
            return tuple((int(c[0]), str(c[1]), float(c[2])) for c in rule_list)

        pool = [tuple(c) for c in st["pool"]]
        budget_hit = False
        while True:
            if self.left() < 2.0:
                budget_hit = True
                break
            ph = st["phase"]
            if ph == "d1":
                cur = st["d1"]["cursor"]
                end = len(pool)
                n = 0
                res = st["d1"]["res"]
                while cur < end:
                    c = pool[cur]
                    res.append(sm.evaluate(sm.cond_mask(FA, (c,)), nA, wA))
                    cur += 1
                    n += 1
                    if n % 40 == 0 and self.left() < 2.0:
                        break
                st["d1"]["cursor"] = cur
                self._disc_save(st, p)
                if cur < end:
                    break
                # reduce1
                best = {}
                for i, c in enumerate(pool):
                    best[(c,)] = res[i]
                scored = [(v["lcb"], k) for k, v in best.items() if v and v["n_eff"] >= min_trades]
                scored.sort(key=lambda x: -x[0])
                st["beams"]["1"] = [[list(k[0])] for _, k in scored[:SEARCH_BEAM]]
                st["tested"] = len(best)
                st["phase"] = "d2plan"
                self._disc_save(st, p)
            elif ph == "d2plan" or ph == "d3plan":
                depth = 2 if ph == "d2plan" else 3
                beam = [cond(b) for b in st["beams"][str(depth - 1)]]
                used = [[c[0] for c in r] for r in beam]
                work, seen_rules = [], set()
                for bi, rule in enumerate(beam):
                    for c in pool:
                        if c[0] in used[bi]:
                            continue
                        nr = tuple(sorted(rule + (c,)))
                        if nr in seen_rules:
                            continue
                        seen_rules.add(nr)
                        work.append(list(nr))
                st["work"] = work
                st["work_cursor"] = 0
                st["work_res"] = []
                st["phase"] = "d%d" % depth
                self._disc_save(st, p)
                self.log("  %sdepth%d: 규칙 %d개 평가 시작" % (tag, depth, len(work)))
            elif ph in ("d2", "d3"):
                cur = st["work_cursor"]
                end = len(st["work"])
                res = st["work_res"]
                n = 0
                while cur < end:
                    rule = cond(st["work"][cur])
                    res.append(sm.evaluate(sm.cond_mask(FA, rule), nA, wA))
                    cur += 1
                    n += 1
                    if n % 40 == 0 and self.left() < 2.0:
                        break
                st["work_cursor"] = cur
                self._disc_save(st, p)
                if cur < end:
                    break
                # reduce depth
                depth = int(st["phase"][1])
                added = []
                for i, rule_l in enumerate(st["work"]):
                    v = st["work_res"][i]
                    if v and v["n_eff"] >= min_trades:
                        added.append((v["lcb"], tuple(cond(rule_l))))
                added.sort(key=lambda x: -x[0])
                st.setdefault("added", {})[str(depth)] = [[list(r), l] for l, r in added]
                st["beams"][str(depth)] = [list(r) for _, r in added[:SEARCH_BEAM]]
                st["tested"] = int(st.get("tested") or 0) + len(st["work"])
                st["phase"] = "d%dplan" % (depth + 1) if depth < max(SEARCH_DEPTHS) else "bprep"
                self._disc_save(st, p)
                if not added:
                    st["phase"] = "bprep"
                    self._disc_save(st, p)
                self.log("  %sdepth%d: A통과 %d개, 최고 lcbA %s"
                         % (tag, depth, len(added), ("%.2f" % added[0][0]) if added else "none"))
            elif ph == "bprep":
                # A통과 후보를 삽입 순서(d1 pool order → 깊이별 정규 순서)대로 모은 뒤 lcb 정렬
                lcbs = []
                d1res = st["d1"]["res"]
                for i, c in enumerate(pool):
                    v = d1res[i]
                    if v and v["n_eff"] >= min_trades:
                        lcbs.append((v["lcb"], [list(c)]))
                for depth in SEARCH_DEPTHS:
                    for r, l in (st.get("added", {}).get(str(depth)) or []):
                        lcbs.append((l, r))
                lcbs.sort(key=lambda x: -x[0])
                st["cands_all"] = lcbs
                st["phase"] = "b"
                st["b_cursor"] = 0
                st["b_res"] = []
                self._disc_save(st, p)
                self.log("  %sB검증 대상 %d개(상위 %d)" % (tag, len(lcbs), min(SEARCH_TOP_B, len(lcbs))))
            elif ph == "b":
                cands_all = st["cands_all"][:SEARCH_TOP_B]
                cur = st["b_cursor"]
                res = st["b_res"]
                n = 0
                while cur < len(cands_all):
                    lcbA, rule_l = cands_all[cur]
                    vb = sm.evaluate(sm.cond_mask(FB, cond(rule_l)), nB, wB)
                    res.append(vb)
                    cur += 1
                    n += 1
                    if n % 25 == 0 and self.left() < 2.0:
                        break
                st["b_cursor"] = cur
                self._disc_save(st, p)
                if cur < len(cands_all):
                    break
                # reduce B
                baseB_ev = st.get("base_B") or 0.0
                checked = []
                for i, (lcbA, rule_l) in enumerate(cands_all):
                    vb = st["b_res"][i]
                    if not vb or vb["n_eff"] < 30:
                        continue
                    seB = max(vb["ev"] - vb["lcb"], 1e-6)
                    if vb["ev"] - baseB_ev < max(0.10, 1.5 * seB):
                        continue
                    checked.append((min(lcbA, vb["lcb"]), lcbA, vb, rule_l))
                checked.sort(key=lambda x: -x[0])
                st["out"] = [[la, vb, rule_l] for _, la, vb, rule_l in checked]
                st["stats"] = dict(tested=st.get("tested") or 0, a_passed=len(st.get("cands_all") or []),
                                   b_passed=len(checked), base_A=st.get("base_A"),
                                   base_B=st.get("base_B"))
                st["phase"] = "done"
                self._disc_save(st, p)
                self.log("  %sB검증 통과 %d개 (B 기준선 EV %s)" % (tag, len(checked), baseB_ev))
                continue
            elif ph == "done":
                break
            else:
                raise RuntimeError("알 수 없는 탐색 단계: %s" % ph)

        if st.get("phase") != "done":
            return None                     # 아직 진행 중
        out = []
        for la, vb, rule_l in st["out"]:
            # rA = best[rule] (Train A 평가값) — d1 저장값에서 되찾는다
            rule = cond(rule_l)
            rA = None
            if len(rule) == 1:
                for i, c in enumerate(pool):
                    if c == rule[0]:
                        rA = st["d1"]["res"][i]
                        break
            if rA is None:
                rA = sm.evaluate(sm.cond_mask(FA, rule), nA, wA)
            out.append((rA, vb, rule))
        return out, st["stats"]

    # ── 1단/2단 탐색 단위 ──
    def task_search_1(self, params):
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        res = self.discover("search:1", self.cfg["min_trades"], prep["disc_pk"], tag="1단 ")
        if res is None:
            return {"_done": False, "_meta": {"note": "진행 중"}}
        cands, stats = res
        ser = [dict(rA=rA, rB=rB, rule=[[int(f), op, float(t)] for f, op, t in rule])
               for rA, rB, rule in cands]
        atomic_write_json(self.ws / "units" / "cands_1.json", ser)
        atomic_write_json(self.ws / "units" / "search_1_stats.json", stats)
        self.mark("search:1", "done", artifact="units/cands_1.json",
                  file_hash=sha_file(self.ws / "units" / "cands_1.json"))
        self.log("1단 B검증 통과 규칙 %d개" % len(cands))
        return {"_done": True, "_meta": {"note": "search1 %d" % len(cands)}}

    def _load_cands(self, name):
        ser = read_json(self.ws / "units" / ("cands_%s.json" % name), []) or []
        out = []
        for d in ser:
            rule = tuple((int(f), op, float(t)) for f, op, t in d["rule"])
            out.append((d["rA"], d["rB"], rule))
        return out

    def task_score(self, params):
        """2단 후보군(급등 지문 점수) — Train A 분포의 백분위 문턱만 사용(Test 미열람)."""
        train = self.train()
        mem, up = self.merged()
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        A, B = self.split_ab(train)
        model = sm.build_score_model(A, log=self.log)
        scA = sm.score_of(A["F"], model)
        scB = sm.score_of(B["F"], model)
        Fte = np.asarray(mem["F"][:up])
        scT = sm.score_of(Fte, model)
        day_bases = prep["day_bases"]
        polB = {pk: sm.evaluate(np.ones(len(B["ts"]), bool), B[pk], B["w"]) for pk in sm.PKEYS}
        pool_info = []
        te5 = np.asarray(mem["ev5"][:up]).astype(bool)
        for pct in (1, 2, 5):
            thr = float(np.percentile(scA, 100 - pct))
            mA, mB, mT = scA >= thr, scB >= thr, scT >= thr
            sM = sm.simulate_multi(mem, mT, up, day_bases=day_bases)
            baseB_pool = sm.evaluate(mB, B[prep["disc_pk"]], B["w"])
            pool_info.append(dict(
                pct=pct, thresh=round(thr, 4),
                test_rows=int(mT.sum()), test_trades=sM["fix30"]["n"],
                surge_rate=round(float((mT & te5).sum() / max(mT.sum(), 1)), 4),
                capture5=round(float((mT & te5).sum() / max(int(te5.sum()), 1)), 3),
                fix30=dict(n=sM["fix30"]["n"], ev=sM["fix30"]["ev"], win=sM["fix30"]["win"],
                           excess_mkt=sM["fix30"].get("excess_mkt")),
                tp5_sl3_60=dict(n=sM["tp5_sl3_60"]["n"], ev=sM["tp5_sl3_60"]["ev"],
                                win=sM["tp5_sl3_60"]["win"],
                                excess_mkt=sM["tp5_sl3_60"].get("excess_mkt")),
                trainA_rows=int(mA.sum()), trainB_rows=int(mB.sum()),
                trainB_base_ev=(baseB_pool or {}).get("ev")))
        payload = dict(model=model, pool_info=pool_info,
                       thresholds={p: float(np.percentile(scA, 100 - p)) for p in (1, 2, 5)})
        atomic_write_json(self.ws / "units" / "score.json", payload)
        # 2단 탐색용 마스크(scA/scB)를 npy 로 남긴다(다음 회차가 재계산 없이 쓴다)
        np.save(self.ws / "merged" / "scA.npy", scA)
        np.save(self.ws / "merged" / "scB.npy", scB)
        self.mark("score", "done", artifact="units/score.json",
                  file_hash=sha_file(self.ws / "units" / "score.json"))
        self.log("2단 후보군: " + " | ".join(
            "상위%d%% 급등률 %.1f%% 포착 %.0f%%" % (p["pct"], p["surge_rate"] * 100, p["capture5"] * 100)
            for p in pool_info))
        return {"_done": True, "_meta": {"note": "score"}}

    def task_search_2(self, params):
        return self._task_search_pool(params, 2)

    def task_search_5(self, params):
        return self._task_search_pool(params, 5)

    def _task_search_pool(self, params, pct):
        uid = "search:2:%d" % pct
        sc = read_json(self.ws / "units" / "score.json", {}) or {}
        thr = sc["thresholds"][str(pct)]
        scA = np.load(self.ws / "merged" / "scA.npy")
        scB = np.load(self.ws / "merged" / "scB.npy")
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        res = self.discover(uid, max(12, self.cfg["min_trades"] // 3), prep["disc_pk"],
                            mask_a=scA >= thr, mask_b=scB >= thr, tag="2단%d%% " % pct)
        if res is None:
            return {"_done": False, "_meta": {"note": "진행 중"}}
        cands, stats = res
        ser = [dict(rA=rA, rB=rB, rule=[[int(f), op, float(t)] for f, op, t in rule])
               for rA, rB, rule in cands]
        atomic_write_json(self.ws / "units" / ("cands_2_%d.json" % pct), ser)
        atomic_write_json(self.ws / "units" / ("search_2_%d_stats.json" % pct), stats)
        self.mark(uid, "done", artifact="units/cands_2_%d.json" % pct,
                  file_hash=sha_file(self.ws / "units" / ("cands_2_%d.json" % pct)))
        self.log("2단%d%% B검증 통과 %d개" % (pct, len(cands)))
        return {"_done": True, "_meta": {"note": "search2 %d" % pct}}

    # ── 평가 단위 ──
    def _eval_combo_test(self, mem, up, B, day_bases, mask_te, rule):
        mb = sm.mask_from_rule(B["F"], rule) if rule is not None else np.ones(len(B["ts"]), bool)
        best, table = sm.pick_exit(B, mb, max(8, self.cfg["min_trades"] // 3))
        sims = sm.simulate_multi(mem, mask_te, up, day_bases=day_bases)
        chosen = best[0] if best else None
        table_t = {pk: (None if table[pk] is None else
                        dict(n=table[pk]["n"], n_eff=table[pk]["n_eff"],
                             ev=table[pk]["ev"], win=table[pk]["win"], lcb=table[pk]["lcb"]))
                   for pk in sm.PKEYS}
        return dict(chosen_exit=chosen, trainB_exit_table=table_t,
                    chosen_trainB=(table_t.get(chosen) if chosen else None),
                    test_by_policy=sims,
                    test=(sims.get(chosen) if chosen else None))

    def task_stage1(self, params):
        mem, up = self.merged()
        train = self.train()
        A, B = self.split_ab(train)
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        day_bases = prep["day_bases"]
        Fte = np.asarray(mem["F"][:up])
        te5 = np.asarray(mem["ev5"][:up]).astype(bool)
        cands = self._load_cands("1")
        step = int(read_json(self.ws / "units" / "stage1_prog.json", {}) or {}.get("done") or 0)
        out = read_json(self.ws / "units" / "stage1.json", []) or []
        stage1, seen = out, [frozenset(c["_fset"]) for c in out]
        for i in range(step, len(cands)):
            if self.left() < 3.0 and i > step:
                atomic_write_json(self.ws / "units" / "stage1.json", stage1)
                atomic_write_json(self.ws / "units" / "stage1_prog.json", dict(done=i))
                return {"_done": False}
            if len(stage1) >= 4:
                break
            rA, rB, rule = cands[i]
            fset = frozenset(f for f, _, _ in rule)
            if any(len(fset & s) >= max(2, len(fset) - 1) for s in seen):
                continue
            mt = sm.mask_from_rule(Fte, rule)
            if mt.sum() < 30:
                continue
            ev = self._eval_combo_test(mem, up, B, day_bases, mt, rule)
            if not ev["test"] or ev["test"]["n"] < 20:
                continue
            cap5 = float((mt & te5).sum()) / max(int(te5.sum()), 1)
            stage1.append(dict(
                stage=1, rank=len(stage1) + 1, conditions=sm.cond_list(rule),
                trainA=dict(n=rA["n"], n_eff=rA["n_eff"], ev=rA["ev"], win=rA["win"]),
                trainB=dict(n=rB["n"], n_eff=rB["n_eff"], ev=rB["ev"], win=rB["win"], lcb=rB["lcb"]),
                chosen_exit=ev["chosen_exit"],
                trainB_chosen_ev=(ev["chosen_trainB"] or {}).get("ev"),
                trainB_exit_ev={pk: (v or {}).get("ev") for pk, v in ev["trainB_exit_table"].items()},
                test=ev["test"], test_by_policy=ev["test_by_policy"],
                test30=ev["test_by_policy"].get("fix30"),
                test_tpsl=ev["test_by_policy"].get("tp5_sl3_60"),
                test_capture5=round(cap5, 3), _fset=sorted(fset)))
            seen.append(fset)
        atomic_write_json(self.ws / "units" / "stage1.json", stage1)
        self.mark("stage1", "done", artifact="units/stage1.json",
                  file_hash=sha_file(self.ws / "units" / "stage1.json"))
        self.log("1단 규칙 Test 채점 %d개" % len(stage1))
        return {"_done": True, "_meta": {"note": "stage1"}}

    def task_stage2(self, params):
        mem, up = self.merged()
        train = self.train()
        A, B = self.split_ab(train)
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        sc = read_json(self.ws / "units" / "score.json", {}) or {}
        day_bases = prep["day_bases"]
        Fte = np.asarray(mem["F"][:up])
        scT = sm.score_of(Fte, sc["model"])
        stage2 = []
        for pct in (2, 5):
            thr = sc["thresholds"][str(pct)]
            cands = self._load_cands("2_%d" % pct)
            stats2 = read_json(self.ws / "units" / ("search_2_%d_stats.json" % pct), {}) or {}
            for rA, rB, rule in cands[:3]:
                if self.left() < 3.0 and stage2:
                    return {"_done": False}
                mt = sm.mask_from_rule(Fte, rule) & (scT >= thr)
                if mt.sum() < 10:
                    continue
                ev = self._eval_combo_test(mem, up, B, day_bases, mt, rule)
                if not ev["test"] or ev["test"]["n"] < 8:
                    continue
                stage2.append(dict(
                    stage=2, pool_pct=pct, pool_thr=round(thr, 4), rank=len(stage2) + 1,
                    conditions=sm.cond_list(rule),
                    trainA=dict(n=rA["n"], n_eff=rA["n_eff"], ev=rA["ev"], win=rA["win"]),
                    trainB=dict(n=rB["n"], n_eff=rB["n_eff"], ev=rB["ev"], win=rB["win"], lcb=rB["lcb"]),
                    chosen_exit=ev["chosen_exit"],
                    trainB_chosen_ev=(ev["chosen_trainB"] or {}).get("ev"),
                    trainB_exit_ev={pk: (v or {}).get("ev") for pk, v in ev["trainB_exit_table"].items()},
                    test=ev["test"], test_by_policy=ev["test_by_policy"],
                    test30=ev["test_by_policy"].get("fix30"),
                    test_tpsl=ev["test_by_policy"].get("tp5_sl3_60"),
                    search=dict(tested=stats2.get("tested"), a_passed=stats2.get("a_passed"),
                                b_passed=stats2.get("b_passed"), base_B=stats2.get("base_B"))))
        atomic_write_json(self.ws / "units" / "stage2.json", stage2)
        self.mark("stage2", "done", artifact="units/stage2.json",
                  file_hash=sha_file(self.ws / "units" / "stage2.json"))
        self.log("2단 규칙 Test 채점 %d개" % len(stage2))
        return {"_done": True, "_meta": {"note": "stage2"}}

    def task_diag(self, params):
        mem, up = self.merged()
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        day_bases = prep["day_bases"]
        Fte = np.asarray(mem["F"][:up])
        regime_diag = []
        for feat, buckets in (("mkt_breadth30", [(0.0, 0.30), (0.30, 0.45), (0.45, 0.60), (0.60, 1.01)]),
                              ("mkt_medret30", [(-100.0, -1.0), (-1.0, -0.3), (-0.3, 0.0),
                                                (0.0, 0.3), (0.3, 100.0)])):
            col = np.asarray(Fte[:, sm.FIDX[feat]], dtype=np.float32)
            for lo, hi in buckets:
                m = (col >= lo) & (col < hi)
                if m.sum() < 50:
                    continue
                s30 = sm.simulate(mem, m, up, "fix30", day_base=day_bases["fix30"], bench_key="bench30")
                s5 = sm.simulate(mem, m, up, "tp5_sl3_60", day_base=day_bases["tp5_sl3_60"], bench_key="bench60")
                regime_diag.append(dict(feature=feat, lo=lo, hi=hi, rows=int(m.sum()),
                                        fix30=dict(n=s30.get("n"), ev=s30.get("ev"), win=s30.get("win"),
                                                   t=s30.get("t"), excess_mkt=s30.get("excess_mkt")),
                                        tp5_sl3_60=dict(n=s5.get("n"), ev=s5.get("ev"), win=s5.get("win"),
                                                        t=s5.get("t"), excess_mkt=s5.get("excess_mkt"))))
        # 시장필터 오버레이
        train = self.train()
        A, B = self.split_ab(train)
        stage1 = read_json(self.ws / "units" / "stage1.json", []) or []
        stage2 = read_json(self.ws / "units" / "stage2.json", []) or []
        overlay = []
        best_rules = [("1단#%d" % r["rank"], r) for r in stage1[:2]] + \
                     [("2단%d%%#%d" % (r["pool_pct"], r["rank"]), r) for r in stage2[:2]]
        for nm, r in best_rules:
            if self.left() < 2.0:
                atomic_write_json(self.ws / "units" / "diag.json",
                                  dict(regime_diag=regime_diag, overlay=overlay, partial=True))
                return {"_done": False}
            rule = tuple((sm.FIDX[c["feature"]], c["op"], float(c["thr"])) for c in r["conditions"])
            base_mt = sm.mask_from_rule(Fte, rule)
            mB0 = sm.mask_from_rule(B["F"], rule)
            best_ov = None
            colB = B["F"][:, sm.FIDX["mkt_breadth30"]]
            colT = np.asarray(Fte[:, sm.FIDX["mkt_breadth30"]], dtype=np.float32)
            for q in (30, 50, 70):
                t_ = float(np.nanpercentile(A["F"][:, sm.FIDX["mkt_breadth30"]], q))
                mB = mB0 & (colB >= t_)
                if mB.sum() < 10:
                    continue
                v = sm.evaluate(mB, B[r["chosen_exit"]], B["w"])
                if v and v["n_eff"] >= 8 and (best_ov is None or v["ev"] > best_ov[1]["ev"]):
                    best_ov = ((q, t_), v)
            if best_ov is None:
                continue
            (q, t_), vB = best_ov
            mt = base_mt & (colT >= t_)
            s = sm.simulate(mem, mt, up, r["chosen_exit"], day_base=day_bases[r["chosen_exit"]],
                            bench_key="bench%d" % sm.PHOR[r["chosen_exit"]])
            base_sim = sm.simulate(mem, base_mt, up, r["chosen_exit"],
                                   day_base=day_bases[r["chosen_exit"]],
                                   bench_key="bench%d" % sm.PHOR[r["chosen_exit"]])
            overlay.append(dict(rule=nm, exit=r["chosen_exit"], breadth_q=q, breadth_thr=round(t_, 4),
                                trainB=dict(n=vB["n"], n_eff=vB["n_eff"], ev=vB["ev"]),
                                test_no_filter=base_sim, test_with_filter=s))
        atomic_write_json(self.ws / "units" / "diag.json", dict(regime_diag=regime_diag, overlay=overlay))
        self.mark("diag", "done", artifact="units/diag.json",
                  file_hash=sha_file(self.ws / "units" / "diag.json"))
        self.log("시장방향 진단 %d구간 · 오버레이 %d개" % (len(regime_diag), len(overlay)))
        return {"_done": True, "_meta": {"note": "diag"}}

    def task_evmodel(self, params):
        mem, up = self.merged()
        train = self.train()
        A, B = self.split_ab(train)
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        day_bases = prep["day_bases"]
        evm = sm.build_ev_model(A, log=self.log, key=prep["disc_pk"])
        scT_ev = sm.ev_score(np.asarray(mem["F"][:up]), evm)
        te5 = np.asarray(mem["ev5"][:up]).astype(bool)
        ev_dec = []
        for lbl, pct in (("상위1%", 99), ("상위5%", 95), ("상위10%", 90), ("상위20%", 80), ("하위20%", 20)):
            if lbl.startswith("하위"):
                m = scT_ev <= np.percentile(scT_ev, pct)
            else:
                m = scT_ev >= np.percentile(scT_ev, pct)
            sM = sm.simulate_multi(mem, m, up, pkeys=["fix30", "tp5_sl3_60"], day_bases=day_bases,
                                   with_path=False)
            ev_dec.append(dict(bucket=lbl, trades=sM["fix30"]["n"], ev30=sM["fix30"]["ev"],
                               win30=sM["fix30"]["win"], excess_mkt30=sM["fix30"].get("excess_mkt"),
                               ev_tpsl=sM["tp5_sl3_60"]["ev"],
                               surge_rate=round(float((m & te5).sum() / max(m.sum(), 1)), 4),
                               capture=round(float((m & te5).sum() / max(int(te5.sum()), 1)), 3)))
        payload = dict(beta={sm.FKEYS[f]: round(float(b), 4) for f, b in zip(evm["feats"], evm["beta"])},
                       deciles=ev_dec)
        atomic_write_json(self.ws / "units" / "evmodel.json", payload)
        self.mark("evmodel", "done", artifact="units/evmodel.json",
                  file_hash=sha_file(self.ws / "units" / "evmodel.json"))
        return {"_done": True, "_meta": {"note": "evmodel"}}

    def task_prevgen(self, params):
        """직전 세대 규칙 재평가(자가발전 연속성)."""
        mem, up = self.merged()
        train = self.train()
        A, B = self.split_ab(train)
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        day_bases = prep["day_bases"]
        Fte = np.asarray(mem["F"][:up])
        old_markets, _ = self.old_markets()
        old_eval = []
        for om in old_markets.get(self.code, {}).get("rules", []):
            try:
                rule = tuple((sm.FIDX[c["feature"]], c["op"], float(c["thr"])) for c in om["conditions"])
            except Exception:
                continue
            if self.left() < 2.0:
                return {"_done": False}
            tm = sm.mask_from_rule(Fte, rule)
            s_now = sm.simulate_multi(mem, tm, up, day_bases=day_bases)

            def _sn(pk):
                return s_now.get(pk) or {}
            mB_r = sm.mask_from_rule(B["F"], rule)
            bestB, tabB = sm.pick_exit(B, mB_r, max(8, self.cfg["min_trades"] // 3))
            best_g16 = bestB[0] if bestB else None
            old_eval.append(dict(conditions=om["conditions"],
                                 gen15_test30=om.get("test30"), gen15_test_tpsl=om.get("test_tpsl"),
                                 gen16_by_policy={pk: dict(n=_sn(pk).get("n"), ev=_sn(pk).get("ev"),
                                                           win=_sn(pk).get("win"),
                                                           excess_mkt=_sn(pk).get("excess_mkt"),
                                                           t=_sn(pk).get("t")) for pk in sm.PKEYS},
                                 gen16_best_exit_on_trainB=best_g16,
                                 gen16_best=dict(n=_sn(best_g16).get("n"), ev=_sn(best_g16).get("ev"),
                                                 win=_sn(best_g16).get("win"),
                                                 excess_mkt=_sn(best_g16).get("excess_mkt"),
                                                 t=_sn(best_g16).get("t")) if best_g16 else None))
        atomic_write_json(self.ws / "units" / "prevgen.json", old_eval)
        self.mark("prevgen", "done", artifact="units/prevgen.json",
                  file_hash=sha_file(self.ws / "units" / "prevgen.json"))
        return {"_done": True, "_meta": {"note": "prevgen"}}

    def task_assemble(self, params):
        """일괄 실행(main)과 같은 구조의 시장 결과 payload 를 조립한다."""
        mem, up = self.merged()
        train = self.train()
        A, B = self.split_ab(train)
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        sc = read_json(self.ws / "units" / "score.json", {}) or {}
        diag = read_json(self.ws / "units" / "diag.json", {}) or {}
        evm = read_json(self.ws / "units" / "evmodel.json", {}) or {}
        old_eval = read_json(self.ws / "units" / "prevgen.json", []) or []
        stage1 = [{k: v for k, v in r.items() if not k.startswith("_")}
                  for r in (read_json(self.ws / "units" / "stage1.json", []) or [])]
        stage2 = read_json(self.ws / "units" / "stage2.json", []) or []
        old_markets, prev = self.old_markets()
        day_bases = prep["day_bases"]
        cfg = self.cfg
        plan = self.cp["plan"]

        te5 = np.asarray(mem["ev5"][:up]).astype(bool)
        te10 = np.asarray(mem["ev10"][:up]).astype(bool)
        te20 = np.asarray(mem["ev20"][:up]).astype(bool)
        te_ts = np.asarray(mem["ts"][:up]); te_sym = np.asarray(mem["sym"][:up])
        W = sm.W_SURGE * 60
        ev_stats = dict(
            train_5=len(sm.dedupe_fast(train["ts"], train["sym"], np.where(np.asarray(train["ev5"]).astype(bool))[0], W)),
            train_10=len(sm.dedupe_fast(train["ts"], train["sym"], np.where(np.asarray(train["ev10"]).astype(bool))[0], W)),
            train_20=len(sm.dedupe_fast(train["ts"], train["sym"], np.where(np.asarray(train["ev20"]).astype(bool))[0], W)),
            test_5=len(sm.dedupe_fast(te_ts, te_sym, np.where(te5)[0], W)),
            test_10=len(sm.dedupe_fast(te_ts, te_sym, np.where(te10)[0], W)),
            test_20=len(sm.dedupe_fast(te_ts, te_sym, np.where(te20)[0], W)),
            test_5_bars=int(te5.sum()), test_10_bars=int(te10.sum()))
        post = dict(f5=round(float(np.nanmedian(np.asarray(mem["f5"][:up])[te10])), 2),
                    f15=round(float(np.nanmedian(np.asarray(mem["f15"][:up])[te10])), 2),
                    f30=round(float(np.nanmedian(np.asarray(mem["f30"][:up])[te10])), 2))
        # 규칙 후보 비교표
        cand_rows = []
        for r in stage1:
            cand_rows.append(dict(kind="1단", name="1단#%d" % r["rank"], conditions=r["conditions"],
                                  exit=r["chosen_exit"], trainB_ev=r.get("trainB_chosen_ev"),
                                  trainB_n_eff=r["trainB"]["n_eff"], test=r["test"]))
        for r in stage2:
            cand_rows.append(dict(kind="2단", name="2단%d%%#%d" % (r["pool_pct"], r["rank"]),
                                  conditions=r["conditions"], exit=r["chosen_exit"],
                                  trainB_ev=r.get("trainB_chosen_ev"), trainB_n_eff=r["trainB"]["n_eff"],
                                  test=r["test"]))
        for pk in sm.PKEYS:
            cand_rows.append(dict(kind="정책만", name="필터없음·%s" % pk, conditions=[], exit=pk,
                                  trainB_ev=None, trainB_n_eff=None, test=prep["base_clean"][pk]))
        for o in diag.get("overlay", []):
            cand_rows.append(dict(kind="시장필터", name="%s+시장폭>=%s" % (o["rule"], o["breadth_thr"]),
                                  conditions=[], exit=o["exit"], trainB_ev=o["trainB"]["ev"],
                                  trainB_n_eff=o["trainB"]["n_eff"], test=o["test_with_filter"]))
        sel_min_eff = max(20, cfg["min_trades"] // 2)
        eligible = [c for c in cand_rows if c["trainB_ev"] is not None and c["test"]
                    and (c["trainB_n_eff"] or 0) >= sel_min_eff]
        eligible.sort(key=lambda c: -c["trainB_ev"])
        best_pick = eligible[0] if eligible else None
        robust = [c for c in eligible if (c["test"].get("n") or 0) >= 100]
        best_robust = robust[0] if robust else None
        best_test_pick = None
        tt = [c for c in cand_rows if c["test"] and c["test"].get("t") is not None]
        if tt:
            best_test_pick = max(tt, key=lambda c: c["test"]["ev"])
        g1 = old_markets.get(self.code, {})
        g1_rules = g1.get("rules", [])
        g1_best = None
        if g1_rules:
            g1_best = dict(conditions=g1_rules[0]["conditions"],
                           test30=g1_rules[0].get("test30"),
                           test_tpsl=g1_rules[0].get("test_tpsl"))
        s1 = read_json(self.ws / "units" / "search_1_stats.json", {}) or {}
        v2 = dict(
            engine=sm.ENGINE_VERSION,
            regime={k: v for k, v in self.regime().items() if not isinstance(v, np.ndarray)},
            baseline_by_policy=prep["base_clean"],
            regime_diag=diag.get("regime_diag", []),
            score_pool=sc["pool_info"],
            stage1=stage1, stage2=stage2, regime_overlay=diag.get("overlay", []),
            candidates=cand_rows, best_by_trainB=best_pick, best_by_trainB_robust=best_robust,
            selection_rule=dict(min_trainB_eff=sel_min_eff,
                                note="Train B 기대값 최고를 고른다(Test 미열람). robust는 Test 표본 100건 이상 후보 중 최고."),
            best_by_test=dict(name=best_test_pick["name"], exit=best_test_pick["exit"],
                              test=best_test_pick["test"]) if best_test_pick else None,
            vs_gen1=sm._vs_gen1(g1_best, best_pick, best_robust),
            search_stats_1st=s1, disc_policy=dict(key=prep["disc_pk"], trainA_ev=prep["polA"][prep["disc_pk"]],
                                                  table=prep["polA"]),
            combos_evaluated_on_test=len(cand_rows))
        payload = dict(
            label=cfg["label"], fee=cfg["fee"], min_turnover=cfg["min_turnover"],
            unit=cfg["unit"], cut_day=plan["cut_day"],
            data=dict(bars=int((read_json(self.ws / "units" / "counters.json", {}) or {}).get("bars_read")
                               or plan.get("bars_read") or plan["bars"]),
                      symbols=int((read_json(self.ws / "units" / "counters.json", {}) or {}).get("symbols")
                                  or plan.get("sym_total") or plan["nsyms"]),
                      candidates=int((read_json(self.ws / "units" / "counters.json", {}) or {})
                                     .get("cand_rows") or 0),
                      train_rows=prep["rows"]["train"], test_rows=up,
                      kept_rows=prep["rows"]["train"] + up),
            events=ev_stats, base_surge_rate=round(float(te5.mean()), 5),
            base_surge10_rate=round(float(te10.mean()), 5), top_features=prep["tops"],
            baseline=dict(train_all=prep["base_train"]["train_all"],
                          train_control=prep["base_train"]["train_control"],
                          train_event=prep["base_train"]["train_event"],
                          test_all=prep["base_clean"]["fix30"],
                          by_policy=prep["base_full"]["fix30"]),
            post_event_path=post,
            rules=stage1, prev_generation_eval=old_eval,
            search_stats=s1,
            score_model=[dict(feature=m[0], label=sm.FLABEL[m[0]], weight=round(m[4], 4),
                              mean=round(m[2], 4), sd=round(m[3], 4)) for m in sc["model"]],
            ev_model=evm,
            gen15_snapshot=dict(best_rule=g1_best,
                                test_all=(g1.get("baseline") or {}).get("test_all")),
            v2=v2,
            provenance=dict(experiment_id=self.cp.get("experiment_id"),
                            data_cutoff=self.cp.get("data_cutoff"),
                            last_complete_session=self.cp.get("last_complete_session"),
                            universe_hash=self.cp.get("universe_hash"),
                            source_db_id=self.cp.get("source_db_id"),
                            feature_version=self.cp.get("feature_version"),
                            label_version=self.cp.get("label_version"),
                            cost_version=self.cp.get("cost_version"),
                            session_calendar_version=self.cp.get("session_calendar_version"),
                            hypothesis_family_hash=self.cp.get("hypothesis_family_hash"),
                            code_sha=self.cp.get("code_sha"),
                            staged=True, chunks=int(self.unit("features").get("seq") or 0)))
        atomic_write_json(self.ws / "units" / "assemble.json", payload)
        self.mark("assemble", "done", artifact="units/assemble.json",
                  file_hash=sha_file(self.ws / "units" / "assemble.json"))
        self.log("조립 완료: 선택 %s / %s → Test n=%s ev=%s" % (
            (best_pick or {}).get("name"), (best_pick or {}).get("exit"),
            ((best_pick or {}).get("test") or {}).get("n"),
            ((best_pick or {}).get("test") or {}).get("ev")))
        return {"_done": True, "_meta": {"note": "assemble"}}

    # ── 검증 ──
    def task_verify(self, params):
        """산출물 5종 자체 검증 — 실패하면 VERIFIED 로 넘어가지 않는다."""
        checks = []

        def ck(name, ok, detail=""):
            checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:400]))

        # 1) 청크 무손상·전수
        n = int(self.unit("features").get("seq") or 0)
        bad = [i for i in range(n) if not (self.ws / "features" / ("chunk_%03d.npz" % i)).exists()]
        ck("chunks_present", not bad, "누락 %s / %d" % (bad[:3], n))
        cur = int(self.unit("features").get("cursor") or 0)
        ck("features_complete", cur >= int(self.cp["plan"]["nsyms"]), "%s/%s" % (cur, self.cp["plan"]["nsyms"]))
        # 2) 병합 행수 = 배치 합
        d = self.ws / "merged"
        meta = read_json(d / "meta.json", {}) or {}
        mem, up = self.merged()
        ck("merged_rows", int(meta.get("test_rows") or -1) == up and up > 0, "%s vs %s" % (meta.get("test_rows"), up))
        # 3) 시그니처 재확인(중간에 데이터·코드가 바뀌지 않았는가)
        sg = signatures(self.code, self.cfg)
        cur_inputs = sg.get("inputs", {})
        diff = [k for k in ("data_cutoff", "universe_hash", "feature_version",
                            "hypothesis_family_hash", "code_sha")
                if cur_inputs.get(k) != self.cp.get("inputs", {}).get(k)]
        ck("inputs_unchanged", not diff, "변경 %s" % diff)
        # 4) 기준선·이벤트 재계산 일치
        prep = read_json(self.ws / "units" / "prep.json", {}) or {}
        kk = sm.sim_core(mem, np.ones(up, bool), up)
        net = np.asarray(mem["fix30"][:up], dtype=np.float64)[kk]
        st = sm.stats_of(net, kk, mem, up, bench_key="bench30", with_path=True)
        ck("baseline_recompute", abs((st.get("ev") or 0) - (prep["base_clean"]["fix30"].get("ev") or 0)) < 1e-9,
           "%s vs %s" % (st.get("ev"), prep["base_clean"]["fix30"].get("ev")))
        # 5) 규칙 재평가 일치(1단 상위 3개를 Train B에서 다시 계산)
        train = self.train()
        A, B = self.split_ab(train)
        cands = self._load_cands("1")
        ok_rules = True
        detail = []
        for rA, rB, rule in cands[:3]:
            vb = sm.evaluate(sm.cond_mask(B["F"], rule), B[prep["disc_pk"]], B["w"])
            same = (vb and rB and vb["n"] == rB["n"] and abs(vb["ev"] - rB["ev"]) < 1e-9)
            ok_rules &= bool(same)
            detail.append("%s n=%s ev=%s" % (bool(same), (vb or {}).get("n"), (vb or {}).get("ev")))
        ck("rules_recompute", ok_rules, " ; ".join(detail))
        # 6) DB 읽기 전용 증적
        ck("db_read_only", self.cp.get("db_read", {}).get("mode") == "ro", self.cp.get("db_read"))
        # 7) 조립 산출물 존재·해시
        asm = self.ws / "units" / "assemble.json"
        ck("assembled", asm.exists(), asm.name)
        allok = all(c["ok"] for c in checks)
        atomic_write_json(self.ws / "units" / "verify.json", dict(checks=checks, ok=allok,
                                                                  at=datetime.now(KST).isoformat(timespec="seconds")))
        if not allok:
            # 입력이 바뀌었으면 실패로 끝내지 않고 새 실험으로 분기한다(이전 정본은 그대로)
            if [c["check"] for c in checks if not c["ok"]] == ["inputs_unchanged"]:
                self.branch("inputs_changed_at_verify")
                self.save(status="RUNNING")
                return {"_done": False, "_meta": {"note": "입력 변경 → 새 실험 분기"}}
            raise RuntimeError("검증 실패: " + ", ".join(c["check"] for c in checks if not c["ok"]))
        self.mark("verify", "done", artifact="units/verify.json",
                  file_hash=sha_file(self.ws / "units" / "verify.json"))
        self.log("검증 %d/%d PASS" % (sum(c["ok"] for c in checks), len(checks)))
        return {"_done": True, "_meta": {"note": "verify"}}

    # ── 게시(원자적 교체) ──
    def task_publish(self, params):
        payload = read_json(self.ws / "units" / "assemble.json")
        if not payload:
            raise RuntimeError("조립 산출물 없음")
        # P0-7(31차): OOS 순손익이 음수인 세대는 **승격하지 않는다**. 규칙은 후보로 게시하되
        #   promotion 블록에 판정·근거를 남긴다(삭제·재작성 없이 메타데이터만 추가).
        promo = promotion_gate(payload)
        payload = dict(payload)
        payload["promotion"] = promo
        old = read_json(sm.OUT_JSON, {}) or {}
        gen = int(old.get("generation", 0)) + 1
        markets = dict(old.get("markets", {}))
        markets[self.code] = payload
        out = dict(generated_at=time.strftime("%Y-%m-%d %H:%M:%S"), generation=gen,
                   engine=sm.ENGINE_VERSION,
                   config=dict(W_SURGE=sm.W_SURGE, H_TRADE=sm.H_TRADE, DELAY=sm.DELAY,
                               TP=sm.TP, SL=sm.SL, TRAIN_FRAC=sm.TRAIN_FRAC,
                               CTRL_STRIDE=sm.CTRL_STRIDE,
                               entry="신호봉 종가 확인 → 5분 뒤 진입",
                               exit_policies=[dict(key=p["key"], label=p["label"]) for p in sm.POLICIES],
                               regime=dict(breadth=sm.REG_TURN_FRAC, min_syms=sm.REG_MIN_SYMS)),
                   features={k: sm.FLABEL[k] for k in sm.FKEYS}, markets=markets,
                   previous_generation=old.get("generation"),
                   stage_provenance=dict(generator="surge_stage", experiment_id=self.cp.get("experiment_id"),
                                         data_cutoff=self.cp.get("data_cutoff"),
                                         completed_at=datetime.now(KST).isoformat(timespec="seconds")))
        data = json.dumps(out, ensure_ascii=False, indent=2).encode()
        h = atomic_write_bytes(sm.OUT_JSON, data)
        back = read_json(sm.OUT_JSON, {}) or {}
        # 재독 검증: 방금 쓴 시장 결과가 그대로 읽히는가
        got = ((back.get("markets") or {}).get(self.code) or {}).get("provenance", {})
        if got.get("experiment_id") != self.cp.get("experiment_id"):
            raise RuntimeError("게시 재독 불일치")
        self.mark("publish", "done", artifact=None, file_hash=h, generation=gen,
                  out_path=str(sm.OUT_JSON))
        self.cp["published"] = dict(path=str(sm.OUT_JSON), sha256=h, generation=gen,
                                    at=datetime.now(KST).isoformat(timespec="seconds"))
        self.log("게시: %s (generation %d, sha256 %s)" % (sm.OUT_JSON.name, gen, h[:12]))
        return {"_done": True, "_meta": {"note": "publish"}}


# ── CLI ──────────────────────────────────────────────────────────────────────
def _parse(argv):
    args = argv[1:]
    opt = dict(market=None, stage="next", max_seconds=40.0, experiment_id=None,
               workspace=None, quiet=False, json_out=False)
    i = 0
    while i < len(args):
        a = args[i]
        if a == "--market" and i + 1 < len(args):
            opt["market"] = args[i + 1]; i += 2; continue
        if a == "--stage" and i + 1 < len(args):
            opt["stage"] = args[i + 1]; i += 2; continue
        if a == "--max-seconds" and i + 1 < len(args):
            opt["max_seconds"] = float(args[i + 1]); i += 2; continue
        if a == "--experiment-id" and i + 1 < len(args):
            opt["experiment_id"] = args[i + 1]; i += 2; continue
        if a == "--workspace" and i + 1 < len(args):
            opt["workspace"] = args[i + 1]; i += 2; continue
        if a == "--quiet":
            opt["quiet"] = True; i += 1; continue
        if a == "--json":
            opt["json_out"] = True; i += 1; continue
        i += 1
    return opt


def default_workspace(market):
    env = os.environ.get("SURGE_STAGE_DIR")
    if env:
        return Path(env)
    return sm.ROOT / "research" / ".surge_stage" / market


def run(argv):
    opt = _parse(argv)
    market = (opt["market"] or "kr").lower()
    if market not in sm.MARKETS:
        print(json.dumps(dict(error="unknown market %s" % market), ensure_ascii=False))
        return 2
    ws = Path(opt["workspace"]) if opt["workspace"] else default_workspace(market)
    ws = ws if ws.is_absolute() else (sm.ROOT / ws)
    r = Runner(market, ws, max_seconds=opt["max_seconds"], exp_id=opt["experiment_id"],
               quiet=opt["quiet"])
    r.exp_id = opt["experiment_id"]
    if opt["stage"] == "status":
        cp = read_json(r.cp_path, {}) or {}
        print(json.dumps(dict(stage=r.stage() if cp else "PENDING", status=cp.get("status"),
                              experiment_id=cp.get("experiment_id"), units={
                                  k: v.get("status") for k, v in (cp.get("units") or {}).items()},
                              plan=cp.get("plan"), cursor=(cp.get("units") or {}).get("features", {}).get("cursor"),
                              published=cp.get("published")), ensure_ascii=False))
        return 0
    if opt["stage"] == "reset":
        # 개발용: 이 실험 폴더만 비운다(게시본은 건드리지 않는다).
        import shutil
        for sub in ("units", "features", "merged"):
            shutil.rmtree(ws / sub, ignore_errors=True)
        for f in ("checkpoint.json", "regime.npz", "regime_meta.json"):
            (ws / f).unlink(missing_ok=True)
        print(json.dumps(dict(reset=str(ws))))
        return 0
    if not r.acquire():
        print(json.dumps(dict(action="busy_skip", workspace=str(ws)), ensure_ascii=False))
        return 5
    try:
        if r.unit_ok("plan") and r.inputs_changed():
            r.branch("db_changed")
        if opt["stage"] in ("next", "run"):
            results = []
            while True:
                task = r.next_task()
                if task is None:
                    break
                res = r.run_next()
                results.append(res)
                if res.get("action") == "error":
                    act = res.pop("action")
                    print(json.dumps(dict(action=act, stage=r.stage(), **res), ensure_ascii=False))
                    return 2
                if r.left() < 6.0:
                    break
            stage = r.stage()
            st = r.cp.get("status")
            if stage == "PUBLISHED":
                r.save(status="COMPLETE")
            print(json.dumps(dict(action="round", stage=stage, status=r.cp.get("status"),
                                  experiment_id=r.cp.get("experiment_id"),
                                  completed_count=r.cp.get("completed_count"),
                                  total_count=r.cp.get("total_count"),
                                  units=results, left=round(r.left(), 1)), ensure_ascii=False))
            return 0
        if opt["stage"] == "verify":
            if not r.unit_ok("assemble"):
                print(json.dumps(dict(action="verify", stage=r.stage(),
                                      note="조립 전이라 검증할 수 없습니다"), ensure_ascii=False))
                return 3
            try:
                r.task_verify({})
            except Exception as exc:
                print(json.dumps(dict(action="verify", stage=r.stage(), ok=False,
                                      error=str(exc),
                                      checks=read_json(ws / "units" / "verify.json", {}).get("checks")),
                                 ensure_ascii=False))
                return 2
            print(json.dumps(dict(action="verify", stage=r.stage(),
                                  checks=read_json(ws / "units" / "verify.json", {})), ensure_ascii=False))
            return 0
        if opt["stage"] == "finalize":
            task = r.next_task()
            if task and task[0] == "publish":
                res = r.run_next()
                print(json.dumps(dict(action="finalize", stage=r.stage(), res=res), ensure_ascii=False))
                return 0
            print(json.dumps(dict(action="finalize", stage=r.stage(),
                                  note="게시 가능한 상태가 아닙니다(검증 미완료)"), ensure_ascii=False))
            return 3
        print(json.dumps(dict(error="unknown --stage %s" % opt["stage"]), ensure_ascii=False))
        return 2
    finally:
        r.release()


if __name__ == "__main__":
    sys.exit(run(sys.argv))
