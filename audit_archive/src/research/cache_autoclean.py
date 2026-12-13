#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""파생 캐시 자동 정리(무과금·AI 호출 0) — 2026-12-13 신설.

정욱님 지시: "자동으로 필요없는 건 정리".
대상은 **완료된 일회성 연구의 파생 캐시(.npz/.npy/.pkl)** 와 **중복이 증명된 임시 DB 사본**뿐이다.
원자료·라이브 파일·문서·코드·로그는 절대 지우지 않는다.

안전 기준(전부 만족해야 삭제)
 1) 보호 접두에 속하지 않음 (research/.p119, scheduled-actions 전체, work_us_alpha, work_r63_ob_v3,
    work_r77/87/88/89, research/p123_v3, research/.lab, research/.p118, .p84_track_b, .p91, .p120, .p121,
    .p78_work, .p88_track_a/b, .p46_shadow, .p90_early, .p79_track_a, .p64_long_data, .p55_prospective,
    .p101c, research/lab_chunks, research/.env_probe, handoffs, memory, downloads, attachments, browser,
    이 감사 폴더)
 2) 심볼릭 링크 아님 · 하드링크(nlink) 1 · 확장자 .npz/.npy/.pkl (DB는 사본 규칙만)
 3) 판정 시점과 삭제 직전의 크기·mtime 이 동일(다시 쓰이는 중이면 건너뜀)
 4) 마지막 수정이 --hours(기본 48h) 이상 지남
 5) **생성 스크립트가 확인됨** — 그 실행 폴더(run root) 안의 스크립트, 또는 같은 이름 계열의 상위 러너
    (예: research/.p70_track_b ↔ research/p70_track_b_*.py)가 저장 호출과 함께 이 파일을 가리켜야 한다.
      NAME   : 파일명(stem) 그대로를 씀
      FOLDER : 저장 호출 + stem 토큰 절반 이상 등장
 6) **라이브 코드가 참조하지 않음** — scheduled-actions 전체(.py/.sh/.md)와 거기서 호출하는
    research 최상위 러너(.py/.sh)의 텍스트에 폴더 경로 또는 파일명이 없어야 함
 7) 회차 상한(--max-files 200, --max-gib 4.0) — 넘으면 상한까지만 지우고 다음 회차로

DB 사본 규칙(중복 증명형)
  · 파일명이 *_bak / *_copy / copy_of_* / *_snapshot / precutover / *_old 로 끝남
  · 접미를 뗀 같은 이름의 DB 가 같은 크기로 실제 존재 — 없으면 건너뜀

부하(0원) 설계
  · 폴더 단위 큐(유닛)를 하루 한 번(--pass-interval-h 20) 도는 재개형 패스로 훑는다.
  · check.sh 는 4시간마다 부르지만, 패스가 끝난 뒤에는 즉시 끝나므로 평시 비용 ≈ 0.
  · 한 회차 작업 예산 --budget-s(기본 60초). 남은 유닛은 다음 호출에서 이어서.
  · AI·네트워크 호출 없음.

사용
  python3 research/cache_autoclean.py                       # 미리보기(기본) — 아무것도 지우지 않음
  python3 research/cache_autoclean.py --apply --confirm     # 실제 삭제(로그·상태 기록)
  python3 research/cache_autoclean.py --roots-from f.txt --no-pass-gate --hours 1 --max-mib 50 \
      --budget-s 0 --apply --confirm                        # 수동 1회 정리
  python3 research/cache_autoclean.py --selftest            # 안전장치 합성시험
종료코드  0=할 일 있었음(후보/삭제)  1=할 게 없음  2=오류(알림 대상)
"""
import argparse
import datetime as dt
import json
import os
import re
import shutil
import sys
import tempfile
import time

WS = "/workspace"
ACTION_STATE = os.path.join(WS, "scheduled-actions/🗄️-3시장-db-자동분할/state")
PRUNE = {".venv_research", ".git", "node_modules", "__pycache__", ".cache", ".local", "tool-results"}
EXT = (".npz", ".npy", ".pkl")

PROTECT = [
    "research/.p119/", "scheduled-actions/", "work_us_alpha/",
    "work_pickle_r",  # 현재 R-시리즈 연구 라인(work_pickle_r1~): 사용자가 이어서 쓰는 폴더
    "work_r63_ob_v3/", "work_r77/", "work_r87/", "work_r88/", "work_r89/",
    "research/p123_v3/", "research/.p118/", "research/.p84_track_b/", "research/.p91/",
    "research/.p120/", "research/.p121/", "research/.p78_work/",
    "research/.p88_track_a/", "research/.p88_track_b/", "research/.p46_shadow/",
    "research/.p90_early/", "research/.p79_track_a/", "research/.p64_long_data/",
    "research/.p55_prospective/", "research/.p101c/", "research/.lab/",
    "research/lab_chunks/", "research/.env_probe/",
    "handoffs/", "memory/", "downloads/", "attachments/", "browser/",
    "research/db_audit_p108_20261213/",
]

WRITE_RE = re.compile(
    r"(savez_compressed|savez|np\.save|joblib\.dump|pickle\.dump|to_pickle|"
    r"np\.memmap\s*\([^)]*mode\s*=\s*['\"]w)")
DB_COPY_RE = re.compile(r"(_bak|_copy|copy_of|_snapshot|precutover|_old)$", re.I)

# 직전 차수(2026-12-13 12:31) 보존·보류 목록 — 크기와 무관하게 절대 건드리지 않는다.
KEEP_PATHS = {
    "research/.p108_snap_2035.pkl",
    "research/.p70_track_a/mm/UP_L.npy",
    "research/.p69_track_b/mm/UP_L.npy",
    "research/.p68_track_b/mm/UP_L.npy",
    "research_isolated/a216_a198_stress_fix_20261207/data/up_all.pkl",
    "research_isolated/a198_economic_predictor_20261207/data/up_all.pkl",
}


def protected(rel):
    return any(rel.startswith(p) for p in PROTECT)


def is_db_copy_name(name):
    stem = name[:-3] if name.endswith(".db") else name
    return bool(DB_COPY_RE.search(stem))


def db_original_name(name):
    """live_bak.db → live.db, copy_of_x.db → x.db, y_snapshot.db → y.db."""
    stem = name[:-3] if name.endswith(".db") else name
    m = re.search(r"^copy_of_(.+)$", stem, re.I)
    if m:
        return m.group(1) + ".db"
    m = re.search(r"^(.+?)(_bak|_copy|_snapshot|precutover|_old)$", stem, re.I)
    if m:
        return m.group(1) + ".db"
    return None


def tokens(stem):
    return [t.lower() for t in re.split(r"[^A-Za-z0-9가-힣]+", stem) if len(t) >= 3]


def stem_tokens(stem):
    """(토큰, 매칭방식) — 3자 이상 소문자 부분일치, 시장코드(up/kr/us)는 단어 경계, 그 외 2자 대문자는 정확일치."""
    raw = [t for t in re.split(r"[^A-Za-z0-9가-힣]+", stem) if t]
    out = [(t.lower(), "sub") for t in raw if len(t) >= 3]
    out += [(t.upper(), "word") for t in raw if len(t) == 2 and t.isupper()]
    out += [(t.lower(), "word") for t in raw if t.lower() in ("up", "kr", "us") and len(t) == 2]
    return out


def walk_files(base):
    """scandir 재귀 — (relpath, stat) 스트림. 보호 구역은 들어가지 않는다."""
    stack = [base]
    while stack:
        d = stack.pop()
        try:
            it = os.scandir(d)
        except OSError:
            continue
        with it:
            for e in it:
                try:
                    if e.is_dir(follow_symlinks=False):
                        if e.name in PRUNE:
                            continue
                        rel = os.path.relpath(e.path, WS)
                        if protected(rel + "/"):
                            continue
                        stack.append(e.path)
                        continue
                    st = e.stat(follow_symlinks=False)
                except OSError:
                    continue
                yield os.path.relpath(e.path, WS), st


def run_root(rel):
    """한 번의 연구 실행 폴더 — research/.p98, research/lab_chunks, work_r66, tmp 등."""
    parts = rel.split("/")
    if len(parts) >= 2 and parts[0] in ("research", "research_isolated"):
        return parts[0] + "/" + parts[1]
    return parts[0]


def affinity_tokens(root):
    """run root 이름에서 러너 파일명 접두로 쓸 토큰 (예: '.p70_track_b' → p70, track, b 중 p70·track)."""
    name = os.path.basename(root).lstrip(".")
    toks = [t for t in re.split(r"[^A-Za-z0-9]+", name) if len(t) >= 3]
    # p70_track_b → ['p70','track','b'] 중 'b' 같은 1자는 제외, 'p70'·'track' 유지
    return toks


class Cleaner:
    def __init__(self, args):
        self.a = args
        self.script_cache = {}
        self.corpus = None
        self.root_scripts = {}
        self.idle_cache = {}

    # ── 라이브 참조 코퍼스 ────────────────────────────────────────────
    def _read_small(self, p, limit=800_000):
        try:
            if os.path.getsize(p) > limit:
                return ""
            return open(p, encoding="utf-8", errors="ignore").read()
        except OSError:
            return ""

    def build_corpus(self):
        """scheduled-actions 코드 + 그 코드가 호출하는 research 최상위 러너."""
        sa_parts = []
        sa_root = os.path.join(WS, "scheduled-actions")
        for dp, dn, fn in os.walk(sa_root):
            dn[:] = [d for d in dn if d not in PRUNE]
            for f in fn:
                if f.endswith((".py", ".sh", ".md")):
                    sa_parts.append(self._read_small(os.path.join(dp, f)))
        sa_text = "\n".join(sa_parts)
        # scheduled-actions 가 이름으로 부르는 research 최상위 스크립트 = 라이브 러너
        live_parts = []
        try:
            names = [f for f in os.listdir(os.path.join(WS, "research"))
                     if f.endswith((".py", ".sh"))]
        except OSError:
            names = []
        for f in names:
            if f in sa_text:
                live_parts.append(self._read_small(os.path.join(WS, "research", f)))
        self.live_scripts = sum(1 for f in names if f in sa_text)
        return sa_text + "\n" + "\n".join(live_parts)

    def get_corpus(self):
        if self.corpus is not None:
            return self.corpus
        path = self.a.corpus_cache
        if path and os.path.exists(path) and not self.a.rebuild_corpus:
            try:
                age = time.time() - os.path.getmtime(path)
                if age < self.a.pass_interval_h * 3600:
                    self.corpus = open(path, encoding="utf-8", errors="ignore").read()
                    return self.corpus
            except OSError:
                pass
        self.corpus = self.build_corpus()
        if path:
            try:
                os.makedirs(os.path.dirname(path), exist_ok=True)
                tmp = path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(self.corpus)
                os.replace(tmp, path)
            except OSError:
                pass
        return self.corpus

    def live_ref(self, rel):
        c = self.get_corpus()
        d = os.path.dirname(rel)
        base = os.path.basename(rel)
        if d and d in c:
            return "folder:" + d
        if len(base) > 8 and base in c:
            return "file:" + base
        return ""

    # ── 생성 스크립트 증거 ────────────────────────────────────────────
    def scripts_for(self, rel):
        """run root 내부 스크립트 + 같은 이름 계열 상위 러너."""
        root = run_root(rel)
        if root in self.root_scripts:
            return self.root_scripts[root]
        out = []
        base = os.path.join(WS, root)
        shallow = ("/" not in root) or root in ("research", "research_isolated")
        # 1) run root 안의 스크립트 — 컨테이너 최상위는 바로 아래만, 아니면 깊이 3·방문 3,000개 상한
        if shallow:
            try:
                for f in sorted(os.listdir(base)):
                    if f.endswith((".py", ".sh")):
                        out.append(root + "/" + f)
            except OSError:
                pass
        else:
            stack = [(base, 0)]
            visited = 0
            while stack and len(out) < 200 and visited < 3000:
                d, dep = stack.pop()
                try:
                    it = os.scandir(d)
                except OSError:
                    continue
                with it:
                    for e in it:
                        visited += 1
                        try:
                            if e.is_dir(follow_symlinks=False):
                                if e.name not in PRUNE and dep < 3:
                                    stack.append((e.path, dep + 1))
                            elif e.name.endswith((".py", ".sh")):
                                out.append(os.path.relpath(e.path, WS))
                        except OSError:
                            continue
        # 2) 같은 이름 계열 상위 러너 (research 최상위)
        aff = affinity_tokens(root)
        parent = os.path.dirname(root)
        if aff and parent in ("research", "research_isolated"):
            try:
                for f in sorted(os.listdir(os.path.join(WS, parent))):
                    if not f.endswith((".py", ".sh")):
                        continue
                    low = f.lower()
                    if all(t in low for t in aff[:2]):
                        p = os.path.join(parent, f)
                        if p not in out:
                            out.append(p)
            except OSError:
                pass
        self.root_scripts[root] = out
        return out

    def gen_evidence(self, rel):
        base = os.path.basename(rel)
        stem = base.rsplit(".", 1)[0]
        toks = stem_tokens(stem)
        name_hit = folder_hit = ""
        for sp in self.scripts_for(rel):
            if sp not in self.script_cache:
                self.script_cache[sp] = self._read_small(os.path.join(WS, sp))
            txt = self.script_cache[sp]
            if not txt or not WRITE_RE.search(txt):
                continue
            if base in txt or re.search(r"\b%s\b" % re.escape(stem), txt):
                if not name_hit:
                    name_hit = sp
            elif toks:
                low = txt.lower()
                main = [t for t, mode in toks if mode == "sub"]
                use = main if main else [t for t, mode in toks if mode == "word"]
                hit = 0
                for t in use:
                    if t in low:
                        hit += 1
                if hit >= max(1, (len(use) + 1) // 2) and not folder_hit:
                    folder_hit = sp
        if name_hit:
            return "NAME", name_hit
        if folder_hit:
            return "FOLDER", folder_hit
        # 같은 폴더 스크립트가 자기 폴더(__file__ 기준)에 같은 확장자로 저장 → 이 폴더의 산출물
        if rel.lower().endswith((".npz", ".npy")):
            d = os.path.dirname(rel)
            ext = os.path.splitext(rel)[1].lower()
            for sp in self.scripts_for(rel):
                if os.path.dirname(sp) != d:
                    continue
                txt = self.script_cache.get(sp) or self._read_small(os.path.join(WS, sp))
                if not txt or not WRITE_RE.search(txt):
                    continue
                if "__file__" in txt and (ext in txt or "savez" in txt):
                    return "DIR", sp
        return "", ""

    # ── 판정 ─────────────────────────────────────────────────────────
    def decide(self, rel, st, db_sizes_fn=None):
        low = rel.lower()
        is_cache = low.endswith(EXT)
        is_db = low.endswith(".db") and is_db_copy_name(os.path.basename(rel))
        if not (is_cache or is_db):
            return None
        minb = int(self.a.min_mib * 1024 * 1024)
        if st.st_size < minb:
            return None
        if self.a.max_mib and st.st_size >= int(self.a.max_mib * 1024 * 1024):
            return None
        if st.st_nlink != 1:
            return ("REFUSE", "하드링크 %d" % st.st_nlink)
        if time.time() - st.st_mtime < self.a.hours * 3600:
            return ("SKIP", "최근 수정 %.1fh" % ((time.time() - st.st_mtime) / 3600))
        if protected(rel):
            return ("REFUSE", "보호 구역")
        if rel in KEEP_PATHS:
            return ("REFUSE", "직전 차수 보존")
        if self.a.root_idle_days:
            d = os.path.dirname(rel)
            if d not in self.idle_cache:
                try:
                    self.idle_cache[d] = os.stat(os.path.join(WS, d)).st_mtime
                except OSError:
                    self.idle_cache[d] = 0
            if time.time() - self.idle_cache[d] < self.a.root_idle_days * 86400:
                return ("REFUSE", "활성 폴더(최근 %g일 내 파일 추가·삭제)" % self.a.root_idle_days)
        ref = self.live_ref(rel)
        if ref:
            return ("REFUSE", "라이브 참조 " + ref)
        if is_db:
            root = run_root(rel)
            cache = getattr(self, "db_size_cache", None)
            if cache is None:
                cache = CACHE_DB_SIZES()
                self.__dict__["db_size_cache"] = cache
            # 원본은 같은 실행 폴더 안에서만 찾는다(전체 워크스페이스 전수 stat 은 너무 비싸다)
            if root not in cache:
                sizes = {}
                for q, qs in walk_files(os.path.join(WS, root)):
                    if q.lower().endswith(".db") and qs.st_nlink == 1:
                        sizes.setdefault(qs.st_size, []).append(q)
                cache[root] = sizes
            db_sizes = cache[root]
            orig_name = db_original_name(os.path.basename(rel))
            orig = [q for q in db_sizes.get(st.st_size, [])
                    if q != rel and os.path.basename(q) == orig_name] if orig_name else []
            if not orig:
                return ("REFUSE", "DB 사본 원본 미확인")
            return ("DEL", "DBCOPY: 원본 %s" % orig[0])
        grade, script = self.gen_evidence(rel)
        if not grade:
            return ("REFUSE", "생성 스크립트 미확인")
        return ("DEL", "%s: %s" % (grade, script))


def CACHE_DB_SIZES():
    return {}


def collect_db_sizes(units):
    sizes = {}
    for u, _ in units:
        if not os.path.isdir(os.path.join(WS, u)):
            continue
        for rel, st in walk_files(os.path.join(WS, u)):
            if rel.lower().endswith(".db") and st.st_nlink == 1:
                sizes.setdefault(st.st_size, []).append(rel)
    return sizes


def unit_list(args):
    if args.roots_from:
        units = [l.strip() for l in open(args.roots_from, encoding="utf-8") if l.strip()]
        return [(u, False) for u in units if os.path.isdir(os.path.join(WS, u))]
    if args.roots:
        return [(u, False) for u in args.roots if os.path.isdir(os.path.join(WS, u))]
    units = []
    tops = sorted(d for d in os.listdir(WS)
                  if os.path.isdir(os.path.join(WS, d)) and d not in PRUNE
                  and not protected(d + "/"))
    for d in tops:
        if d in ("research", "research_isolated"):
            units.append((d, True))  # 바로 아래 파일만
            try:
                for sub in sorted(os.listdir(os.path.join(WS, d))):
                    p = os.path.join(WS, d, sub)
                    if os.path.isdir(p) and not os.path.islink(p) and sub not in PRUNE \
                            and not protected(d + "/" + sub + "/"):
                        units.append((d + "/" + sub, False))
            except OSError:
                pass
        else:
            units.append((d, False))
    return units


def scan_units(cleaner, units, done_units, all_units, deadline):
    dels, refs = [], []
    done = list(done_units or [])
    done_set = set(done)
    budget_hit = False
    def db_sizes_fn():
        return None  # (호환용) DB 원본 탐색은 decide 안에서 실행 폴더 단위로 한다

    for unit, shallow in units:
        if unit in done_set:
            continue
        if deadline and time.time() > deadline:
            budget_hit = True
            break
        base = os.path.join(WS, unit)
        if shallow:
            targets = []
            try:
                with os.scandir(base) as it:
                    for e in it:
                        if e.is_dir(follow_symlinks=False):
                            continue
                        try:
                            targets.append((os.path.relpath(e.path, WS), e.stat(follow_symlinks=False)))
                        except OSError:
                            continue
            except OSError:
                pass
            stream = targets
        else:
            stream = walk_files(base)  # 제너레이터 — 통째로 list() 하지 않는다(큰 폴더가 60초를 넘길 수 있음)
        i = 0
        for rel, st in stream:
            i += 1
            if deadline and i % 25 == 0 and time.time() > deadline:
                budget_hit = True
                return dels, refs, done, budget_hit  # 이 유닛은 다음 호출에서 처음부터
            r = cleaner.decide(rel, st, db_sizes_fn)
            if r is None:
                continue
            if r[0] == "DEL":
                dels.append({"path": rel, "size": st.st_size, "mtime": int(st.st_mtime),
                             "evidence": r[1], "unit": unit})
            elif r[0] == "REFUSE":
                refs.append((rel, r[1]))
        done.append(unit)
    return dels, refs, done, budget_hit


def apply_delete(dels, a, log_dir):
    os.makedirs(log_dir, exist_ok=True)
    stamp = dt.datetime.now().strftime("%Y%m%dT%H%M%S")
    logp = os.path.join(log_dir, "auto_%s.tsv" % stamp)
    cap = int(a.max_gib * (1 << 30)) if a.max_gib else 0
    done, skipped, nbytes = [], [], 0
    with open(logp, "w", encoding="utf-8") as f:
        f.write("deleted_at\tsize\tmtime\tpath\tevidence\n")
        for c in dels:
            if len(done) >= a.max_files or (cap and nbytes >= cap):
                skipped.append((c["path"], "회차 상한"))
                continue
            full = os.path.join(WS, c["path"])
            try:
                st = os.stat(full)
            except OSError:
                skipped.append((c["path"], "없음"))
                continue
            if st.st_size != c["size"] or int(st.st_mtime) != c["mtime"] or st.st_nlink != 1:
                skipped.append((c["path"], "상태 변경"))
                continue
            if os.path.islink(full) or protected(c["path"]):
                skipped.append((c["path"], "경로 재검증 실패"))
                continue
            try:
                os.remove(full)
            except OSError as exc:
                skipped.append((c["path"], "삭제 실패 %s" % exc))
                continue
            nbytes += c["size"]
            done.append(c)
            f.write("%s\t%d\t%s\t%s\t%s\n" % (
                dt.datetime.now().isoformat(timespec="seconds"), c["size"],
                dt.datetime.fromtimestamp(c["mtime"]).isoformat(timespec="seconds"),
                c["path"], c["evidence"]))
    return done, skipped, nbytes, logp


def load_state(path):
    try:
        return json.load(open(path, encoding="utf-8"))
    except Exception:
        return {}


def save_state(path, state):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--roots", nargs="*", default=None)
    ap.add_argument("--roots-from", default=None)
    ap.add_argument("--hours", type=float, default=48.0)
    ap.add_argument("--min-mib", type=float, default=1.0)
    ap.add_argument("--max-mib", type=float, default=0.0)
    ap.add_argument("--max-files", type=int, default=200)
    ap.add_argument("--max-gib", type=float, default=4.0)
    ap.add_argument("--budget-s", type=float, default=60.0)
    ap.add_argument("--pass-interval-h", type=float, default=20.0)
    ap.add_argument("--root-idle-days", type=float, default=2.0,
                    help="파일이 있는 폴더가 이 기간 안에 바뀌었으면(파일 추가·삭제) 건너뛴다")
    ap.add_argument("--no-pass-gate", action="store_true")
    ap.add_argument("--shallow-units", action="store_true",
                    help="각 유닛의 바로 아래 파일만 본다(하위 폴더로 내려가지 않음)")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--confirm", action="store_true")
    ap.add_argument("--apply-pending", action="store_true",
                    help="scan 단계가 state 에 남긴 후보를 재검증 후 삭제(런에서 실행)")
    ap.add_argument("--json", default=None)
    ap.add_argument("--list-tsv", default=None)
    ap.add_argument("--log-dir", default=os.path.join(ACTION_STATE, "cache_autoclean"))
    ap.add_argument("--state", default=os.path.join(ACTION_STATE, "cache_autoclean.json"))
    ap.add_argument("--corpus-cache", default=os.path.join(ACTION_STATE, "cache_autoclean_corpus.txt"))
    ap.add_argument("--rebuild-corpus", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)

    if a.selftest:
        return selftest()

    t0 = time.time()
    do_delete = a.apply and a.confirm
    state = load_state(a.state)
    pass_info = state.get("pass") or {}
    now = dt.datetime.now(dt.timezone.utc)

    # ── 런에서 부르는 삭제 단계: scan 이 남긴 후보를 재검증하고 지운다 ──
    if a.apply_pending:
        pend = state.get("pending") or {}
        cands = pend.get("candidates") or []
        result = {"at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                  "mode": "apply-pending", "from": pend.get("at"),
                  "candidates": len(cands),
                  "candidate_gib": round(sum(c["size"] for c in cands) / (1 << 30), 3)}
        done, skipped, nbytes, logp = apply_delete(cands, a, a.log_dir)
        result.update({"deleted": len(done), "deleted_bytes": nbytes,
                       "deleted_gib": round(nbytes / (1 << 30), 3),
                       "log": logp, "skipped": len(skipped),
                       "deleted_examples": [d["path"] for d in done[:10]]})
        if skipped:
            result["skipped_examples"] = skipped[:10]
        state["pending"] = {"at": None, "candidates": [], "cleared_at": result["at"],
                            "deleted": len(done), "deleted_bytes": nbytes}
        state["totals"] = state.get("totals") or {"deleted": 0, "deleted_bytes": 0}
        state["totals"]["deleted"] += len(done)
        state["totals"]["deleted_bytes"] += nbytes
        result["elapsed_s"] = round(time.time() - t0, 1)
        state["last_apply"] = result
        try:
            save_state(a.state, state)
        except Exception as exc:
            sys.stderr.write("state write failed: %s\n" % exc)
        if a.json:
            json.dump({"result": result}, open(a.json, "w", encoding="utf-8"),
                      ensure_ascii=False, indent=1)
        if not a.quiet:
            print("cache_autoclean apply-pending: 삭제 %d개 / %.3f GiB (후보 %d, 건너뜀 %d) %s" % (
                len(done), result["deleted_gib"], len(cands), len(skipped), logp))
        return 0 if done else 1

    due = a.no_pass_gate
    if not due:
        try:
            completed = dt.datetime.fromisoformat(pass_info["completed_at"])
            due = (now - completed).total_seconds() >= a.pass_interval_h * 3600
        except Exception:
            due = True

    result = {"at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
              "mode": "apply" if do_delete else "dry-run",
              "pass_due": bool(due), "hours": a.hours}

    if not due:
        result.update({"skipped_reason": "pass_not_due", "candidates": 0, "deleted": 0,
                       "elapsed_s": round(time.time() - t0, 1)})
        state["last_run"] = result
        try:
            save_state(a.state, state)
        except Exception:
            pass
        if a.json:
            json.dump({"result": result}, open(a.json, "w", encoding="utf-8"),
                      ensure_ascii=False, indent=1)
        if not a.quiet:
            print("cache_autoclean: 패스 대기(다음 %sh 후) — 할 일 없음" % a.pass_interval_h)
        return 1

    try:
        units = unit_list(a)
        if a.shallow_units:
            units = [(u, True) for u, _ in units]
        if a.no_pass_gate or not pass_info.get("started_at") or pass_info.get("completed_at"):
            pass_info = {"started_at": now.isoformat(timespec="seconds"), "done_units": [],
                         "completed_at": None}
            a.rebuild_corpus = True  # 패스 시작 때 라이브 참조 목록을 새로 만든다
        else:
            try:
                started = dt.datetime.fromisoformat(pass_info["started_at"])
                if (now - started).total_seconds() > 7 * 86400:  # 7일 넘긴 패스는 다시 시작
                    pass_info = {"started_at": now.isoformat(timespec="seconds"),
                                 "done_units": [], "completed_at": None}
                    a.rebuild_corpus = True
            except Exception:
                pass
        state["pass"] = pass_info
        cleaner = Cleaner(a)
        deadline = time.time() + a.budget_s if a.budget_s and a.budget_s > 0 else 0
        dels, refs, done, budget_hit = scan_units(cleaner, units, pass_info.get("done_units"),
                                                  units, deadline)
    except Exception as exc:
        sys.stderr.write("cache_autoclean failed: %s\n" % exc)
        result["error"] = str(exc)
        result["elapsed_s"] = round(time.time() - t0, 1)
        state["last_run"] = result
        try:
            save_state(a.state, state)
        except Exception:
            pass
        return 2

    pass_info["done_units"] = done
    pass_info["units_total"] = len(units)
    complete = len(done) >= len(units)
    if complete:
        pass_info["completed_at"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

    result.update({"units": len(units), "units_done": len(done), "pass_complete": complete,
                   "candidates": len(dels), "deleted": 0, "refused": len(refs),
                   "candidate_bytes": sum(d["size"] for d in dels),
                   "candidate_gib": round(sum(d["size"] for d in dels) / (1 << 30), 3)})

    if do_delete and dels:
        done_del, skipped, nbytes, logp = apply_delete(dels, a, a.log_dir)
        result.update({"deleted": len(done_del), "deleted_gib": round(nbytes / (1 << 30), 3),
                       "deleted_bytes": nbytes, "log": logp, "skipped": len(skipped),
                       "deleted_examples": [d["path"] for d in done_del[:10]]})
        if skipped:
            result["skipped_examples"] = skipped[:10]
    elif dels:
        # 검사(스캔) 단계: 삭제 목록을 state 에 **누적**하고, 패스가 끝나거나 충분히 모이면 행이 열린다.
        prev = (state.get("pending") or {}).get("candidates") or []
        merged, seen = [], set()
        for c in prev + dels:
            if c.get("path") in seen:
                continue
            if not os.path.exists(os.path.join(WS, c["path"])):
                continue
            seen.add(c["path"])
            merged.append(c)
            if len(merged) >= a.max_files:
                break
        state["pending"] = {"at": result["at"], "candidates": merged,
                            "found": len(dels), "bytes": sum(c["size"] for c in merged)}
        result["pending_written"] = len(merged)

    state["totals"] = state.get("totals") or {"deleted": 0, "deleted_bytes": 0}
    if result.get("deleted"):
        state["totals"]["deleted"] += result["deleted"]
        state["totals"]["deleted_bytes"] += result["deleted_bytes"]
    state["pass"] = pass_info
    result["elapsed_s"] = round(time.time() - t0, 1)
    state["last_run"] = result
    try:
        save_state(a.state, state)
    except Exception as exc:
        sys.stderr.write("state write failed: %s\n" % exc)

    if a.list_tsv:
        with open(a.list_tsv, "w", encoding="utf-8") as f:
            f.write("size\tpath\tevidence\n")
            for d in dels:
                f.write("%d\t%s\t%s\n" % (d["size"], d["path"], d["evidence"]))
    if a.json:
        json.dump({"result": result, "candidates": dels, "refused": refs[:400]},
                  open(a.json, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    if not a.quiet:
        print("cache_autoclean %s: 유닛 %d/%d, 후보 %d개 / %.3f GiB, 거부 %d, %.1fs%s" % (
            result["mode"], len(done), len(units), len(dels), result["candidate_gib"],
            len(refs), result["elapsed_s"], " (예산 도달)" if budget_hit else ""))
        if do_delete:
            print("  삭제 %d개 / %.3f GiB %s" % (result["deleted"], result.get("deleted_gib", 0),
                                               result.get("log", "")))
    return 0 if dels else 1


# ── 합성 안전장치 시험 ────────────────────────────────────────────────
def selftest():
    root = tempfile.mkdtemp(prefix="cc_selftest_", dir="/tmp")
    global WS, PROTECT
    old_ws, old_protect = WS, PROTECT
    try:
        ws = os.path.join(root, "ws")
        os.makedirs(os.path.join(ws, "scheduled-actions", "x"))
        run = os.path.join(ws, "research", ".pX")
        os.makedirs(run)
        with open(os.path.join(run, "build.py"), "w", encoding="utf-8") as f:
            f.write("import numpy as np\nfor tag in ('a','b'):\n"
                    "    np.savez_compressed(f'feat_{tag}.npz', x=1)\n"
                    "np.save('arr.npy', 1)\nimport joblib\njoblib.dump({}, 'panel.pkl')\n")
        old = time.time() - 72 * 3600

        def mk(name, mtime, data=b"x" * 2048):
            p = os.path.join(run, name)
            with open(p, "wb") as fh:
                fh.write(data)
            t = time.time() - mtime
            os.utime(p, (t, t))
            return p

        mk("feat_a.npz", 72 * 3600)
        mk("feat_b.npz", 72 * 3600)
        mk("arr.npy", 72 * 3600)
        mk("panel.pkl", 72 * 3600)
        mk("mystery.pkl", 72 * 3600)          # 생성 스크립트에 없음 → 보존
        mk("feat_new.npz", 60)                 # 최근 수정 → 보존
        # 라이브 참조 파일(별도 run root)
        live_dir = os.path.join(ws, "research", ".pY")
        os.makedirs(live_dir)
        lp = os.path.join(live_dir, "feat_live.npz")
        with open(lp, "wb") as fh:
            fh.write(b"w" * 2048)
        os.utime(lp, (old, old))
        # 하드링크
        hard = mk("feat_hard.npz", 72 * 3600)
        os.link(hard, os.path.join(run, "feat_hard_link.npz"))
        # 보호 구역
        pro = os.path.join(ws, "research", ".p119")
        os.makedirs(pro)
        pp = os.path.join(pro, "feat_KR.npz")
        with open(pp, "wb") as fh:
            fh.write(b"y" * 2048)
        os.utime(pp, (old, old))
        # DB 사본(원본 있음 / 없음)
        dbd = os.path.join(ws, "tmp")
        os.makedirs(dbd)
        for nm in ("live.db", "live_bak.db", "orphan_bak.db"):
            p = os.path.join(dbd, nm)
            with open(p, "wb") as fh:
                fh.write(b"z" * 4096)
            os.utime(p, (old, old))
        # scheduled-actions 러너가 research/.pY를 읽음
        with open(os.path.join(ws, "scheduled-actions", "x", "run.py"), "w", encoding="utf-8") as f:
            f.write("import numpy as np\nnp.load('research/.pY/feat_live.npz')\n")

        WS = ws
        PROTECT = ["research/.p119/", "scheduled-actions/"]
        a = argparse.Namespace(roots=None, roots_from=None, hours=48.0, min_mib=0.0,
                               max_mib=0.0, max_files=200, max_gib=4.0, budget_s=0.0,
                               pass_interval_h=20.0, root_idle_days=0.0, no_pass_gate=True, apply=True,
                               confirm=True, apply_pending=False, shallow_units=False,
                               json=None, list_tsv=None, log_dir=os.path.join(root, "logs"),
                               state=os.path.join(root, "state.json"),
                               corpus_cache=os.path.join(root, "corpus.txt"),
                               rebuild_corpus=True, quiet=True)
        cleaner = Cleaner(a)
        units = [("research/.pX", False), ("research/.pY", False), ("tmp", False)]
        db_sizes = collect_db_sizes(units)
        dels, refs, done, _ = scan_units(cleaner, units, {}, units, 0)
        got = sorted(d["path"] for d in dels)
        expect = sorted(["research/.pX/feat_a.npz", "research/.pX/feat_b.npz",
                         "research/.pX/arr.npy", "research/.pX/panel.pkl", "tmp/live_bak.db"])
        print("삭제 후보:", got)
        refuse_map = {r[0]: r[1] for r in refs}
        checks = [
            ("생성 확인된 캐시 4종만 삭제", got == expect),
            ("미확인 pkl 보존", "research/.pX/mystery.pkl" not in got),
            ("최근 수정 보존", "research/.pX/feat_new.npz" not in got),
            ("라이브 참조 보존", "research/.pY/feat_live.npz" not in got and
             "라이브 참조" in refuse_map.get("research/.pY/feat_live.npz", "")),
            ("하드링크 보존", "research/.pX/feat_hard.npz" not in got
             and "하드링크" in refuse_map.get("research/.pX/feat_hard.npz", "")),
            ("보호구역 보존", "research/.p119/feat_KR.npz" not in got),
            ("중복 DB 사본만 삭제", "tmp/live_bak.db" in got and "tmp/orphan_bak.db" not in got
             and "tmp/live.db" not in got),
        ]
        ok = True
        for name, cond in checks:
            print(("  PASS " if cond else "  FAIL ") + name)
            ok = ok and cond
        done_del, skipped, nb, logp = apply_delete(dels, a, a.log_dir)
        print("실제 삭제 %d개 (로그 %s)" % (len(done_del), logp))
        for p in ["research/.pX/feat_a.npz", "tmp/live_bak.db"]:
            alive = os.path.exists(os.path.join(ws, p))
            print(("  PASS " if not alive else "  FAIL ") + "삭제 확인 " + p)
            ok = ok and not alive
        for p in ["research/.pX/mystery.pkl", "research/.p119/feat_KR.npz", "tmp/live.db"]:
            alive = os.path.exists(os.path.join(ws, p))
            print(("  PASS " if alive else "  FAIL ") + "보존 확인 " + p)
            ok = ok and alive
        return 0 if ok else 3
    finally:
        WS, PROTECT = old_ws, old_protect
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
