#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/knowledge_split_patch.py — 지식 원장 파트 분할을 위한 **최소 코드 패치**(적용/되돌리기).

왜 패치가 필요한가
  분할 뒤 라이브 `research_panel` 에는 최근 날짜만 남는다. DEV 창은 **확장 창**이라 오래된 날도
  평가에 쓰이므로, 읽는 쪽이 라이브+파트를 하나로 봐야 한다. `research/knowledge_parts.py` 의
  `install_panel_shadow()` 는 **`research_panel` 과 같은 이름의 TEMP VIEW** 로 main 테이블을 가려서
  기존 SELECT 문을 **한 줄도 고치지 않고** 전체 이력을 읽게 한다(SQLite 이름 해석은 temp 를 먼저 본다).
  그 대신 **쓰기만 `main.research_panel` 로 명시**해야 한다 — 뷰에 대한 INSERT/DELETE 는 즉시 오류다.

바뀌는 곳(총 5곳 · 전부 주석 포함 최소 수정)
  auto_researcher.py
    ① `PANEL_SRC = "main.research_panel"` 상수 추가(패치 표식)
    ② `INSERT_PANEL` 이 `PANEL_SRC` 로 쓰게
    ③ `repanel()` 의 `delete from research_panel` → `PANEL_SRC`
    ④ `repanel()` 이 파트 경계 아래로 되감지 않게(floor 하한)
    ⑤ `connect()` 끝에 `install_panel_shadow()` 호출
  generation_rotation.py
    ⑥ `connect()` 끝에 `install_panel_shadow()` 호출

명령
  status    패치 적용 여부·백업 목록
  apply     백업 → 패치 → 문법 검사 → import 검사 (실패 시 자동 되돌림)
  revert    최근 백업으로 복원
  test      패치본이 `research_panel` 을 합성뷰로 읽는지 확인(사본 state 필요)
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

WS = Path("/workspace")
RESEARCH = WS / "research"
AR = RESEARCH / "auto_researcher.py"
GR = RESEARCH / "generation_rotation.py"
MARK = "PANEL_SRC = "
BAK_TAG = ".bak_knowledge_split_"


def now_tag():
    return _dt.datetime.now().strftime("%Y%m%dT%H%M%S")


AR_EDITS = [
    # ① 상수
    ('import knowledge_ledger as KL          # noqa: E402  (영구 지식 원장 스키마 재사용)\n',
     'import knowledge_ledger as KL          # noqa: E402  (영구 지식 원장 스키마 재사용)\n'
     'import knowledge_parts as KP           # noqa: E402  (2026-12-13 지식 원장 패널 파트 분할)\n'
     '\n'
     '# 2026-12-13 지식 원장 패널 분할(500MiB 언더 연속 보관). 파트가 있으면 connect() 가\n'
     '# `research_panel` 이름의 TEMP VIEW 로 라이브+파트를 합친다 → 기존 SELECT 는 무수정으로 전체\n'
     '# 이력을 읽는다. 쓰기는 반드시 아래 PANEL_SRC(=라이브 테이블)로 한다(뷰 쓰기는 즉시 오류).\n'
     'PANEL_SRC = "main.research_panel"\n'),
    # ② INSERT_PANEL
    ('INSERT_PANEL = ("insert or ignore into research_panel(market,symbol,bar_ts,day,day_i,tod,price,"\n',
     'INSERT_PANEL = ("insert or ignore into " + PANEL_SRC\n'
     '                + "(market,symbol,bar_ts,day,day_i,tod,price,"\n'),
    # ③ repanel delete
    ('    n_del = c.execute("delete from research_panel where market=?", (code,)).rowcount\n',
     '    n_del = c.execute("delete from " + PANEL_SRC + " where market=?", (code,)).rowcount\n'),
    # ④ repanel floor — 파트에 있는 날을 라이브로 다시 적재하면 라이브가 다시 커지고 중복이 생긴다
    ('        lo = day_start_ts(code, int(first)) - 60\n        first_day = int(first)\n',
     '        _floor = None\n'
     '        try:\n'
     '            _floor = KP.split_floor_day_i(KP.state_dir_of_conn(c) or Path("."))\n'
     '        except Exception:\n'
     '            _floor = None\n'
     '        if _floor is not None and int(first) <= int(_floor):\n'
     '            # 2026-12-13 분할 패치: 파트에 있는 날(day_i<=floor)은 라이브로 다시 적재하지 않는다.\n'
     '            #   (파트는 그 세대의 원자료로 보존되고, 읽기는 research_panel 뷰가 합친다)\n'
     '            log(f"    재패널 하한: day_i {first} → {int(_floor) + 1} (파트 보존 구간)")\n'
     '            first = int(_floor) + 1\n'
     '        lo = day_start_ts(code, int(first)) - 60\n'
     '        first_day = int(first)\n'),
    # ⑤ connect() — ensure_schema 뒤에 shadow 설치
    ('    if init:\n        ensure_schema(c)\n    return c\n',
     '    if init:\n        ensure_schema(c)\n'
     '    # 2026-12-13: 파트가 있으면 `research_panel` 이름을 라이브+파트 합성뷰로 덮는다.\n'
     '    #   파트가 없으면 no-op(동작 무변경). 파트가 있는데 실패하면 조용히 넘기지 않는다.\n'
     '    KP.install_panel_shadow(c, KP.state_dir_of_conn(c))\n'
     '    return c\n'),
]

GR_EDITS = [
    ('    c.execute("PRAGMA synchronous=NORMAL")\n    c.executescript(SCHEMA)\n    c.commit()\n'
     '    _ensure_busy_cols(c)\n    _ensure_recollection_cols(c)\n    return c\n',
     '    c.execute("PRAGMA synchronous=NORMAL")\n    c.executescript(SCHEMA)\n    c.commit()\n'
     '    _ensure_busy_cols(c)\n    _ensure_recollection_cols(c)\n'
     '    # 2026-12-13 지식 원장 패널 분할: 파트가 있으면 `research_panel` 이름을\n'
     '    #   라이브+파트 합성뷰로 덮는다(읽기 문장 무수정 · 전체 이력). 파트가 없으면 no-op.\n'
     '    try:\n'
     '        import knowledge_parts as _kp\n'
     '        _kp.install_panel_shadow(c, _kp.state_dir_of_conn(c))\n'
     '    except ImportError:\n'
     '        pass\n'
     '    return c\n'),
]


def _apply_edits(text: str, edits, fname: str) -> str:
    for old, new in edits:
        n = text.count(old)
        if n != 1:
            raise SystemExit("패치 실패(%s): 대상 문장이 %d회 발견됨 — 원본이 바뀌었다:\n%r"
                             % (fname, n, old[:120]))
        text = text.replace(old, new, 1)
    return text


def status():
    out = {}
    for f in (AR, GR):
        p = Path(f)
        out[p.name] = dict(patched=(MARK in p.read_text(encoding="utf-8", errors="ignore")
                                    if p.name == "auto_researcher.py" else
                                    "install_panel_shadow" in p.read_text(encoding="utf-8",
                                                                         errors="ignore")),
                           backups=sorted(x.name for x in p.parent.glob(p.name + BAK_TAG + "*")))
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def apply():
    tag = now_tag()
    made = []
    try:
        for f, edits in ((AR, AR_EDITS), (GR, GR_EDITS)):
            src = Path(f).read_text(encoding="utf-8")
            bak = Path(str(f) + BAK_TAG + tag)
            shutil.copy2(f, bak)
            made.append((Path(f), bak))
            new = _apply_edits(src, edits, Path(f).name)
            Path(f).write_text(new, encoding="utf-8")
            compile(new, str(f), "exec")            # 문법 검사
        # import 검사(패치는 import 시점 상수만 건드린다)
        r = subprocess.run([sys.executable, "-c", "import sys; sys.path.insert(0,'%s');"
                            "import auto_researcher, generation_rotation;"
                            "print('PANEL_SRC', auto_researcher.PANEL_SRC)" % RESEARCH],
                           capture_output=True, text=True, timeout=120)
        if r.returncode != 0:
            raise SystemExit("import 검사 실패:\n" + r.stderr[-2000:])
        print(json.dumps(dict(ok=True, tag=tag, check=r.stdout.strip().splitlines()[-1:],
                              backups=[str(b) for _f, b in made]), ensure_ascii=False, indent=1))
        return 0
    except BaseException as exc:
        for f, bak in made:
            shutil.copy2(bak, f)
            print("되돌림:", f, file=sys.stderr)
        if isinstance(exc, SystemExit):
            raise
        raise SystemExit("패치 실패·되돌림: %s: %s" % (type(exc).__name__, exc))


def revert(tag=None):
    n = 0
    for f in (AR, GR):
        baks = sorted(Path(f).parent.glob(Path(f).name + BAK_TAG + "*"))
        if not baks:
            print("백업 없음:", f)
            continue
        bak = baks[-1] if not tag else Path(str(f) + BAK_TAG + tag)
        if not bak.exists():
            print("백업 없음:", bak)
            continue
        shutil.copy2(bak, f)
        compile(Path(f).read_text(encoding="utf-8"), str(f), "exec")
        n += 1
        print("복원:", f, "<-", bak.name)
    return 0 if n else 1


def main(argv=None):
    ap = argparse.ArgumentParser(description="지식 원장 파트 분할 코드 패치")
    ap.add_argument("cmd", choices=["status", "apply", "revert"])
    ap.add_argument("--tag", default=None)
    a = ap.parse_args(argv)
    if a.cmd == "status":
        status()
        return 0
    if a.cmd == "apply":
        return apply()
    return revert(a.tag)


if __name__ == "__main__":
    sys.exit(main())
