#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p49_track_a.py — 49차 트랙A 독립검증 진입점.

실제 검증·측정·체인은 `research/p49_pk_and_digest_verify.py` 가 수행하고,
이 파일은 계획서에 적힌 이름(`verify_p49_track_a.py`)으로 같은 검증을 부를 수 있게 하는 얇은 래퍼다.

  python3 research/verify_p49_track_a.py            # 계획된 3종 검증 + 보고서/텔레그램(--stage all)
  python3 research/verify_p49_track_a.py --stage digest-dryrun
  python3 research/verify_p49_track_a.py --stage pack     # 이미 저장된 실측 JSON 으로 재조립
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path("<WORKSPACE>/research")))
import p49_pk_and_digest_verify as impl  # noqa: E402


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    stage = None
    for i, a in enumerate(argv):
        if a == "--stage" and i + 1 < len(argv):
            stage = argv[i + 1]
    if stage is None:
        argv = ["--stage", "all"] + argv
    return impl.main(argv)


if __name__ == "__main__":
    sys.exit(main())
