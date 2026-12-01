# 함수 발췌(원문 그대로) — ../research_universe.py

def save_universe(doc: dict, path: Path | None = None) -> Path:
    path = Path(path or (RES / "reports" / f"universe_{doc['market']}_{doc['n_requested']}_20261120.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    # 72차 P0-1: 임시파일 이름을 고정(`.tmp`)하면 같은 경로에 동시에 쓰는 writer(UP·KR rotate)가
    #   서로의 임시파일을 덮어써 반쪽 문서가 남을 수 있다. 프로세스별 고유 임시파일에 쓰고
    #   fsync 후 원자 교체한다. 저장 위치·문서 내용·선정 규칙은 그대로다.
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent),
                                    prefix="." + path.stem + ".", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()
    return path


def load_or_build(market: str, n: int = 150, path: Path | None = None,
                  cutoff_epoch: int | None = None, seed_from: Path | None = None) -> dict:
    """저장본이 있으면 재사용(같은 해시), 없으면 새로 만들어 저장한다.

    72차 P0-1: `seed_from` 은 **저장 위치만 옮길 때** 쓴다. 새 경로에 저장본이 없고 기존 캐시가
    이 함수의 재사용 규칙(같은 시장·컷오프 86400초 이내)을 그대로 만족하면 그 문서를 **내용 변경 없이**
    새 경로로 옮겨 담는다. 규칙을 못 만족하면(오래됨·손상) 옮기지 않고 정상 경로로 새로 만든다.
    """
    path = Path(path or (RES / "reports" / f"universe_{market}_{n}_20261120.json"))
    if seed_from is not None and not path.exists() and cutoff_epoch is None:
        try:
            seed = json.loads(Path(seed_from).read_text(encoding="utf-8"))
            cur = last_complete_cutoff(market)
            if (seed.get("market") == market and len(seed.get("symbols") or []) > 0
                    and abs(int(seed.get("cutoff_epoch") or 0) - int(cur)) < 86400):
                save_universe(seed, path)     # 같은 문서를 저장 위치만 옮긴다
        except Exception:
            pass
    if path.exists() and cutoff_epoch is None:
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
            if doc.get("market") == market and len(doc.get("symbols") or []) > 0:
                cur = last_complete_cutoff(market)
                # 컷오프 세션이 그대로면 고정 유니버스를 재사용한다(연구 중 유니버스 교체 금지).
                if abs(int(doc.get("cutoff_epoch") or 0) - int(cur)) < 86400:
                    return doc
        except Exception:
            pass
    doc = build_universe(market, n=n, cutoff_epoch=cutoff_epoch)
    save_universe(doc, path)
    return doc
