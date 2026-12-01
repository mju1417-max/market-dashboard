# 함수 발췌(원문 그대로) — backup/research_universe.py.before

def save_universe(doc: dict, path: Path | None = None) -> Path:
    path = Path(path or (RES / "reports" / f"universe_{doc['market']}_{doc['n_requested']}_20261120.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)
    return path


def load_or_build(market: str, n: int = 150, path: Path | None = None,
                  cutoff_epoch: int | None = None) -> dict:
    """저장본이 있으면 재사용(같은 해시), 없으면 새로 만들어 저장한다."""
    path = Path(path or (RES / "reports" / f"universe_{market}_{n}_20261120.json"))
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
