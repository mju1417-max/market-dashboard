#!/usr/bin/env python3
"""수집 산출물 발행기 — 날짜별 tar.gz 을 GitHub Release 로 올리고, 상태 파일을 `data-backup` 브랜치에 남긴다.

왜 릴리스인가
  분봉 데이터를 git 히스토리에 쌓으면 저장소가 하루 수 MB 씩 불어나 clone 이 느려진다.
  릴리스 자산은 공개 저장소에서 무료이고, `gh release download` 로 하루치를 통째로 받아
  `scripts/import_backup.py` 로 SQLite 에 병합할 수 있다.

왜 gh CLI 인가
  이 저장소의 쓰기 권한은 GitHub 연결(gh)에만 있다. 토큰을 꺼내 쓰지 않고 `gh` 를 그대로 부른다.
  러너에서는 `GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}` 환경변수로 같은 방식이 동작한다.

입력 배치
  A) out/<market>/<date>/bars.csv.gz      (하루치 수집: --mode day)
  B) out/<date>/<market>/<date>/bars.csv.gz  (여러 날 수집: --mode recent, --out out)

발행 규칙
  · --date 를 주면 그 날짜만, 비우면 out/ 아래 날짜를 전부 훑는다. 릴리스가 이미 있어도
    날짜 전체를 건너뛰지 않고 **없는 시장 자산만** 추가 업로드한다(--force 면 전부 교체).
  · 릴리스 `backup-YYYY-MM-DD` 의 자산: upbit.tar.gz / kr.tar.gz / us.tar.gz
  · --keep-days(기본 60) 보다 오래된 `backup-*` 릴리스는 지운다.
  · 마지막 상태를 `data-backup` 브랜치의 status/latest.json·status/days.json 에 남긴다.
"""
import argparse
import base64
import json
import re
import subprocess
import sys
import tarfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def gh(*args, input_json=None, check=True):
    p = subprocess.run(["gh", *args], capture_output=True, text=True,
                       input=json.dumps(input_json) if input_json is not None else None)
    if check and p.returncode != 0:
        raise SystemExit(f"gh {' '.join(args[:4])} -> {p.returncode}: {(p.stderr or p.stdout)[:400]}")
    return p


def gh_json(*args):
    p = gh(*args)
    return json.loads(p.stdout) if p.stdout.strip() else {}


def make_tarballs(root, dist, date_str):
    """root 아래 <market>/<date>/bars*.csv.gz 중 그 날짜만 묶는다."""
    assets = []
    for market in ("upbit", "kr", "us"):
        src = root / market
        if not src.exists():
            continue
        files = sorted(f for f in src.rglob("bars*.csv.gz") if f.parent.name == date_str)
        if not files:
            continue
        dist.mkdir(parents=True, exist_ok=True)
        target = dist / f"{market}.tar.gz"
        with tarfile.open(target, "w:gz", compresslevel=9) as tar:
            for f in files:
                tar.add(f, arcname=str(f.relative_to(root)))
        assets.append({"market": market, "path": str(target), "bytes": target.stat().st_size})
    return assets


def get_release(repo, tag):
    """릴리스 조회 — 없으면 None. (gh release view 의 사전 점검이 403 을 내는 경우가 있어 API 로 직접 본다)"""
    p = gh("api", f"repos/{repo}/releases/tags/{tag}", check=False)
    if p.returncode == 0 and p.stdout.strip():
        try:
            return json.loads(p.stdout)
        except Exception:  # noqa: BLE001
            return None
    return None


def create_release(repo, tag, name, body):
    return gh_json("api", "--method", "POST", f"repos/{repo}/releases",
                   "-f", f"tag_name={tag}", "-f", f"name={name}", "-f", f"body={body}",
                   "-f", "target_commitish=main", "-F", "draft=false", "-F", "prerelease=false")


def upload_asset(repo, release_id, path, name, existing_assets):
    if name in existing_assets:
        gh("api", "--method", "DELETE",
           f"repos/{repo}/releases/assets/{existing_assets[name]}", check=False)
    return gh_json("api", "--method", "POST",
                   f"https://uploads.github.com/repos/{repo}/releases/{release_id}/assets?name={name}",
                   "-H", "Content-Type: application/gzip", "--input", path)


def publish_date(repo, date_str, root, summary, force=False):
    tag = f"backup-{date_str}"
    existing = get_release(repo, tag)

    assets = make_tarballs(root, Path("dist") / date_str, date_str)
    if not assets:
        result = {"date": date_str, "skipped": "no rows"}
        if existing:
            result["release"] = existing.get("html_url")
        return result

    # 릴리스가 이미 있어도 날짜 전체를 건너뛰지 않는다. 먼저 만들어진 릴리스(예: kr/us
    # recent 스캔)에 나중에 수집된 시장(예: upbit 하루치)이 붙지 못하는 결함 방지:
    # 이미 있는 시장 자산만 건너뛰고 누락 자산은 추가 업로드한다.
    present = {a["name"]: a["id"] for a in (existing or {}).get("assets", [])}
    present_sizes = {a["name"][: -len(".tar.gz")]: a.get("size")
                     for a in (existing or {}).get("assets", [])
                     if a.get("name", "").endswith(".tar.gz")}
    to_upload = [a for a in assets
                 if force or f"{a['market']}.tar.gz" not in present]
    already = [{"market": a["market"], "bytes": present_sizes.get(a["market"]),
                "already_present": True}
               for a in assets if a not in to_upload]
    if existing and not to_upload:
        return {"date": date_str, "skipped": "exists",
                "release": existing.get("html_url"), "assets": already}

    rows_for_date = 0
    for m in (summary.get("markets") or {}).values():
        for f in m.get("files", []):
            if f.get("date") == date_str:
                rows_for_date += f.get("rows", 0)
    body = (f"3시장 1분봉 백업 — {date_str}\n\n"
            f"- 수집 시각: {summary.get('generated_at')}\n"
            f"- 행 수: {rows_for_date}\n"
            f"- 병합: `python3 scripts/import_backup.py --market <upbit|kr|us> "
            f"--src <받은 tar.gz> --db <로컬 DB>`\n")

    rel = existing or create_release(repo, tag, f"backup {date_str}", body)
    uploaded = []
    for asset in to_upload:
        name = Path(asset["path"]).name
        res = upload_asset(repo, rel["id"], asset["path"], name, present)
        uploaded.append({"market": asset["market"], "bytes": asset["bytes"],
                         "url": res.get("browser_download_url")})
    return {"date": date_str, "release": rel.get("html_url") or f"https://github.com/{repo}/releases/tag/{tag}",
            "assets": uploaded + already}


def prune(repo, keep_days):
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=keep_days)
    removed = []
    p = gh("api", f"repos/{repo}/releases?per_page=100", check=False)
    if p.returncode != 0 or not p.stdout.strip():
        return removed
    for rel in json.loads(p.stdout or "[]"):
        tag = rel.get("tag_name", "")
        if not tag.startswith("backup-"):
            continue
        try:
            released = datetime.strptime(tag.replace("backup-", ""), "%Y-%m-%d").date()
        except ValueError:
            continue
        if released < cutoff:
            q = gh("api", "--method", "DELETE", f"repos/{repo}/releases/{rel['id']}", check=False)
            if q.returncode == 0:
                gh("api", "--method", "DELETE", f"repos/{repo}/git/refs/tags/{tag}", check=False)
                removed.append(tag)
    return removed


def put_file(repo, branch, path, obj, message):
    """data-backup 브랜치에 JSON 파일을 만든다/덮어쓴다."""
    content = base64.b64encode((json.dumps(obj, ensure_ascii=False, indent=1) + "\n").encode()).decode()
    fields = ["-f", f"message={message}", "-f", f"content={content}", "-f", f"branch={branch}"]
    p = gh("api", f"repos/{repo}/contents/{path}?ref={branch}", check=False)
    if p.returncode == 0 and p.stdout.strip():
        sha = json.loads(p.stdout).get("sha")
        if sha:
            fields += ["-f", f"sha={sha}"]
    gh("api", "--method", "PUT", f"repos/{repo}/contents/{path}", *fields)


def ensure_branch(repo, branch):
    p = gh("api", f"repos/{repo}/git/ref/heads/{branch}", check=False)
    if p.returncode == 0:
        return
    main_sha = gh_json("api", f"repos/{repo}/git/ref/heads/main")["object"]["sha"]
    gh("api", "--method", "POST", f"repos/{repo}/git/refs",
       "-f", f"ref=refs/heads/{branch}", "-f", f"sha={main_sha}")


def merge_days(days, published):
    """days.json 자산 기록 병합 — 이번 회차에 없는 시장의 기존 기록을 지우지 않는다.

    skip(자산 이미 존재)된 날짜를 빈 assets 로 덮어써 실제 자산과 어긋나던 결함 방지.
    """
    merged = dict(days) if isinstance(days, dict) else {}
    for item in published:
        if not item.get("release"):
            continue
        entry = merged.get(item["date"]) or {}
        assets = dict(entry.get("assets") or {})
        for a in item.get("assets", []):
            if a.get("bytes") is not None:
                assets[a["market"]] = a["bytes"]
        merged[item["date"]] = {"assets": assets, "release": item["release"]}
    return merged


def update_status(repo, branch, date_str, published, keep_days):
    ensure_branch(repo, branch)
    latest = {"updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "last_date": date_str, "kept_days": keep_days, "published": published}
    put_file(repo, branch, "status/latest.json", latest, f"status: {date_str}")

    p = gh("api", f"repos/{repo}/contents/status/days.json?ref={branch}", check=False)
    days = {}
    if p.returncode == 0 and p.stdout.strip():
        try:
            days = json.loads(base64.b64decode(json.loads(p.stdout)["content"]).decode())
        except Exception:  # noqa: BLE001
            days = {}
    if not isinstance(days, dict):
        days = {}
    days = merge_days(days, published)
    days = dict(sorted(days.items())[-120:])
    put_file(repo, branch, "status/days.json", days, f"status: days index {date_str}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="", help="YYYY-MM-DD (비우면 out/ 아래 날짜 전부)")
    ap.add_argument("--out", default="out")
    ap.add_argument("--summary", default="summary.json")
    ap.add_argument("--repo", default="")
    ap.add_argument("--keep-days", type=int, default=60)
    ap.add_argument("--status-branch", default="data-backup")
    ap.add_argument("--force", action="store_true", help="이미 있는 날짜도 다시 올린다")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    repo = args.repo or subprocess.run(["gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner"],
                                       capture_output=True, text=True).stdout.strip()
    if not repo and not args.dry_run:
        raise SystemExit("--repo 또는 GITHUB_REPOSITORY 가 필요합니다.")

    out = Path(args.out)
    if args.date:
        roots = [(args.date, out)]
    elif out.is_dir() and any(d.is_dir() and DATE_RE.match(d.name) for d in out.iterdir()):
        roots = [(d.name, d) for d in sorted(out.iterdir()) if d.is_dir() and DATE_RE.match(d.name)]
    else:
        dates = sorted({p.parent.name for p in out.rglob("bars*.csv.gz") if DATE_RE.match(p.parent.name)})
        roots = [(d, out) for d in dates]
    if not roots:
        print(json.dumps({"skipped": "no dates under out"}, ensure_ascii=False))
        return 1

    summary = {}
    for cand in (Path(args.summary), *sorted(Path(".").glob("summary*.json"))):
        if cand.exists():
            try:
                summary = json.loads(cand.read_text(encoding="utf-8"))
                break
            except Exception:  # noqa: BLE001
                continue

    if args.dry_run:
        plan = []
        for date_str, root in roots:
            assets = make_tarballs(root, Path("dist") / date_str, date_str)
            plan.append({"date": date_str, "assets": [(a["market"], a["bytes"]) for a in assets]})
        print(json.dumps({"dry_run": True, "repo": repo, "plan": plan}, ensure_ascii=False))
        return 0

    published, failed = [], []
    for date_str, root in roots:
        if not any((root / m).exists() for m in ("upbit", "kr", "us")):
            continue
        try:
            published.append(publish_date(repo, date_str, root, summary, args.force))
        except SystemExit as exc:
            failed.append({"date": date_str, "error": str(exc)[:300]})

    removed = prune(repo, args.keep_days)
    ok_dates = [p["date"] for p in published if p.get("release")]
    status_ok = True
    if ok_dates:
        try:
            update_status(repo, args.status_branch, max(ok_dates), published, args.keep_days)
        except SystemExit as exc:
            print(f"[warn] status branch update failed: {exc}", file=sys.stderr)
            status_ok = False

    print(json.dumps({"repo": repo, "published": published, "failed": failed,
                      "pruned": removed, "status_branch": status_ok}, ensure_ascii=False))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
