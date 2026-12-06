#!/usr/bin/env python3
"""수집 산출물 발행기 — 일별 tar.gz 을 GitHub Release 에 올리고, 상태 파일을 `data-backup` 브랜치에 남긴다.

왜 릴리스인가
  분봉 데이터를 git 히스토리에 쌓으면 저장소가 하루 수 MB 씩 불어나 clone 이 느려진다.
  릴리스 자산은 공개 저장소에서 무료이고, `gh release download` 로 하루치를 통째로 받아
  `scripts/import_backup.py` 로 SQLite 에 병합할 수 있다.

남기는 것
  · Release `backup-YYYY-MM-DD` : `<market>.tar.gz` (upbit / kr / us)
  · 브랜치 `data-backup` 의 `status/latest.json`(마지막 회차) · `status/days.json`(최근 보관 목록)
  · 오래된 릴리스는 --keep-days 보다 지나면 지운다(기본 60일).

사용
  python3 scripts/backup_publish.py --date 2026-12-05 --out out --summary summary.json \
      --repo mju1417-max/market-dashboard
"""
import argparse
import base64
import json
import os
import sys
import tarfile
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

API = "https://api.github.com"
UPLOADS = "https://uploads.github.com"


def token():
    for key in ("GH_TOKEN", "GITHUB_TOKEN", "GH_PAT"):
        if os.environ.get(key):
            return os.environ[key]
    raise SystemExit("GH_TOKEN/GITHUB_TOKEN 이 없습니다.")


def api(method, path, payload=None, token_str=None, base=API, raw=None, content_type="application/json"):
    url = path if path.startswith("http") else base + path
    data = None
    headers = {"Authorization": f"Bearer {token_str or token()}",
               "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28",
               "User-Agent": "mju-backup-publish/1.0"}
    if raw is not None:
        data = raw
        headers["Content-Type"] = content_type
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            body = resp.read()
            return resp.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        if exc.code == 404:
            return 404, {}
        raise SystemExit(f"GitHub API {method} {path} -> {exc.code}: {body[:400]}")


def make_tarballs(out_root, dist, date_str):
    assets = []
    for market in ("upbit", "kr", "us"):
        src = out_root / market
        if not src.exists():
            continue
        files = sorted(src.rglob("bars.csv.gz"))
        if not files:
            continue
        dist.mkdir(parents=True, exist_ok=True)
        target = dist / f"{market}.tar.gz"
        with tarfile.open(target, "w:gz", compresslevel=9) as tar:
            for f in files:
                tar.add(f, arcname=str(f.relative_to(out_root)))
        assets.append({"market": market, "path": str(target), "bytes": target.stat().st_size,
                       "files": [str(f.relative_to(out_root)) for f in files]})
    return assets


def ensure_release(repo, tag, date_str, summary, assets):
    status, rel = api("GET", f"/repos/{repo}/releases/tags/{tag}")
    body = (f"3시장 1분봉 백업 — {date_str}\n\n"
            f"- 수집 회차: {summary.get('generated_at')}\n"
            f"- 모드: {summary.get('mode')}\n"
            f"- 행 수: {summary.get('total_rows')}\n"
            f"- 병합: `python3 scripts/import_backup.py --market <upbit|kr|us> --date {date_str} "
            f"--src <받은 tar.gz 또는 폴더>`\n")
    if status == 404:
        _, rel = api("POST", f"/repos/{repo}/releases",
                     {"tag_name": tag, "name": f"backup {date_str}", "body": body,
                      "target_commitish": "main", "draft": False, "prerelease": False})
    uploaded = []
    existing = {a["name"]: a["id"] for a in rel.get("assets", [])}
    for asset in assets:
        name = Path(asset["path"]).name
        if name in existing:
            api("DELETE", f"/repos/{repo}/releases/assets/{existing[name]}")
        content = Path(asset["path"]).read_bytes()
        _, res = api("POST",
                     f"{UPLOADS}/repos/{repo}/releases/{rel['id']}/assets?name={name}",
                     raw=content, content_type="application/gzip")
        uploaded.append({"name": name, "bytes": asset["bytes"], "url": res.get("browser_download_url")})
    return rel, uploaded


def prune(repo, keep_days):
    today = datetime.now(timezone.utc).date()
    cutoff = today - timedelta(days=keep_days)
    removed = []
    page = 1
    while True:
        _, rels = api("GET", f"/repos/{repo}/releases?per_page=100&page={page}")
        if not rels:
            break
        for rel in rels:
            tag = rel.get("tag_name", "")
            if not tag.startswith("backup-"):
                continue
            try:
                released = datetime.strptime(tag.replace("backup-", ""), "%Y-%m-%d").date()
            except ValueError:
                continue
            if released < cutoff:
                api("DELETE", f"/repos/{repo}/releases/{rel['id']}")
                try:
                    api("DELETE", f"/repos/{repo}/git/refs/tags/{tag}")
                except SystemExit:
                    pass
                removed.append(tag)
        page += 1
        if page > 20:
            break
    return removed


def put_file(repo, branch, path, obj, message):
    content = base64.b64encode((json.dumps(obj, ensure_ascii=False, indent=1) + "\n").encode()).decode()
    status, cur = api("GET", f"/repos/{repo}/contents/{path}?ref={branch}")
    payload = {"message": message, "content": content, "branch": branch}
    if status == 200 and cur.get("sha"):
        payload["sha"] = cur["sha"]
    api("PUT", f"/repos/{repo}/contents/{path}", payload)


def update_status(repo, branch, date_str, summary, assets, release_url, kept):
    # 브랜치가 없으면 main SHA 로 만든다(히스토리를 새로 파지 않는다).
    status, _ = api("GET", f"/repos/{repo}/git/ref/heads/{branch}")
    if status == 404:
        _, main_ref = api("GET", f"/repos/{repo}/git/ref/heads/main")
        api("POST", f"/repos/{repo}/git/refs",
            {"ref": f"refs/heads/{branch}", "sha": main_ref["object"]["sha"]})

    latest = {"updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "date": date_str, "release": release_url,
              "markets": {m: {"status": v.get("status"), "rows": v.get("rows"),
                              "symbols": v.get("symbols"), "errors": v.get("errors")}
                          for m, v in summary.get("markets", {}).items()},
              "assets": [{"market": a["market"], "bytes": a["bytes"]} for a in assets],
              "kept_days": kept}
    put_file(repo, branch, "status/latest.json", latest, f"status: {date_str}")

    status, days = api("GET", f"/repos/{repo}/contents/status/days.json?ref={branch}")
    if status == 200:
        try:
            days = json.loads(base64.b64decode(days["content"]).decode())
        except Exception:  # noqa: BLE001
            days = {}
    else:
        days = {}
    days = days if isinstance(days, dict) else {}
    days[date_str] = {"rows": summary.get("total_rows"), "release": release_url,
                      "assets": {a["market"]: a["bytes"] for a in assets}}
    days = dict(sorted(days.items())[-120:])
    put_file(repo, branch, "status/days.json", days, f"status: days index {date_str}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--out", default="out")
    ap.add_argument("--summary", default="summary.json")
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    ap.add_argument("--keep-days", type=int, default=60)
    ap.add_argument("--status-branch", default="data-backup")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    if not args.repo:
        raise SystemExit("--repo 또는 GITHUB_REPOSITORY 가 필요합니다.")

    summary = {}
    if Path(args.summary).exists():
        summary = json.loads(Path(args.summary).read_text(encoding="utf-8"))
    dist = Path("dist")
    assets = make_tarballs(Path(args.out), dist, args.date)
    result = {"date": args.date, "assets": [{"market": a["market"], "bytes": a["bytes"]} for a in assets]}
    if args.dry_run:
        print(json.dumps({**result, "dry_run": True}, ensure_ascii=False))
        return 0
    if not assets:
        print(json.dumps({**result, "skipped": "no assets"}, ensure_ascii=False))
        return 1

    rel, uploaded = ensure_release(args.repo, f"backup-{args.date}", args.date, summary, assets)
    removed = prune(args.repo, args.keep_days)
    try:
        update_status(args.repo, args.status_branch, args.date, summary, assets,
                      rel.get("html_url", ""), args.keep_days)
        status_ok = True
    except SystemExit as exc:
        print(f"[warn] status branch update failed: {exc}", file=sys.stderr)
        status_ok = False
    result.update({"release": rel.get("html_url"), "uploaded": uploaded,
                   "pruned": removed, "status_branch": status_ok})
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
