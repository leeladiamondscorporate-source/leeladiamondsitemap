"""Tell IndexNow engines (Bing, Yandex, Seznam, Naver; Bing feeds ChatGPT search) about new sitemap URLs.

Reads every <loc> from the built sitemaps, compares with the list submitted last time (--previous, may
not exist on the first run) and submits only the new URLs, grouped by the path prefix whose worker serves
the key file (IndexNow only accepts URLs under the key file's folder). Writes the full current list to
--current for the next run. Never fails the workflow: IndexNow is a speed-up, not a requirement.

Key files (served by the Cloudflare workers):
  /diamonds/<key>.txt                   leela-landing
  /pages/lab-grown-diamonds/<key>.txt   seo-lab
  /pages/natural-diamonds/<key>.txt     seo-natural
"""
import argparse
import glob
import json
import os
import re
import time
import urllib.error
import urllib.request

HOST = "www.leeladiamond.com"
KEY = "aca968bf76301ea52171def68e8f0fbe"
PREFIXES = ["/diamonds/", "/pages/lab-grown-diamonds/", "/pages/natural-diamonds/"]
ENDPOINT = "https://api.indexnow.org/indexnow"
BATCH = 10000  # IndexNow maximum per request


def sitemap_urls(outdir):
    urls = []
    for path in sorted(glob.glob(os.path.join(outdir, "*.xml"))):
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        if "<sitemapindex" in text:
            continue
        urls += re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", text)
    return list(dict.fromkeys(urls))


def prefix_of(url):
    path = url.split(HOST, 1)[-1]
    return next((p for p in PREFIXES if path.startswith(p)), None)


def submit(prefix, urls):
    body = json.dumps({
        "host": HOST,
        "key": KEY,
        "keyLocation": f"https://{HOST}{prefix}{KEY}.txt",
        "urlList": urls,
    }).encode()
    request = urllib.request.Request(ENDPOINT, data=body, headers={"Content-Type": "application/json; charset=utf-8"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return f"{error.code} {error.read()[:200]!r}"
    except Exception as error:  # network trouble must not fail the sitemap build
        return f"error {error}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--previous", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--max", type=int, default=110000, help="most URLs submitted per run")
    args = parser.parse_args()

    current = sitemap_urls(args.outdir)
    previous = set()
    if os.path.exists(args.previous):
        with open(args.previous, encoding="utf-8") as handle:
            previous = {line.strip() for line in handle if line.strip()}
    fresh = [url for url in current if url not in previous][: args.max]
    print(f"IndexNow: {len(current)} sitemap URLs, {len(previous)} submitted before, {len(fresh)} new")

    groups = {}
    for url in fresh:
        prefix = prefix_of(url)
        if prefix:
            groups.setdefault(prefix, []).append(url)
    submitted = set()
    for prefix, urls in groups.items():
        for start in range(0, len(urls), BATCH):
            chunk = urls[start : start + BATCH]
            status = submit(prefix, chunk)
            print(f"  {prefix} {start}+{len(chunk)} -> {status}")
            if status in (200, 202):
                submitted.update(chunk)
            time.sleep(2)

    # Only URLs IndexNow accepted count as submitted; failed ones are retried on the next run.
    keep = [url for url in current if url in previous or url in submitted]
    with open(args.current, "w", encoding="utf-8") as handle:
        handle.write("\n".join(keep) + "\n")
    print(f"IndexNow: accepted {len(submitted)}, list for next run {len(keep)}")


if __name__ == "__main__":
    main()
