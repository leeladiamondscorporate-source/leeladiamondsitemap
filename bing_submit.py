"""Submit priority sitemap URLs through the Bing Webmaster URL Submission API (needs BING_API_KEY).

IndexNow already tells Bing about every new URL; this adds Bing's own quota-based submission, which shows
in Bing Webmaster Tools' URL Submission report. Quota: 2,000/day, 34,000/month (Dec 2026), so each run
uses at most --per-day URLs (default 1,000, about the monthly quota spread over the month):
  1. the /diamonds price guides, re-sent when last sent 7+ days ago (prices change daily),
  2. stone pages never sent to Bing before.
History (url<TAB>YYYY-MM-DD) is read from --previous and written to --current. Never fails the build.
"""
import argparse
import datetime
import json
import os
import re
import glob
import urllib.parse
import urllib.request

SITE = "https://leeladiamond.com/"  # the site as verified in Bing Webmaster Tools
API = "https://ssl.bing.com/webmaster/api.svc/json/"
BATCH = 500  # SubmitUrlbatch maximum
RESEND_GUIDES_DAYS = 7


def sitemap_urls(outdir):
    urls = []
    for path in sorted(glob.glob(os.path.join(outdir, "*.xml"))):
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        if "<sitemapindex" not in text:
            urls += re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", text)
    return list(dict.fromkeys(urls))


def call(key, method, body=None):
    url = f"{API}{method}?apikey={key}"
    if body is None:
        url += "&siteUrl=" + urllib.parse.quote(SITE, safe="")
        request = urllib.request.Request(url)
    else:
        request = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json; charset=utf-8"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read() or b"{}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--previous", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--per-day", type=int, default=1000)
    args = parser.parse_args()

    key = os.environ.get("BING_API_KEY", "").strip()
    if not key:
        print("Bing API: BING_API_KEY not set, skipped")
        return

    today = datetime.date.today()
    history = {}
    if os.path.exists(args.previous):
        with open(args.previous, encoding="utf-8") as handle:
            for line in handle:
                url, _, day = line.strip().partition("\t")
                if url and day:
                    history[url] = day

    try:
        quota = call(key, "GetUrlSubmissionQuota").get("d") or {}
    except Exception as error:
        print(f"Bing API: quota check failed ({error}), skipped")
        return
    budget = min(args.per_day, int(quota.get("DailyQuota") or 0), int(quota.get("MonthlyQuota") or 0))
    print(f"Bing API: quota today {quota.get('DailyQuota')}, this month {quota.get('MonthlyQuota')}, using up to {budget}")

    urls = sitemap_urls(args.outdir)
    hub = "https://www.leeladiamond.com/diamonds"

    def stale(url):
        day = history.get(url)
        return not day or (today - datetime.date.fromisoformat(day)).days >= RESEND_GUIDES_DAYS

    guides = [u for u in urls if (u == hub or "/diamonds/" in u) and stale(u)]
    stones = [u for u in urls if "/pages/" in u and u not in history]
    queue = (guides + stones)[:budget]

    sent = 0
    for start in range(0, len(queue), BATCH):
        chunk = queue[start : start + BATCH]
        try:
            call(key, "SubmitUrlbatch", {"siteUrl": SITE, "urlList": chunk})
        except Exception as error:
            print(f"  batch {start}+{len(chunk)} failed: {str(error)[:200]}")
            break
        for url in chunk:
            history[url] = today.isoformat()
        sent += len(chunk)

    live = set(urls)
    with open(args.current, "w", encoding="utf-8") as handle:
        handle.write("".join(f"{u}\t{d}\n" for u, d in history.items() if u in live))
    print(f"Bing API: sent {sent} ({min(len(guides), sent)} price guides), {len(guides) + len(stones) - sent} URLs still waiting")


if __name__ == "__main__":
    main()
