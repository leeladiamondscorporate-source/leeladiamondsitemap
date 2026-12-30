#!/usr/bin/env python3
import os, io, csv, argparse, datetime, zlib
from contextlib import contextmanager
from urllib.parse import urlparse, urlunparse
from urllib.request import urlopen
from xml.sax.saxutils import escape

SITE_ORIGIN = "https://www.leeladiamond.com"
PRODUCT_DETAIL_PREFIXES = (
    "/pages/lab-grown-diamonds/",
    "/pages/natural-diamonds/",
    "/pages/gemstones-diamonds/",
)
DEFAULT_PUBLIC_BASE_URL = "https://www.leeladiamond.com/sitemaps"

def normalize_url(u: str) -> str:
    """
    Ensure URLs use https://www.leeladiamond.com and strip fragments.
    Product detail URLs should match the canonical path used by the site.
    """
    u = (u or "").strip()
    if not u:
        return u
    p = urlparse(u)

    if not p.scheme and not p.netloc and p.path.startswith("/"):
        p = urlparse(f"{SITE_ORIGIN}{u}")

    if p.netloc == "leeladiamond.com" or p.netloc.endswith(".leeladiamond.com"):
        p = p._replace(scheme="https", netloc="www.leeladiamond.com")

    if p.scheme != "https" or p.netloc != "www.leeladiamond.com":
        return ""

    if p.path.startswith(PRODUCT_DETAIL_PREFIXES):
        p = p._replace(query="")
    return urlunparse(p._replace(fragment=""))


def path_matches(url, prefixes):
    if not prefixes:
        return True
    return urlparse(url).path.startswith(tuple(prefixes))


@contextmanager
def open_csv_source(csv_source):
    parsed = urlparse(csv_source)
    if parsed.scheme in {"http", "https"}:
        with urlopen(csv_source, timeout=300) as response:
            wrapper = io.TextIOWrapper(response, encoding="utf-8-sig", newline="")
            yield wrapper
    else:
        with open(csv_source, "r", encoding="utf-8-sig", newline="") as f:
            yield f


def iter_links(csv_source, link_col="link", include_prefixes=None, max_urls=None):
    # Stream local CSVs and keep remote CSV handling dependency-free.
    yielded = 0
    with open_csv_source(csv_source) as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames or link_col not in reader.fieldnames:
            raise ValueError(f"CSV is missing required column: {link_col}")

        for row in reader:
            url = row.get(link_col, "")
            url = normalize_url(url)
            if not url or not path_matches(url, include_prefixes):
                continue
            yield url, row
            yielded += 1
            if max_urls and yielded >= max_urls:
                return


# ---------------------------------------------------------------------------
# Curation: Google indexes only a few percent of 1.8M near-identical stone pages
# (the same inventory appears on many sites). Listing a smaller, stable set of the
# stones people actually search for concentrates crawling on pages that can rank.
# Stones left out stay live, linked from the site and in Merchant Center.
# ---------------------------------------------------------------------------

# custom_label_2 (carat band) -> search demand weight
CARAT_WEIGHT = {
    "1.00-1.99ct": 6, "2.00-2.99ct": 6, "3.00-4.99ct": 5, "0.50-0.99ct": 4,
    "5ct-plus": 4, "under-0.50ct": 1,
}
POPULAR_SHAPES = {"round", "oval", "emerald", "pear", "cushion", "cushion brilliant", "radiant",
                  "princess", "marquise", "elongated cushion", "asscher", "heart"}
PLACEHOLDER_IMAGE = "feeds.leeladiamond.com/shapes/"


def carat_of(row):
    # Titles start with "<carat>ct ...", e.g. "0.56ct Round Natural Diamond ..."
    head = (row.get("title") or "").split("ct", 1)[0].strip()
    try:
        return float(head)
    except ValueError:
        return None


def curation_score(row, min_carat):
    """None = leave out of the sitemap; otherwise higher = listed first."""
    image = row.get("image_link") or ""
    if not image.startswith("http") or PLACEHOLDER_IMAGE in image:
        return None  # no real photo of the stone: thin page, weak for search and Shopping
    carat = carat_of(row)
    if carat is not None and carat < min_carat:
        return None
    score = CARAT_WEIGHT.get((row.get("custom_label_2") or "").strip(), 2)
    if (row.get("custom_label_1") or "").strip().lower() in POPULAR_SHAPES:
        score += 2
    if "fancy" in (row.get("title") or "").lower():
        score += 3  # fancy colours ("pink diamond", "yellow diamond") get search impressions
    return score


def stable_rank(url):
    # Same URL -> same tiebreak every day, so the listed set does not churn between runs.
    return zlib.crc32(url.encode("utf-8"))


def curate(pairs, max_urls, min_carat):
    picked, total, skipped = {}, 0, 0
    for url, row in pairs:
        total += 1
        score = curation_score(row, min_carat)
        if score is None:
            skipped += 1
            continue
        if url not in picked or picked[url] < score:
            picked[url] = score
    ranked = sorted(picked, key=lambda u: (-picked[u], stable_rank(u)))
    print(f"[curate] rows={total} left out (no photo / under {min_carat}ct)={skipped} eligible={len(ranked)} listed={min(len(ranked), max_urls)}")
    return ranked[:max_urls]


def write_urlset_xml(file_path, urls):
    # No <lastmod>, <changefreq> or <priority>: Google ignores the last two, and a lastmod that
    # is always "today" teaches it to ignore lastmod for the whole site.
    with open(file_path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n')
        for u in urls:
            f.write(f"  <url><loc>{escape(u)}</loc></url>\n")
        f.write("</urlset>\n")

def write_index_xml(index_path, part_files, public_base_url):
    now = datetime.datetime.now(datetime.UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    with open(index_path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n')
        for name in part_files:
            loc = f"{public_base_url.rstrip('/')}/{name}"
            f.write("  <sitemap>\n")
            f.write(f"    <loc>{escape(loc)}</loc>\n")
            f.write(f"    <lastmod>{now}</lastmod>\n")
            f.write("  </sitemap>\n")
        f.write("</sitemapindex>\n")


def normalize_public_base_url(value: str, allow_external_host: bool = False) -> str:
    base = (value or DEFAULT_PUBLIC_BASE_URL).strip().rstrip("/")
    parsed = urlparse(base)
    if not parsed.scheme or not parsed.netloc:
        raise ValueError("--public-base-url must be an absolute https URL")

    if parsed.scheme != "https":
        raise ValueError("--public-base-url must use https")

    if parsed.netloc in {"leeladiamond.com", "www.leeladiamond.com"}:
        parsed = parsed._replace(netloc="www.leeladiamond.com")
        return urlunparse(parsed)

    if not allow_external_host:
        raise ValueError(
            "--public-base-url must be on www.leeladiamond.com. "
            "Use --allow-external-sitemap-host only if that host is verified in Search Console."
        )

    return base

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--csv", required=True, help="CSV URL or path")
    p.add_argument("--outdir", required=True, help="Output directory")
    p.add_argument("--basename", default="leela-products-", help="Base name for part files")
    p.add_argument("--per-file", type=int, default=45000, help="URLs per sitemap file (must be <= 50k)")
    p.add_argument("--public-base-url", default=DEFAULT_PUBLIC_BASE_URL, help="Base URL where sitemaps are hosted")
    p.add_argument("--index-name", default="sitemap-index.xml", help="Sitemap index filename")
    p.add_argument("--link-column", default="link", help="CSV column containing URLs")
    p.add_argument("--include-prefix", action="append", default=[], help="Only include URLs whose path starts with this prefix. Can be repeated.")
    p.add_argument("--product-details-only", action="store_true", help="Only include canonical diamond/gemstone detail page URLs")
    p.add_argument("--max-urls", type=int, default=0, help="Stop after this many unique URLs. 0 means no cap (with --curate: 100000).")
    p.add_argument("--curate", action="store_true", help="List only stones with a real photo, ranked by search demand (see curate()).")
    p.add_argument("--min-carat", type=float, default=0.30, help="With --curate: leave out stones below this carat weight.")
    p.add_argument("--all-links-csv", default="", help="CSV of every stone page (Googleauto3 all_stone_links.csv): listed after the curated set, in their own part files.")
    p.add_argument("--all-basename", default="leela-stones-", help="Base name for the --all-links-csv part files.")
    p.add_argument("--extra-sitemap", action="append", default=[], help="Already-built sitemap file in --outdir to list in the index too (e.g. leela-landing.xml).")
    p.add_argument("--allow-external-sitemap-host", action="store_true", help="Allow sitemap index child URLs to use a host other than www.leeladiamond.com")
    args = p.parse_args()

    if args.per_file > 50000:
        raise ValueError("--per-file must be 50000 or lower")

    public_base_url = normalize_public_base_url(
        args.public_base_url,
        allow_external_host=args.allow_external_sitemap_host,
    )

    os.makedirs(args.outdir, exist_ok=True)

    buffer, part_names = [], []
    part = 1

    seen = set()
    include_prefixes = list(args.include_prefix)
    if args.product_details_only:
        include_prefixes.extend(PRODUCT_DETAIL_PREFIXES)

    if args.curate:
        urls = curate(
            iter_links(args.csv, args.link_column, include_prefixes=include_prefixes),
            args.max_urls or 100000,
            args.min_carat,
        )
    else:
        urls = (url for url, _ in iter_links(
            args.csv,
            args.link_column,
            include_prefixes=include_prefixes,
            max_urls=args.max_urls or None,
        ))

    for url in urls:
        if url in seen:
            continue
        seen.add(url)

        buffer.append(url)
        if len(buffer) >= args.per_file:
            part_name = f"{args.basename}{part:05d}.xml"
            write_urlset_xml(os.path.join(args.outdir, part_name), buffer)
            part_names.append(part_name)
            buffer.clear()
            part += 1

    if buffer:
        part_name = f"{args.basename}{part:05d}.xml"
        write_urlset_xml(os.path.join(args.outdir, part_name), buffer)
        part_names.append(part_name)

    # Every other stone page (owner 2026-12-30: every diamond on Google). The curated set above keeps
    # its own files, so it is unchanged; these files carry the remaining stones.
    if args.all_links_csv and os.path.exists(args.all_links_csv):
        buffer.clear()  # the curated tail was already written above
        extra_part, extra_count = 1, 0
        for url, _ in iter_links(args.all_links_csv, "link", include_prefixes=include_prefixes):
            if url in seen:
                continue
            seen.add(url)
            buffer.append(url)
            extra_count += 1
            if len(buffer) >= args.per_file:
                part_name = f"{args.all_basename}{extra_part:05d}.xml"
                write_urlset_xml(os.path.join(args.outdir, part_name), buffer)
                part_names.append(part_name)
                buffer.clear()
                extra_part += 1
        if buffer:
            part_name = f"{args.all_basename}{extra_part:05d}.xml"
            write_urlset_xml(os.path.join(args.outdir, part_name), buffer)
            part_names.append(part_name)
            buffer.clear()
            extra_part += 1
        print(f"[all-stones] {extra_count} more stone pages in {extra_part - 1} part files")

    if not part_names:
        raise ValueError("No sitemap URLs were generated. Check --csv, --link-column, and include filters.")

    for extra in args.extra_sitemap:
        if not os.path.exists(os.path.join(args.outdir, extra)):
            raise ValueError(f"--extra-sitemap {extra} not found in {args.outdir}")
        part_names.insert(0, extra)

    index_path = os.path.join(args.outdir, args.index_name)
    write_index_xml(index_path, part_names, public_base_url)

    print(f"Generated {len(part_names)} sitemap part files; index at {index_path}")
    print(f"Sitemap child URLs use: {public_base_url}")

if __name__ == "__main__":
    main()
