#!/usr/bin/env python3
"""
Builds the /diamonds/... search landing pages from the Merchant feed CSV.

Each page is one JSON file (title, description, canonical, main-content HTML, JSON-LD) that the
Cloudflare worker `leela-landing` serves inside the Shopify layout, identical for people and
crawlers. Pages target real searches ("2 carat oval lab grown diamond", "pink lab grown diamond
price") with live numbers: stone count, price range, a colour x clarity median price table and
24 photographed stones linking to their detail pages.

  /diamonds                              hub
  /diamonds/<type>                       type hub (lab-grown, natural)
  /diamonds/<type>/<shape>               shape hub
  /diamonds/<type>/<shape>/<n>-carat     shape x carat (price page)
  /diamonds/<type>/<colour>              fancy colour

Output: <pages-dir>/<path>.json (uploaded to R2 seo-landing/) and --sitemap (urlset of all pages).
"""
import argparse, csv, datetime, gzip, html, io, json, os, re, statistics, zlib
from collections import defaultdict
from urllib.request import urlopen

SITE = "https://www.leeladiamond.com"
MIN_STONES = 10          # a page needs at least this many stones in stock
STONES_SHOWN = 24
RESERVOIR = 600          # photographed candidates kept per page before picking STONES_SHOWN
PLACEHOLDER_IMAGE = "feeds.leeladiamond.com/shapes/"

TYPES = {
    "lab-grown": {"label": "Lab-Grown", "noun": "lab-grown diamond", "feed": "lab-grown", "other": "natural"},
    "natural": {"label": "Natural", "noun": "natural diamond", "feed": "natural", "other": "lab-grown"},
}
SHAPES = ["round", "oval", "emerald", "cushion", "pear", "radiant", "princess", "marquise", "asscher", "heart"]
# (slug, label, min carat, max carat exclusive)
CARATS = [
    ("0-5-carat", "0.5 Carat", 0.50, 0.60), ("1-carat", "1 Carat", 1.00, 1.10),
    ("1-5-carat", "1.5 Carat", 1.50, 1.60), ("2-carat", "2 Carat", 2.00, 2.20),
    ("2-5-carat", "2.5 Carat", 2.50, 2.70), ("3-carat", "3 Carat", 3.00, 3.30),
    ("4-carat", "4 Carat", 4.00, 4.40), ("5-carat", "5 Carat", 5.00, 5.50),
]
FANCY = ["pink", "yellow", "blue", "green", "orange", "purple", "brown", "black", "champagne"]
WHITE_COLOURS = ["D", "E", "F", "G", "H", "I", "J"]
CLARITY_COLS = [("IF/FL", {"FL", "IF"}), ("VVS1", {"VVS1"}), ("VVS2", {"VVS2"}), ("VS1", {"VS1"}),
                ("VS2", {"VS2"}), ("SI1", {"SI1"}), ("SI2", {"SI2"})]
INTENSITIES = ["Faint", "Very Light", "Light", "Fancy Light", "Fancy", "Fancy Intense", "Fancy Vivid", "Fancy Deep", "Fancy Dark"]
FANCY_CARAT_BANDS = [("Under 0.5 ct", 0, 0.5), ("0.5–0.99 ct", 0.5, 1), ("1–1.99 ct", 1, 2), ("2–2.99 ct", 2, 3), ("3 ct +", 3, 999)]


# ---------------------------------------------------------------------------
# Reading the feed
# ---------------------------------------------------------------------------

def open_source(src):
    if src.startswith(("http://", "https://")):
        return io.TextIOWrapper(urlopen(src, timeout=600), encoding="utf-8-sig", newline="")
    return open(src, "r", encoding="utf-8-sig", newline="")


def norm_shape(label):
    s = (label or "").strip().lower()
    if s.startswith("cushion"):
        return "cushion"
    return s if s in SHAPES else None


def parse_row(row):
    kind = (row.get("custom_label_0") or "").strip().lower()
    if kind not in ("lab-grown", "natural"):
        return None
    try:
        price = float((row.get("price") or "").split()[0])
        carat = float((row.get("title") or "").split("ct", 1)[0])
    except (ValueError, IndexError):
        return None
    if price <= 0 or carat <= 0:
        return None
    colour = (row.get("custom_label_3") or "").strip()
    title = row.get("title") or ""
    lab = next((l for l in ("GIA", "IGI", "HRD", "GCAL") if f"{l} Certified" in title), "")
    image = row.get("image_link") or ""
    return {
        "type": "lab-grown" if kind == "lab-grown" else "natural",
        "shape": norm_shape(row.get("custom_label_1")),
        "shape_label": (row.get("custom_label_1") or "").strip(),
        "carat": carat, "price": price, "colour": colour,
        "clarity": (row.get("custom_label_4") or "").strip().upper(),
        "lab": lab, "link": row.get("link") or "", "title": title.split(" | ")[0],
        "image": image if image.startswith("http") and PLACEHOLDER_IMAGE not in image else "",
    }


def fancy_of(colour):
    c = colour.lower()
    if "fancy" not in c and not any(w in c for w in ("pink", "blue", "yellow", "green")):
        return None
    return next((f for f in FANCY if f in c), None)


def intensity_of(colour):
    c = colour.lower()
    for i in sorted(INTENSITIES, key=len, reverse=True):
        if c.startswith(i.lower()):
            return i
    return "Fancy"


def page_keys(d):
    """All landing pages a stone belongs to."""
    t = d["type"]
    keys = [("hub",), ("type", t)]
    fancy = fancy_of(d["colour"])
    if fancy:
        keys.append(("fancy", t, fancy))
    elif d["shape"]:
        keys.append(("shape", t, d["shape"]))
        for slug, _, lo, hi in CARATS:
            if lo <= d["carat"] < hi:
                keys.append(("size", t, d["shape"], slug))
    return keys


class PageData:
    __slots__ = ("count", "prices", "grid", "labs", "candidates")

    def __init__(self):
        self.count = 0
        self.prices = []
        self.grid = defaultdict(list)    # (row, col) -> prices
        self.labs = defaultdict(int)
        self.candidates = []             # (rank, stone) reservoir of photographed stones


def collect(src):
    pages = defaultdict(PageData)
    with open_source(src) as f:
        for row in csv.DictReader(f):
            d = parse_row(row)
            if not d:
                continue
            rank = zlib.crc32(d["link"].encode())
            for key in page_keys(d):
                p = pages[key]
                p.count += 1
                p.prices.append(d["price"])
                if d["lab"]:
                    p.labs[d["lab"]] += 1
                if key[0] == "size":
                    col = next((c for c, vals in CLARITY_COLS if d["clarity"] in vals), None)
                    if d["colour"] in WHITE_COLOURS and col:
                        p.grid[(d["colour"], col)].append(d["price"])
                elif key[0] == "fancy":
                    band = next((b for b, lo, hi in FANCY_CARAT_BANDS if lo <= d["carat"] < hi), None)
                    p.grid[(intensity_of(d["colour"]), band)].append(d["price"])
                if d["image"] and key[0] in ("size", "fancy", "shape", "type"):
                    p.candidates.append((rank, d))
                    if len(p.candidates) > RESERVOIR * 2:
                        p.candidates.sort(key=lambda x: x[0])
                        del p.candidates[RESERVOIR:]
    return pages


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

def esc(s):
    return html.escape(str(s), quote=True)


def money(v):
    return f"CA${v:,.0f}"


def url_of(key):
    if key[0] == "hub":
        return "/diamonds"
    if key[0] == "type":
        return f"/diamonds/{key[1]}"
    if key[0] in ("shape", "fancy"):
        return f"/diamonds/{key[1]}/{key[2]}"
    return f"/diamonds/{key[1]}/{key[2]}/{key[3]}"


def carat_label(slug):
    return next(l for s, l, _, _ in CARATS if s == slug)


def name_of(key):
    if key[0] == "hub":
        return "Certified Diamonds"
    t = TYPES[key[1]]["label"]
    if key[0] == "type":
        return f"{t} Diamonds"
    if key[0] == "shape":
        return f"{key[2].title()} {t} Diamonds"
    if key[0] == "fancy":
        return f"{key[2].title()} {t} Diamonds"
    return f"{carat_label(key[3])} {key[2].title()} {t} Diamonds"


def pick_stones(p):
    stones = [d for _, d in sorted(p.candidates, key=lambda x: x[0])[:RESERVOIR]]
    stones.sort(key=lambda d: d["price"])
    if len(stones) <= STONES_SHOWN:
        return stones
    step = (len(stones) - 1) / (STONES_SHOWN - 1)
    return [stones[round(i * step)] for i in range(STONES_SHOWN)]  # spread across the price range


def stone_cards(stones):
    cards = []
    for d in stones:
        cards.append(
            f'<a class="ldl-card" href="{esc(d["link"])}">'
            f'<img src="{esc(d["image"])}" alt="{esc(d["title"])}" loading="lazy" width="300" height="300">'
            f'<span class="ldl-card-title">{esc(d["title"])}</span>'
            f'<span class="ldl-card-price">{money(d["price"])}</span></a>'
        )
    return '<div class="ldl-grid">' + "".join(cards) + "</div>"


def price_table(p, key):
    if key[0] == "size":
        rows, cols, corner = WHITE_COLOURS, [c for c, _ in CLARITY_COLS], "Colour \\ Clarity"
    else:
        rows = [i for i in INTENSITIES if any((i, b) in p.grid for b, _, _ in FANCY_CARAT_BANDS)]
        cols, corner = [b for b, _, _ in FANCY_CARAT_BANDS], "Intensity \\ Size"
    body, filled = [], 0
    for r in rows:
        cells = []
        for c in cols:
            vals = p.grid.get((r, c), [])
            if len(vals) >= 3:
                cells.append(f"<td>{money(statistics.median(vals))}</td>")
                filled += 1
            else:
                cells.append("<td>–</td>")
        body.append(f"<tr><th>{esc(r)}</th>{''.join(cells)}</tr>")
    if filled < 4:
        return ""
    head = "".join(f"<th>{esc(c)}</th>" for c in cols)
    return (f'<div class="ldl-table-wrap"><table class="ldl-table"><thead><tr><th>{esc(corner)}</th>{head}</tr></thead>'
            f'<tbody>{"".join(body)}</tbody></table></div>'
            '<p class="ldl-note">Median price of the stones in stock today, in Canadian dollars. Cells with fewer than three stones are left blank.</p>')


def faq_items(key, p, pages):
    name = name_of(key).lower().replace("diamonds", "diamond")
    lo, hi, med = min(p.prices), max(p.prices), statistics.median(p.prices)
    items = [(f"How much does a {name} cost?",
              f"Leela Diamonds has {p.count:,} certified {name}s in stock today, priced from {money(lo)} to {money(hi)}. "
              f"The median price is {money(med)}. Colour, clarity and cut grade account for most of the difference between stones of the same size.")]
    if p.labs:
        total = sum(p.labs.values())
        split = ", ".join(f"{l} {round(100 * n / total)}%" for l, n in sorted(p.labs.items(), key=lambda x: -x[1]))
        items.append((f"Which laboratories certify these diamonds?",
                      f"Every stone comes with an independent grading report. For the {name}s on this page the split is {split}. "
                      "The report number is shown on each diamond's page so you can verify it with the laboratory."))
    if key[0] in ("size", "shape", "fancy"):
        other_key = (key[0], TYPES[key[1]]["other"], *key[2:])
        other = pages.get(other_key)
        if other and other.count >= MIN_STONES:
            om = statistics.median(other.prices)
            cheaper, dearer = (key, other_key) if med < om else (other_key, key)
            ratio = max(med, om) / min(med, om)
            items.append((f"Lab-grown or natural: what is the price difference?",
                          f"At this size and shape the median {TYPES[key[1]]['noun']} costs {money(med)}, against {money(om)} for a "
                          f"{TYPES[TYPES[key[1]]['other']]['noun']}, so {name_of(cheaper).lower()} cost about {ratio:.1f}x less. "
                          "Both are real diamonds with the same chemistry and hardness; natural diamonds hold rarity value, lab-grown diamonds give more size for the budget."))
    items.append(("Can I see the diamond before buying?",
                  "Yes. Most stones have a 360° video or photos on their page, and you can book a viewing at our Toronto showroom at 55 Queen St E "
                  "or ask for a live video consultation. Every order ships fully insured with signature on delivery, and returns are accepted within 14 days."))
    return items


def related_links(key, pages):
    links = []
    ok = lambda k: k in pages and pages[k].count >= MIN_STONES
    if key[0] == "hub":
        links += [("type", t) for t in TYPES]
    elif key[0] == "type":
        links += [("shape", key[1], s) for s in SHAPES] + [("fancy", key[1], c) for c in FANCY] + [("type", TYPES[key[1]]["other"])]
    elif key[0] == "shape":
        links += [("size", key[1], key[2], c[0]) for c in CARATS] + [("shape", key[1], s) for s in SHAPES if s != key[2]]
        links.append(("shape", TYPES[key[1]]["other"], key[2]))
    elif key[0] == "fancy":
        links += [("fancy", key[1], c) for c in FANCY if c != key[2]] + [("fancy", TYPES[key[1]]["other"], key[2])]
    else:
        t, s, c = key[1:]
        links += [("size", t, s, x[0]) for x in CARATS if x[0] != c]
        links += [("size", t, x, c) for x in SHAPES if x != s]
        links.append(("size", TYPES[t]["other"], s, c))
    return [k for k in links if ok(k)]


def breadcrumb(key):
    trail = [("Home", "/")]
    chain = [("hub",)]
    if key[0] != "hub":
        chain.append(("type", key[1]))
    if key[0] in ("shape", "size"):
        chain.append(("shape", key[1], key[2]))
    if key[0] in ("fancy", "size"):
        chain.append(key)
    for k in chain:
        if k != chain[-1] or k == key:
            trail.append((name_of(k) if k[0] != "size" else carat_label(k[3]), url_of(k)))
    seen, out = set(), []
    for n, u in trail:
        if u not in seen:
            seen.add(u)
            out.append((n, u))
    return out


def build_page(key, p, pages):
    name = name_of(key)
    url = SITE + url_of(key)
    lo, hi, med = min(p.prices), max(p.prices), statistics.median(p.prices)
    noun = "diamonds" if key[0] == "hub" else f"{TYPES[key[1]]['label'].lower()} diamonds"
    if key[0] == "size":
        title = f"{name}: Prices & {p.count:,} Certified Stones"
        desc = (f"Compare {p.count:,} certified {carat_label(key[3]).lower()} {key[2]} {noun} from {money(lo)}. "
                f"Live price table by colour and clarity, 360° videos and insured shipping from Leela Diamonds, Toronto.")
    elif key[0] == "fancy":
        title = f"{name}: Prices & {p.count:,} Certified Stones"
        desc = (f"Shop {p.count:,} certified {key[2]} {noun} from {money(lo)}. Prices by intensity and size, "
                "grading reports and 360° videos. Leela Diamonds, Toronto.")
    else:
        title = f"{name} – {p.count:,} Certified Stones from {money(lo)}"
        desc = (f"Browse {p.count:,} certified {name.lower()} with grading reports, photos and 360° videos, from {money(lo)}. "
                "Insured worldwide shipping and a Toronto showroom.")
    title = f"{title} | Leela Diamonds"

    crumbs = breadcrumb(key)
    stones = pick_stones(p) if key[0] != "hub" else []
    faqs = faq_items(key, p, pages) if key[0] != "hub" else []
    related = related_links(key, pages)

    parts = ['<div class="ldl page-width">',
             '<nav class="ldl-crumbs" aria-label="Breadcrumb">' +
             " › ".join(f'<a href="{esc(u)}">{esc(n)}</a>' for n, u in crumbs[:-1]) + f" › <span>{esc(crumbs[-1][0])}</span></nav>",
             f"<h1>{esc(name)}</h1>",
             f'<p class="ldl-lead"><strong>{p.count:,}</strong> certified stones in stock, from <strong>{money(lo)}</strong> '
             f'to <strong>{money(hi)}</strong> (median {money(med)}). Every diamond has an independent grading report, '
             'ships fully insured from Toronto, and can be returned within 14 days.</p>']
    if key[0] in ("size", "fancy"):
        table = price_table(p, key)
        if table:
            parts.append(f"<h2>{esc(name)} price table</h2>{table}")
    if stones:
        parts.append(f"<h2>{esc(name)} in stock</h2>{stone_cards(stones)}")
        parts.append(f'<p class="ldl-more"><a class="button" href="/collections/{"lab-grown-diamonds" if key[1] == "lab-grown" else "natural-diamonds"}">'
                     f"Search all {esc(TYPES[key[1]]['label'].lower())} diamonds</a></p>")
    if related:
        parts.append("<h2>Explore more</h2><ul class=\"ldl-links\">" +
                     "".join(f'<li><a href="{esc(url_of(k))}">{esc(name_of(k))} <small>({pages[k].count:,})</small></a></li>' for k in related) + "</ul>")
    if faqs:
        parts.append("<h2>Questions</h2>" + "".join(f"<details class=\"ldl-faq\"><summary>{esc(q)}</summary><p>{esc(a)}</p></details>" for q, a in faqs))
    parts.append("</div>")

    jsonld = [{
        "@context": "https://schema.org", "@type": "BreadcrumbList",
        "itemListElement": [{"@type": "ListItem", "position": i + 1, "name": n, "item": SITE + u} for i, (n, u) in enumerate(crumbs)],
    }, {
        "@context": "https://schema.org", "@type": "CollectionPage", "name": name, "url": url, "description": desc,
        "isPartOf": {"@id": SITE + "/#organization"},
        **({"mainEntity": {"@type": "ItemList", "numberOfItems": len(stones),
                           "itemListElement": [{"@type": "ListItem", "position": i + 1, "url": d["link"]} for i, d in enumerate(stones)]}} if stones else {}),
    }]
    if faqs:
        jsonld.append({"@context": "https://schema.org", "@type": "FAQPage",
                       "mainEntity": [{"@type": "Question", "name": q, "acceptedAnswer": {"@type": "Answer", "text": a}} for q, a in faqs]})
    return {"url": url, "title": title, "description": desc, "h1": name, "html": "".join(parts),
            "jsonld": jsonld, "image": stones[0]["image"] if stones else None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True)
    ap.add_argument("--pages-dir", required=True, help="Page JSON files are written here (diamonds.json, diamonds/...)")
    ap.add_argument("--sitemap", required=True, help="Path of the urlset file listing every page")
    ap.add_argument("--history-dir", help="Write today's price snapshot (every segment, all stock levels) here as YYYY-MM-DD.json.gz")
    args = ap.parse_args()

    pages = collect(args.csv)
    live = {k: p for k, p in pages.items() if p.count >= MIN_STONES}
    out_root = args.pages_dir
    urls = []
    for key, p in sorted(live.items(), key=lambda kv: url_of(kv[0])):
        page = build_page(key, p, live)
        path = os.path.join(out_root, url_of(key).lstrip("/") + ".json")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(page, f, ensure_ascii=False, separators=(",", ":"))
        urls.append(page["url"])
    os.makedirs(os.path.dirname(os.path.abspath(args.sitemap)), exist_ok=True)
    with open(args.sitemap, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n')
        f.writelines(f"  <url><loc>{html.escape(u)}</loc></url>\n" for u in urls)
        f.write("</urlset>\n")
    kinds = defaultdict(int)
    for k in live:
        kinds[k[0]] += 1
    print(f"[landing] pages={len(urls)} {dict(kinds)} (skipped {len(pages) - len(live)} with < {MIN_STONES} stones)")
    if args.history_dir:
        write_snapshot(pages, args.history_dir)


def write_snapshot(pages, history_dir):
    """Daily price snapshot of every segment (kept forever in R2 seo-history/) for price trends,
    the price index and future landing pages. Grid cells: 'row|col' -> [count, median]."""
    def stats(prices):
        q = statistics.quantiles(prices, n=4) if len(prices) >= 2 else [prices[0]] * 3
        return {"n": len(prices), "min": round(min(prices), 2), "p25": round(q[0], 2), "median": round(q[1], 2),
                "p75": round(q[2], 2), "max": round(max(prices), 2)}
    day = datetime.date.today().isoformat()
    snapshot = {"date": day, "currency": "CAD", "segments": {}}
    for key, p in pages.items():
        seg = stats(p.prices)
        if p.grid:
            seg["grid"] = {f"{r}|{c}": [len(v), round(statistics.median(v), 2)] for (r, c), v in p.grid.items() if c}
        if p.labs:
            seg["labs"] = dict(p.labs)
        snapshot["segments"][url_of(key)] = seg
    os.makedirs(history_dir, exist_ok=True)
    path = os.path.join(history_dir, f"{day}.json.gz")
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(snapshot, f, separators=(",", ":"))
    print(f"[history] {path}: {len(snapshot['segments'])} segments")


if __name__ == "__main__":
    main()
