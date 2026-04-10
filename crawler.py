#!/usr/bin/env python3
"""
Benfica Mais Vantagens – Partner Crawler  (v8)
==============================================
Crawls the full partner list from slbenfica.pt and writes results to a
SQLite database and an optional Google Sheets document.

Architecture:
  • benfica_cache.db   – crawler cache (URL list + per-partner HTML)
  • benfica_parceiros.db – live partner data (main DB)

Cache DB tables:
  url_list       – partner URL list with TTL (default 2 days)
  partner_cache  – per-partner parsed rows with TTL (default 30 days)

Main DB:
  partners       – flat (partner × location) rows
    added_at      : ISO timestamp set once on first insertion, never changed
    last_modified : ISO timestamp set when content changes; NULL if unchanged since first crawl
    crawled_at    : ISO timestamp updated on every successful crawl

  partners_backup_YYYYMMDDHHMMSS : non-destructive snapshot taken at run start

Change detection per partner (fingerprint = discount + website + location set):
  unchanged → only crawled_at updated (no last_modified change)
  updated   → rows replaced, last_modified = now
  new       → rows inserted, added_at = now

Incremental commits every DB_COMMIT_EVERY partners so progress is never lost.

Usage:
    python benfica_parceiros_crawler.py              # full crawl
    python benfica_parceiros_crawler.py --test       # first 10 partners, verbose
    python benfica_parceiros_crawler.py --test 5     # first 5 partners, verbose
    python benfica_parceiros_crawler.py --clear-cache [slug …]
    python benfica_parceiros_crawler.py --clear-urls

Requirements:
    pip install playwright beautifulsoup4 gspread google-auth
    playwright install chromium
"""

import argparse
import asyncio
import json
import random
import re
import signal
import sqlite3
import sys
import time
import unicodedata
from datetime import datetime
from pathlib import Path

from bs4 import BeautifulSoup

# ── Configuration ─────────────────────────────────────────────────────────────

LISTING_URL = "https://www.slbenfica.pt/socios/mais-vantagens/resultados-parceiros"

DB_FILE         = "benfica_parceiros.db"   # main partner data
CACHE_DB_FILE   = "benfica_cache.db"       # crawler caches

URL_CACHE_TTL_DAYS     = 2    # re-scroll listing page after N days
PARTNER_CACHE_TTL_DAYS = 30   # re-fetch partner detail page after N days

DB_COMMIT_EVERY = 20          # commit main DB + cache DB every N partners

GOOGLE_SHEETS_ID        = ""
GOOGLE_CREDENTIALS_FILE = "credentials.json"
SHEET_NAME              = "Partners"

SCROLL_STALE_ROUNDS = 4
TEST_SCROLL_ROUNDS  = 4
SCROLL_WAIT_MS      = 2000

PAGE_TIMEOUT_MS    = 30_000
PARTNERMAP_WAIT_MS = 8_000

REQUEST_DELAY_MIN = 4.0
REQUEST_DELAY_MAX = 10.0

BROWSER_ARGS = {"headless": True, "args": ["--no-sandbox", "--disable-dev-shm-usage"]}
BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "pt-PT,pt;q=0.9,en;q=0.8",
}

SHEET_HEADER = [["Name", "Category", "Discount", "Discounts (JSON)", "Partner URL",
                 "Website", "Location", "Latitude", "Longitude",
                 "Added At", "Last Modified", "Crawled At"]]

PARTNERMAP_PATH = "/api/sitecore/Redpower/PartnerMap"


# ══════════════════════════════════════════════════════════════════════════════
# Cache DB
# ══════════════════════════════════════════════════════════════════════════════

_CACHE_SCHEMA = """
CREATE TABLE IF NOT EXISTS url_list (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    urls_json  TEXT    NOT NULL,
    fetched_at REAL    NOT NULL
);
CREATE TABLE IF NOT EXISTS partner_cache (
    url        TEXT    PRIMARY KEY,
    rows_json  TEXT    NOT NULL,
    fetched_at REAL    NOT NULL
);
"""


def cache_db_open(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(path, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.executescript(_CACHE_SCHEMA)
    con.commit()
    return con


# ── URL list cache ─────────────────────────────────────────────────────────────

def cache_url_load(con: sqlite3.Connection) -> list | None:
    row = con.execute("SELECT urls_json, fetched_at FROM url_list WHERE id = 1").fetchone()
    if not row:
        return None
    age_days = (time.time() - row["fetched_at"]) / 86400
    if age_days > URL_CACHE_TTL_DAYS:
        return None
    return json.loads(row["urls_json"])


def cache_url_save(con: sqlite3.Connection, urls: list):
    con.execute(
        "INSERT OR REPLACE INTO url_list (id, urls_json, fetched_at) VALUES (1, ?, ?)",
        (json.dumps(urls), time.time()),
    )
    con.commit()


def cache_url_clear(con: sqlite3.Connection):
    con.execute("DELETE FROM url_list")
    con.commit()


# ── Partner detail cache ───────────────────────────────────────────────────────

def cache_partner_get(con: sqlite3.Connection, url: str) -> list | None:
    row = con.execute(
        "SELECT rows_json, fetched_at FROM partner_cache WHERE url = ?", (url,)
    ).fetchone()
    if not row:
        return None
    age_days = (time.time() - row["fetched_at"]) / 86400
    if age_days > PARTNER_CACHE_TTL_DAYS:
        return None
    return json.loads(row["rows_json"])


def cache_partner_set(con: sqlite3.Connection, url: str, rows: list):
    con.execute(
        "INSERT OR REPLACE INTO partner_cache (url, rows_json, fetched_at) VALUES (?, ?, ?)",
        (url, json.dumps(rows), time.time()),
    )
    # Caller is responsible for commit (batched)


def cache_partner_purge_expired(con: sqlite3.Connection) -> int:
    cutoff = time.time() - PARTNER_CACHE_TTL_DAYS * 86400
    cur    = con.execute("DELETE FROM partner_cache WHERE fetched_at < ?", (cutoff,))
    con.commit()
    return cur.rowcount


def cache_partner_clear(con: sqlite3.Connection, slugs: list | None = None) -> int:
    """Clear all or specific slugs from partner_cache."""
    if slugs is None:
        cur = con.execute("DELETE FROM partner_cache")
    else:
        removed = 0
        for slug in slugs:
            cur = con.execute(
                "DELETE FROM partner_cache WHERE url LIKE ?", (f"%/parceiros/{slug}",)
            )
            removed += cur.rowcount
        con.commit()
        return removed
    con.commit()
    return cur.rowcount


# ══════════════════════════════════════════════════════════════════════════════
# Main DB
# ══════════════════════════════════════════════════════════════════════════════

_MAIN_SCHEMA = """
CREATE TABLE IF NOT EXISTS partners (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT    NOT NULL,
    category        TEXT,
    discount        TEXT,
    discounts_json  TEXT,
    partner_url     TEXT,
    website         TEXT,
    location        TEXT,
    latitude        REAL,
    longitude       REAL,
    added_at        TEXT    NOT NULL,
    last_modified   TEXT,
    crawled_at      TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_p_name     ON partners(name);
CREATE INDEX IF NOT EXISTS idx_p_category ON partners(category);
CREATE INDEX IF NOT EXISTS idx_p_added    ON partners(added_at);
CREATE INDEX IF NOT EXISTS idx_p_modified ON partners(last_modified);
"""


def main_db_open(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(path, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.executescript(_MAIN_SCHEMA)
    con.commit()
    return con


def main_db_backup(con: sqlite3.Connection) -> str | None:
    """
    Copy the partners table to a timestamped backup table using
    CREATE TABLE … AS SELECT (non-destructive, zero-downtime).
    Returns the backup table name or None if table was empty.
    """
    count = con.execute("SELECT COUNT(*) FROM partners").fetchone()[0]
    if count == 0:
        return None
    ts    = datetime.now().strftime("%Y%m%d%H%M%S")
    name  = f"partners_backup_{ts}"
    con.execute(f"CREATE TABLE {name} AS SELECT * FROM partners")
    con.commit()
    return name


def _fp_norm(s: str) -> str:
    """Normalise a string for fingerprinting (strip accents, lowercase, strip spaces)."""
    s = unicodedata.normalize("NFD", (s or "").lower())
    return re.sub(r"\s+", " ", "".join(c for c in s if unicodedata.category(c) != "Mn")).strip()


def _partner_fingerprint(rows: list) -> tuple:
    """
    Content fingerprint for a partner: (discounts_json, website, frozenset_of_locations).
    Location tuples round lat/lng to 5 dp to absorb float noise.
    """
    if not rows:
        return ("", "", frozenset())
    r0   = rows[0]
    disc = _fp_norm(r0.get("discounts_json", "") or r0.get("discount", "") or "")
    web  = _fp_norm(r0.get("website",  "") or "")
    locs = frozenset(
        (
            _fp_norm(r.get("location", "") or ""),
            round(float(r["latitude"]),  5) if r.get("latitude")  else None,
            round(float(r["longitude"]), 5) if r.get("longitude") else None,
        )
        for r in rows
    )
    return (disc, web, locs)


_INSERT_SQL = """
INSERT INTO partners
    (name, category, discount, discounts_json, partner_url, website, location,
     latitude, longitude, added_at, last_modified, crawled_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def main_db_upsert(con: sqlite3.Connection, rows: list, now: str) -> str:
    """
    Insert or update a partner's rows in the main DB.

    Returns one of:
      'new'       – partner did not exist before
      'updated'   – content changed (last_modified set to now)
      'unchanged' – identical content (only crawled_at bumped)
      'empty'     – rows list was empty, nothing done
    """
    if not rows:
        return "empty"

    name = rows[0]["name"]

    existing = con.execute(
        "SELECT discount, discounts_json, website, location, latitude, longitude, added_at "
        "FROM partners WHERE name = ?",
        (name,),
    ).fetchall()

    new_fp = _partner_fingerprint(rows)

    if not existing:
        for r in rows:
            con.execute(_INSERT_SQL, (
                r["name"], r.get("category"), r.get("discount"),
                r.get("discounts_json"), r.get("partner_url"), r.get("website"),
                r.get("location"),
                float(r["latitude"])  if r.get("latitude")  else None,
                float(r["longitude"]) if r.get("longitude") else None,
                now, None, now,
            ))
        return "new"

    old_rows_dicts = [dict(e) for e in existing]
    old_fp         = _partner_fingerprint(old_rows_dicts)
    added_at       = existing[0]["added_at"]

    if new_fp == old_fp:
        con.execute("UPDATE partners SET crawled_at = ? WHERE name = ?", (now, name))
        return "unchanged"

    con.execute("DELETE FROM partners WHERE name = ?", (name,))
    for r in rows:
        con.execute(_INSERT_SQL, (
            r["name"], r.get("category"), r.get("discount"),
            r.get("discounts_json"), r.get("partner_url"), r.get("website"),
            r.get("location"),
            float(r["latitude"])  if r.get("latitude")  else None,
            float(r["longitude"]) if r.get("longitude") else None,
            added_at, now, now,
        ))
    return "updated"


def main_db_all_rows(con: sqlite3.Connection) -> list:
    """Return all partner rows ordered by name + location (for Sheets export)."""
    return con.execute(
        "SELECT name, category, discount, discounts_json, partner_url, website, location, "
        "       latitude, longitude, added_at, last_modified, crawled_at "
        "FROM partners ORDER BY name, location"
    ).fetchall()


# ══════════════════════════════════════════════════════════════════════════════
# Step 1: Collect partner URLs via Playwright
# ══════════════════════════════════════════════════════════════════════════════

async def get_all_partner_urls(context, test_mode: bool) -> list:
    print("[*] Opening listing page to collect partner URLs…")
    page         = await context.new_page()
    partner_urls = set()

    await page.goto(LISTING_URL, wait_until="networkidle", timeout=60_000)

    if test_mode:
        for i in range(TEST_SCROLL_ROUNDS):
            await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            await page.wait_for_timeout(SCROLL_WAIT_MS)
            links = await page.eval_on_selector_all(
                "a[href*='/mais-vantagens/parceiros/']",
                "els => els.map(e => e.href)",
            )
            partner_urls |= {l for l in links if re.search(r"/parceiros/[^/?#]+$", l)}
            print(f"    Scroll {i+1}/{TEST_SCROLL_ROUNDS} – {len(partner_urls)} URLs",
                  end="\r", flush=True)
        print()
    else:
        previous_count = 0
        stale_rounds   = 0
        while stale_rounds < SCROLL_STALE_ROUNDS:
            await page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            await page.wait_for_timeout(SCROLL_WAIT_MS)
            links = await page.eval_on_selector_all(
                "a[href*='/mais-vantagens/parceiros/']",
                "els => els.map(e => e.href)",
            )
            partner_urls |= {l for l in links if re.search(r"/parceiros/[^/?#]+$", l)}
            current_count  = len(partner_urls)
            print(f"    Partners found: {current_count}", end="\r", flush=True)
            stale_rounds   = stale_rounds + 1 if current_count == previous_count else 0
            previous_count = current_count
        print()

    await page.close()
    result = list(partner_urls)
    print(f"[✓] {len(result)} unique partner URLs collected")
    return result


# ══════════════════════════════════════════════════════════════════════════════
# Step 2: Parse HTML
# ══════════════════════════════════════════════════════════════════════════════

def _clean(text: str) -> str:
    return " ".join(text.split()).strip()


def parse_partnermap_html(html: str) -> list:
    """
    Parse /api/sitecore/Redpower/PartnerMap iframe response.
    Returns [{name, lat, lng}, …].
    """
    if not html:
        return []

    # Primary: JSON.parse('[{...}]') block
    m = re.search(r"JSON\.parse\('(\[.+?\])'\)", html, re.DOTALL)
    if m:
        try:
            locations = json.loads(m.group(1))
            results   = []
            for loc in locations:
                name = loc.get("Name") or loc.get("name") or ""
                lat  = loc.get("Latitude") or loc.get("latitude") or loc.get("lat")
                lng  = loc.get("Longitude") or loc.get("longitude") or loc.get("lng")
                if name and lat is not None and lng is not None:
                    results.append({"name": name, "lat": str(lat), "lng": str(lng)})
            if results:
                return results
        except json.JSONDecodeError:
            pass

    # Fallback A: raw JSON objects
    results = []
    for chunk_m in re.finditer(r'\{[^{}]{0,800}\}', html, re.DOTALL):
        chunk = chunk_m.group(0)
        lat_m = re.search(r'"Lat(?:itude)?"\s*:\s*([-\d.]+)', chunk) or \
                re.search(r'"lat(?:itude)?"\s*:\s*([-\d.]+)', chunk)
        lng_m = re.search(r'"Long?(?:itude)?"\s*:\s*([-\d.]+)', chunk) or \
                re.search(r'"l(?:ng|ong(?:itude)?)"\s*:\s*([-\d.]+)', chunk)
        if lat_m and lng_m:
            name_m = re.search(r'"(?:Name|name|title|label)"\s*:\s*"([^"]{1,80})"', chunk)
            results.append({
                "name": name_m.group(1) if name_m else "",
                "lat":  lat_m.group(1),
                "lng":  lng_m.group(1),
            })
    if results:
        return results

    # Fallback B: data-lat / data-lng
    soup = BeautifulSoup(html, "html.parser")
    for el in soup.find_all(attrs={"data-lat": True}):
        lat = el.get("data-lat", "").strip()
        lng = (el.get("data-lng") or el.get("data-lon") or "").strip()
        if lat and lng:
            results.append({"name": _clean(el.get_text()), "lat": lat, "lng": lng})

    # Fallback C: Google Maps URL params
    for m in re.finditer(r'[?&](?:q|center|ll)=([-\d.]+)[,+]([-\d.]+)', html, re.I):
        results.append({"name": "", "lat": m.group(1), "lng": m.group(2)})

    return results


def match_location_coords(location_name: str, parsed: list) -> tuple:
    if not parsed:
        return None, None

    def norm(s: str) -> str:
        s = unicodedata.normalize("NFD", s.lower())
        return re.sub(r"[^a-z0-9]", "", s)

    loc_norm = norm(location_name)
    for entry in parsed:
        entry_norm = norm(entry.get("name", ""))
        if entry_norm and (loc_norm in entry_norm or entry_norm in loc_norm):
            return entry["lat"], entry["lng"]

    if len(parsed) == 1:
        return parsed[0]["lat"], parsed[0]["lng"]

    return None, None


def _extract_socio_value(red_text: str) -> str:
    """
    Extract the Sócio discount value from p.red inner text.

    p.red contains text like:
        "10%\\n\\nSócio"           → "10%"
        "6 cênt./l\\n\\nSócio"    → "6 cênt./l"
        "Até 14 cênt./l\\n\\nSócio" → "Até 14 cênt./l"
        "Até 20%\\n\\nSócio"      → "Até 20%"

    Strategy: take everything before the first word "Sócio" (case-insensitive).
    Fallback (no "Sócio" found): first whitespace-delimited token.
    """
    t = _clean(red_text)
    parts = re.split(r'\bS[oó]cio\b', t, maxsplit=1, flags=re.IGNORECASE)
    if len(parts) > 1:
        return _clean(parts[0])
    # Fallback: first token (safe for simple cases like "10% Socio" without accent)
    return t.split()[0] if t else ""


def parse_partner_html(html: str, source_url: str = "") -> list:
    """
    Parse fully-rendered partner detail page HTML.
    Returns [{name, category, discount, discounts_json, partner_url,
              website, location, latitude, longitude}, …].

    DOM structure (verified against live pages):
      Name      : <h1>
      Category  : <p> immediately before <h1>
      Discount  : ALL ad blocks (bigAd, fullwidthAd, normalAd) parsed individually.
                  Each yields a value (Sócio / Adepto if both present) + description.
                  Primary (bigAd/fullwidthAd) = discount field.
                  All = discounts_json (JSON array). If >1, UI shows "(+detalhes)".
      Website   : NavigableString "WEBSITE" in <h2> → find_next <a>
      Locations : div.partner-list → 2nd child div → <p>
    """
    soup = BeautifulSoup(html, "html.parser")

    h1   = soup.find("h1")
    name = _clean(h1.get_text()) if h1 else ""
    if not name:
        return []

    # Category
    category = ""
    if h1:
        prev = h1.find_previous_sibling("p")
        if prev:
            t = _clean(prev.get_text())
            if t and len(t) < 50:
                category = t

    # Partner URL slug (derived from source_url; stored for direct linking)
    partner_url = source_url or ""

    # ── Discounts ──────────────────────────────────────────────────────────────
    # Walk ALL ad blocks in document order (bigAd > fullwidthAd > normalAd).
    all_discounts = []
    seen_offers   = set()  # deduplicate by (value, desc) in case of DOM duplication

    for ad_cls in ("bigAd", "fullwidthAd", "normalAd"):
        for ad in soup.find_all(class_=ad_cls):
            sq = ad.find(class_="percentage-square")

            # Sócio value — take everything before the word "Sócio" in p.red.
            # Handles plain "%"/"€" values as well as "cênt./l", "Até X%", etc.
            red_val = ""
            if sq:
                red = sq.find(class_="red")
                if red:
                    t = _clean(red.get_text())
                    red_val = _extract_socio_value(t)
            if not red_val:
                for cand in ad.find_all(class_="red"):
                    t = _clean(cand.get_text())
                    if t and re.search(r'\d', t):
                        red_val = _extract_socio_value(t)
                        break

            if not red_val:
                continue  # skip empty ad blocks

            # Adepto value (p.black inside percentage-square, if present)
            adepto_val = ""
            if sq:
                blk = sq.find(class_="black")
                if blk:
                    adepto_val = _clean(blk.get_text())

            # Description
            desc_el = (ad.find(class_="partner-discount-line")
                       or ad.find(class_="parag-detail"))
            desc_t  = _clean(desc_el.get_text()) if desc_el else ""

            dtype = ("Em Cartão" if re.search(r"cart[ãa]o", desc_t, re.I) else
                     "Direto"    if re.search(r"diret[oa]",  desc_t, re.I) else "")

            # Composite value: "5% Sócio / 2,5% Adepto" or just "10%"
            value_str = (f"{red_val} Sócio / {adepto_val}"
                         if adepto_val else red_val)

            offer = value_str
            if dtype:  offer += f" ({dtype})"
            if desc_t: offer += f" – {desc_t}"

            key = (red_val, desc_t)
            if key not in seen_offers:
                seen_offers.add(key)
                all_discounts.append(offer)

    # Primary discount = first offer (bigAd/fullwidthAd wins because of iteration order)
    discount       = all_discounts[0] if all_discounts else ""
    discounts_json = json.dumps(all_discounts, ensure_ascii=False) if all_discounts else "[]"

    # Website
    website = ""
    node    = soup.find(string=re.compile(r"^\s*WEBSITE\s*$", re.I))
    if node:
        a = node.parent.find_next("a", href=True)
        if a:
            href = a["href"].strip()
            if "slbenfica.pt" not in href:
                website = href

    # Locations
    locations = []
    for pl in soup.find_all("div", class_="partner-list"):
        child_divs = pl.find_all("div", recursive=False)
        if len(child_divs) >= 2:
            p = child_divs[1].find("p")
            if p:
                loc = _clean(p.get_text())
                if loc and loc not in locations:
                    locations.append(loc)

    base = {
        "name":          name,
        "category":      category,
        "discount":      discount,
        "discounts_json": discounts_json,
        "partner_url":   partner_url,
        "website":       website,
    }
    if not locations:
        return [{**base, "location": "", "latitude": "", "longitude": ""}]
    return [{**base, "location": loc, "latitude": "", "longitude": ""}
            for loc in locations]


# ══════════════════════════════════════════════════════════════════════════════
# Step 3: Fetch partner page via Playwright, intercept PartnerMap iframe
# ══════════════════════════════════════════════════════════════════════════════

async def fetch_partner(page, url: str, verbose: bool = False) -> list:
    partnermap_future: asyncio.Future = asyncio.get_event_loop().create_future()

    async def on_response(response):
        if PARTNERMAP_PATH in response.url and not partnermap_future.done():
            try:
                body = await response.text()
                partnermap_future.set_result(body)
            except Exception:
                if not partnermap_future.done():
                    partnermap_future.set_result("")

    page.on("response", on_response)

    try:
        await page.goto(url, wait_until="networkidle", timeout=PAGE_TIMEOUT_MS)
        await page.wait_for_selector("h1", timeout=10_000)
    except Exception as e:
        print(f"\n  [!] Navigation error for {url}: {e}")
        page.remove_listener("response", on_response)
        return []

    try:
        partnermap_html = await asyncio.wait_for(
            asyncio.shield(partnermap_future),
            timeout=PARTNERMAP_WAIT_MS / 1000,
        )
    except asyncio.TimeoutError:
        partnermap_html = ""

    page.remove_listener("response", on_response)

    html          = await page.content()
    rows          = parse_partner_html(html, source_url=url)
    parsed_coords = parse_partnermap_html(partnermap_html) if partnermap_html else []

    for row in rows:
        lat, lng = match_location_coords(row["location"], parsed_coords)
        row["latitude"]  = lat or ""
        row["longitude"] = lng or ""

    if verbose and rows:
        r = rows[0]
        all_d = json.loads(r.get("discounts_json") or "[]")
        print(f"    name        : {r['name']!r}")
        print(f"    category    : {r['category']!r}")
        print(f"    partner_url : {r['partner_url']!r}")
        print(f"    discounts   : {len(all_d)} offer(s)")
        for d in all_d:
            print(f"                  {d}")
        print(f"    website     : {r['website']!r}")
        print(f"    locations   : {[row['location'] for row in rows]}")
        coord_hits = sum(1 for row in rows if row["latitude"])
        pm_note    = (f"  (PartnerMap: {len(partnermap_html)} bytes, "
                      f"{len(parsed_coords)} locs parsed)"
                      if partnermap_html else "  (PartnerMap: no response)")
        print(f"    coords      : {coord_hits}/{len(rows)} resolved{pm_note}")

    return rows


# ══════════════════════════════════════════════════════════════════════════════
# Step 4: Google Sheets  (full refresh at end of run)
# ══════════════════════════════════════════════════════════════════════════════

def _gspread_client(credentials_file: str):
    try:
        import gspread
        from google.oauth2.service_account import Credentials
    except ImportError:
        print("[!] gspread / google-auth not installed – skipping Sheets.")
        return None, None
    scopes = ["https://www.googleapis.com/auth/spreadsheets",
              "https://www.googleapis.com/auth/drive"]
    creds  = Credentials.from_service_account_file(credentials_file, scopes=scopes)
    return gspread.authorize(creds), gspread


def sheets_backup_and_prepare(sh, gspread_mod, sheet_name: str):
    try:
        ws = sh.worksheet(sheet_name)
    except gspread_mod.exceptions.WorksheetNotFound:
        return sh.add_worksheet(title=sheet_name, rows=5000, cols=12)

    data = ws.get_all_values()
    if len(data) > 1:
        ts = datetime.now().strftime("%Y%m%d%H%M%S")
        sh.duplicate_sheet(source_sheet_id=ws.id, new_sheet_name=f"backup_{ts}")
        print(f"[✓] Sheets backup 'backup_{ts}' created  ({len(data)-1} rows)")

    ws.clear()
    return ws


def sheets_write_all(ws, db_con: sqlite3.Connection):
    """Full refresh: write all rows from the main DB to the Sheets tab."""
    rows = main_db_all_rows(db_con)
    data = SHEET_HEADER + [
        [
            r["name"], r["category"] or "", r["discount"] or "",
            r["discounts_json"] or "[]", r["partner_url"] or "",
            r["website"] or "",
            r["location"] or "",
            r["latitude"]  if r["latitude"]  is not None else "",
            r["longitude"] if r["longitude"] is not None else "",
            r["added_at"] or "", r["last_modified"] or "", r["crawled_at"] or "",
        ]
        for r in rows
    ]
    # Write in chunks of 1000 to avoid Sheets API payload limits
    ws.update(values=data[:1], range_name="A1")
    for start in range(0, len(data), 1000):
        chunk = data[start:start + 1000]
        ws.update(values=chunk, range_name=f"A{start + 1}")
    print(f"[✓] Sheets updated  ({len(rows)} rows)")


# ══════════════════════════════════════════════════════════════════════════════
# Graceful shutdown
# ══════════════════════════════════════════════════════════════════════════════

class _State:
    aborted = False


def _install_sigint_handler(state: _State):
    original = signal.getsignal(signal.SIGINT)

    def handler(sig, frame):
        if state.aborted:
            print("\n[!] Forced exit.", flush=True)
            signal.signal(signal.SIGINT, original)
            sys.exit(1)
        state.aborted = True
        print(
            "\n\n[!] CTRL-C received – finishing current partner then committing…"
            "\n    (press CTRL-C again to force quit immediately)",
            flush=True,
        )

    signal.signal(signal.SIGINT, handler)


# ══════════════════════════════════════════════════════════════════════════════
# Main run
# ══════════════════════════════════════════════════════════════════════════════

async def run(args):
    from playwright.async_api import async_playwright

    test_mode  = args.test is not None
    test_count = args.test if test_mode else 0

    print("=" * 60)
    print("  Benfica Mais Vantagens – Partner Crawler  (v8)")
    if test_mode:
        print(f"  *** TEST MODE – first {test_count} partners, verbose ***")
    print("=" * 60)

    state = _State()
    _install_sigint_handler(state)

    now = datetime.now().isoformat(timespec="seconds")

    # ── Open databases ────────────────────────────────────────────────────────
    cache_con = cache_db_open(CACHE_DB_FILE)
    main_con  = main_db_open(DB_FILE)

    # Purge expired partner cache entries
    expired_purged = cache_partner_purge_expired(cache_con)
    cached_count   = cache_con.execute("SELECT COUNT(*) FROM partner_cache").fetchone()[0]

    if not test_mode:
        print(f"[*] Cache DB     : {CACHE_DB_FILE}  ({cached_count} entries"
              + (f", {expired_purged} expired purged" if expired_purged else "") + ")")

    # Backup main DB
    if not test_mode:
        backup_tbl = main_db_backup(main_con)
        if backup_tbl:
            print(f"[✓] Main DB backup table: '{backup_tbl}'")

    # ── Google Sheets ─────────────────────────────────────────────────────────
    ws = None
    if GOOGLE_SHEETS_ID and not test_mode:
        print("[*] Connecting to Google Sheets…")
        gc, gspread_mod = _gspread_client(GOOGLE_CREDENTIALS_FILE)
        if gc:
            sh = gc.open_by_key(GOOGLE_SHEETS_ID)
            ws = sheets_backup_and_prepare(sh, gspread_mod, SHEET_NAME)
            print(f"[✓] Sheet tab '{SHEET_NAME}' ready")

    # ── Browser ───────────────────────────────────────────────────────────────
    async with async_playwright() as p:
        browser = await p.chromium.launch(**BROWSER_ARGS)
        context = await browser.new_context(extra_http_headers=BROWSER_HEADERS)

        # Collect partner URLs (from cache if fresh, else scroll)
        if test_mode:
            all_urls = await get_all_partner_urls(context, test_mode=True)
        else:
            cached_urls = cache_url_load(cache_con)
            if cached_urls:
                all_urls = cached_urls
                print(f"[*] URL list from cache  ({len(all_urls)} URLs, "
                      f"TTL {URL_CACHE_TTL_DAYS}d)")
            else:
                all_urls = await get_all_partner_urls(context, test_mode=False)
                cache_url_save(cache_con, all_urls)
                print(f"[*] URL list cached → {CACHE_DB_FILE}")

        if not all_urls:
            print("[!] No partner URLs found. Exiting.")
            await browser.close()
            cache_con.close(); main_con.close()
            sys.exit(1)

        # Apply ordering
        if test_mode:
            all_urls.sort(key=lambda u: u.rstrip("/").split("/")[-1].lower())
            partner_urls = all_urls[:test_count]
            print(f"\n[*] Test mode: {len(partner_urls)} partners "
                  f"(alphabetical, cache bypassed)\n")
        else:
            random.shuffle(all_urls)
            partner_urls = all_urls

        total     = len(partner_urls)
        processed = 0
        stat_new = stat_updated = stat_unchanged = stat_errors = stat_hits = 0
        uncommitted = 0   # partners since last commit

        detail_page = await context.new_page()

        for i, url in enumerate(partner_urls, 1):
            if state.aborted:
                break

            slug = url.rstrip("/").split("/")[-1]

            if test_mode:
                print(f"\n[{i}/{total}] {slug}")
                print(f"    url: {url}")

            # Cache check (bypassed in test mode)
            cached = None if test_mode else cache_partner_get(cache_con, url)

            if cached is not None:
                rows = cached
                stat_hits += 1
                src = "cache"
            else:
                rows = await fetch_partner(detail_page, url, verbose=test_mode)
                src  = "fetch"
                if rows:
                    if not test_mode:
                        cache_partner_set(cache_con, url, rows)
                else:
                    stat_errors += 1
                    src = "error"

                if not state.aborted and not test_mode:
                    await asyncio.sleep(random.uniform(REQUEST_DELAY_MIN, REQUEST_DELAY_MAX))

            processed  += 1
            uncommitted += 1

            # Upsert into main DB
            if rows and not test_mode:
                result = main_db_upsert(main_con, rows, now)
                if   result == "new":       stat_new       += 1
                elif result == "updated":   stat_updated   += 1
                elif result == "unchanged": stat_unchanged += 1

                # Progress label
                status_icon = {"new": "✦", "updated": "↻", "unchanged": "·"}.get(result, "!")
            else:
                result      = "skip"
                status_icon = "-"

            if not test_mode:
                name_label  = rows[0]["name"] if rows else slug
                locs        = len(rows)
                coord_count = sum(1 for r in rows if r.get("latitude")) if rows else 0
                coord_note  = f"  [{coord_count}c]" if coord_count else ""
                print(f"  [{i:4d}/{total}] [{src:5s}] {status_icon}  {name_label}"
                      f"  → {locs} row{'s' if locs != 1 else ''}{coord_note}")

            # Batch commit every DB_COMMIT_EVERY partners
            if not test_mode and uncommitted >= DB_COMMIT_EVERY:
                main_con.commit()
                cache_con.commit()
                uncommitted = 0
                print(f"           ↳ [db] committed  (batch at partner {i})")

        try:
            await detail_page.close()
        except Exception:
            pass
        try:
            await browser.close()
        except Exception:
            pass

    # ── Shutdown ──────────────────────────────────────────────────────────────
    if state.aborted:
        print(f"\n[!] Interrupted after {processed}/{total} partners.")

    if not test_mode:
        print("\n[*] Final commit…")
        main_con.commit()
        cache_con.commit()
        print(f"  [db]    {DB_FILE} committed")

        if ws:
            print("[*] Refreshing Google Sheets…")
            sheets_write_all(ws, main_con)

    main_con.close()
    cache_con.close()

    # ── Summary ───────────────────────────────────────────────────────────────
    print()
    print("=" * 60)
    print(f"  Partners processed  : {processed}/{total}")
    if not test_mode:
        print()
        print(f"  ✦ New               : {stat_new}")
        print(f"  ↻ Updated           : {stat_updated}")
        print(f"  · Unchanged         : {stat_unchanged}")
        print(f"  ! Errors            : {stat_errors}")
        print()
        print(f"  Cache hits          : {stat_hits}")
        print(f"  Expired (purged)    : {expired_purged}")
        print(f"  Main DB             : {DB_FILE}")
        print(f"  Cache DB            : {CACHE_DB_FILE}")
    print("=" * 60)

    if test_mode:
        print("\n[i] If output looks correct, run without --test for the full crawl.")
    elif not GOOGLE_SHEETS_ID:
        print()
        print("[i] Google Sheets disabled (GOOGLE_SHEETS_ID not set).")
        print("    To enable: set GOOGLE_SHEETS_ID, create a service account,")
        print("    save credentials.json and share the sheet with the account e-mail.")


# ══════════════════════════════════════════════════════════════════════════════
# CLI
# ══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(
        description="Crawl the Benfica Mais Vantagens partner list"
    )
    parser.add_argument(
        "--test", nargs="?", const=10, type=int, metavar="N",
        help=(
            "Test mode: process first N partners alphabetically (default N=10). "
            f"Verbose, cache bypassed, listing stops after {TEST_SCROLL_ROUNDS} scrolls."
        ),
    )
    parser.add_argument(
        "--clear-cache", nargs="*", metavar="SLUG",
        help=(
            "Remove entries from the partner cache DB before running. "
            "No arguments → clears ALL entries. "
            "With slugs (e.g. suits-inc parque-dos-monges) → removes only those."
        ),
    )
    parser.add_argument(
        "--clear-urls", action="store_true",
        help="Clear the URL list cache, forcing a fresh listing-page scroll.",
    )
    args = parser.parse_args()

    # Pre-run cache operations (SQLite cache DB)
    if args.clear_urls or args.clear_cache is not None:
        cache_con = cache_db_open(CACHE_DB_FILE)

        if args.clear_urls:
            cache_url_clear(cache_con)
            print(f"[*] URL list cache cleared  ({CACHE_DB_FILE})")

        if args.clear_cache is not None:
            if not args.clear_cache:
                n = cache_partner_clear(cache_con)
                print(f"[*] Partner cache cleared entirely  ({n} entries removed)")
            else:
                n = cache_partner_clear(cache_con, args.clear_cache)
                print(f"[*] Removed {n} cache entries for: {args.clear_cache}")

        cache_con.close()

    asyncio.run(run(args))


if __name__ == "__main__":
    main()
