"""Resumable crawler for everyspec.com/library.php.

Pipeline:
    1. Seed queue with https://everyspec.com/library.php
    2. For each 'index' URL: fetch, cache HTML, extract sub-index and detail links,
       discover categories, push them to the queue.
    3. For each 'detail' URL: fetch, cache HTML, parse document metadata into
       `documents` / `document_categories` / `document_attributes` / `document_links`.
    4. Loop until the queue is empty. Safe to Ctrl-C and re-run — state lives in SQLite.

PDFs are NOT downloaded (we only record pdf_url). Politeness: configurable delay,
single-thread, honours robots.txt.

Usage:
    python scraper.py --db everyspec.db --delay 1.5
    python scraper.py --db everyspec.db --reparse          # re-run parsers on cached HTML
    python scraper.py --db everyspec.db --max-pages 50     # smoke test
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sqlite3
import sys
import time
import urllib.parse as urlparse
import urllib.robotparser as robotparser
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

import requests
from bs4 import BeautifulSoup
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

LOG = logging.getLogger("everyspec")

BASE = "https://everyspec.com"
SEED_URL = f"{BASE}/library.php"
USER_AGENT = (
    "everyspec-metadata-scraper/0.1 "
    "(+contact: set your email here; respects robots.txt; no PDF downloads)"
)

# library.php links to category landing pages; detail pages live under /specs/, /view/,
# or similar. We classify URLs by pattern; anything under everyspec.com stays in scope.
DETAIL_PATH_RE = re.compile(r"/(?:specs|view|doc|standards)/", re.I)
INDEX_PATH_RE = re.compile(r"/(?:library|section|category|index)\.php", re.I)
DOC_NUMBER_RE = re.compile(
    r"\b((?:MIL|DOD|FED|JAN|AN|MS|NAS|NASA|FAA|SAE|ASTM|ISO|ANSI|IEEE|AIA|AMS|"
    r"AIAA|ARP|A-A|QPL|QML|TT|V|W|Z)-[A-Z0-9\-]+)\b"
)


# --------------------------------------------------------------------------- DB

def open_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    schema = (Path(__file__).parent / "schema.sql").read_text()
    conn.executescript(schema)
    return conn


def upsert_category(
    conn: sqlite3.Connection, name: str, url: str | None, parent_id: int | None
) -> int:
    cur = conn.cursor()
    row = cur.execute(
        "SELECT id FROM categories WHERE name = ? AND IFNULL(parent_id,0) = IFNULL(?,0)",
        (name, parent_id),
    ).fetchone()
    if row:
        return row["id"]
    path = name
    if parent_id is not None:
        parent_path = cur.execute(
            "SELECT path FROM categories WHERE id = ?", (parent_id,)
        ).fetchone()["path"]
        path = f"{parent_path} / {name}"
    cur.execute(
        "INSERT INTO categories(parent_id, name, url, path) VALUES (?,?,?,?)",
        (parent_id, name, url, path),
    )
    return cur.lastrowid


def enqueue(
    conn: sqlite3.Connection,
    url: str,
    kind: str,
    parent_url: str | None = None,
    depth: int = 0,
) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO crawl_queue(url, kind, parent_url, depth) "
        "VALUES (?,?,?,?)",
        (url, kind, parent_url, depth),
    )


def mark_queue(conn: sqlite3.Connection, url: str, status: str, err: str | None = None) -> None:
    conn.execute(
        "UPDATE crawl_queue SET status=?, last_error=?, finished_at=datetime('now'), "
        "retries = retries + CASE WHEN ?='failed' THEN 1 ELSE 0 END "
        "WHERE url=?",
        (status, err, status, url),
    )


# ---------------------------------------------------------------------- FETCH

class Fetcher:
    def __init__(self, delay: float, robots: robotparser.RobotFileParser) -> None:
        self.delay = delay
        self.robots = robots
        self.session = requests.Session()
        self.session.headers["User-Agent"] = USER_AGENT
        self._last_fetch = 0.0

    def allowed(self, url: str) -> bool:
        return self.robots.can_fetch(USER_AGENT, url)

    @retry(
        reraise=True,
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=2, min=2, max=30),
        retry=retry_if_exception_type((requests.ConnectionError, requests.Timeout)),
    )
    def _get(self, url: str) -> requests.Response:
        gap = self.delay - (time.monotonic() - self._last_fetch)
        if gap > 0:
            time.sleep(gap)
        self._last_fetch = time.monotonic()
        return self.session.get(url, timeout=30)

    def fetch(self, conn: sqlite3.Connection, url: str) -> tuple[int, str | None]:
        row = conn.execute(
            "SELECT http_status, html FROM raw_pages WHERE url=?", (url,)
        ).fetchone()
        if row and row["http_status"] == 200 and row["html"]:
            return 200, row["html"]

        resp = self._get(url)
        html = resp.text if "text/html" in resp.headers.get("Content-Type", "") else None
        conn.execute(
            "INSERT OR REPLACE INTO raw_pages(url, http_status, content_type, html, fetched_at, etag, last_modified) "
            "VALUES (?,?,?,?,datetime('now'),?,?)",
            (
                url,
                resp.status_code,
                resp.headers.get("Content-Type"),
                html,
                resp.headers.get("ETag"),
                resp.headers.get("Last-Modified"),
            ),
        )
        return resp.status_code, html


# ---------------------------------------------------------------------- PARSE

@dataclass
class ParsedDoc:
    url: str
    doc_number: str | None = None
    doc_prefix: str | None = None
    revision: str | None = None
    title: str | None = None
    status: str | None = None
    date_issued: str | None = None
    date_revised: str | None = None
    superseded_by: str | None = None
    supersedes: str | None = None
    agency: str | None = None
    fsc: str | None = None
    fsg: str | None = None
    scope: str | None = None
    pdf_url: str | None = None
    pdf_size: str | None = None
    page_count: int | None = None
    letter_index: str | None = None
    categories: list[str] = field(default_factory=list)
    attributes: dict[str, str] = field(default_factory=dict)
    links: list[tuple[str, str]] = field(default_factory=list)  # (relation, doc_number)
    pdfs: list[tuple[str, str]] = field(default_factory=list)   # (pdf_url, label)


def in_scope(url: str) -> bool:
    try:
        p = urlparse.urlparse(url)
    except ValueError:
        return False
    return p.netloc.endswith("everyspec.com")


def normalize(url: str, base: str) -> str:
    absu = urlparse.urljoin(base, url.strip())
    # drop fragment
    parsed = urlparse.urlparse(absu)
    return parsed._replace(fragment="").geturl()


def classify_link(url: str) -> str | None:
    """Return 'detail' | 'index' | None."""
    p = urlparse.urlparse(url)
    if not p.netloc.endswith("everyspec.com"):
        return None
    path = p.path.lower()
    if path.endswith(".pdf"):
        return None
    if DETAIL_PATH_RE.search(path):
        return "detail"
    if INDEX_PATH_RE.search(path):
        return "index"
    # heuristic: links like /MIL-STD-810H/ or /specs/mil-std-810h.html
    if re.search(r"/[A-Z]{2,4}-[A-Z0-9\-]+/?$", p.path):
        return "detail"
    return None


def parse_index(html: str, base_url: str) -> list[tuple[str, str, str]]:
    """Return list of (child_url, kind, anchor_text) found on an index page."""
    soup = BeautifulSoup(html, "lxml")
    out: list[tuple[str, str, str]] = []
    for a in soup.find_all("a", href=True):
        href = normalize(a["href"], base_url)
        kind = classify_link(href)
        if not kind:
            continue
        text = " ".join(a.get_text(" ", strip=True).split())
        out.append((href, kind, text))
    return out


def parse_detail(html: str, url: str) -> ParsedDoc:
    soup = BeautifulSoup(html, "lxml")
    doc = ParsedDoc(url=url)

    # Title: most everyspec detail pages put the doc number + title in <h1> or <title>.
    h1 = soup.find(["h1", "h2"])
    title_text = h1.get_text(" ", strip=True) if h1 else (soup.title.string if soup.title else "")
    title_text = " ".join((title_text or "").split())

    m = DOC_NUMBER_RE.search(title_text)
    if m:
        doc.doc_number = m.group(1)
        prefix = re.match(r"([A-Z]{2,5}(?:-[A-Z]{1,4})?)", doc.doc_number)
        if prefix:
            doc.doc_prefix = prefix.group(1)
        rev = re.search(r"(?:Rev(?:ision)?\.?\s*|-)([A-Z])$", doc.doc_number)
        if rev:
            doc.revision = rev.group(1)
    doc.title = title_text.replace(doc.doc_number, "").strip(" -:—") if doc.doc_number else title_text

    # Key/value rows: everyspec uses tables or "Label: value" lines.
    label_map = {
        "status": "status",
        "document status": "status",
        "date": "date_issued",
        "issue date": "date_issued",
        "revision date": "date_revised",
        "superseded by": "superseded_by",
        "supersedes": "supersedes",
        "agency": "agency",
        "custodian": "agency",
        "fsc": "fsc",
        "fsg": "fsg",
        "pages": "page_count",
        "page count": "page_count",
        "file size": "pdf_size",
        "scope": "scope",
        "abstract": "scope",
        "description": "scope",
    }

    def record(label: str, value: str) -> None:
        key = label.strip().rstrip(":").lower()
        value = value.strip()
        if not value:
            return
        field_name = label_map.get(key)
        if field_name:
            if field_name == "page_count":
                num = re.search(r"\d+", value)
                if num:
                    setattr(doc, field_name, int(num.group()))
            else:
                setattr(doc, field_name, value)
        doc.attributes[key] = value

    # table rows
    for tr in soup.find_all("tr"):
        cells = tr.find_all(["th", "td"])
        if len(cells) == 2:
            record(cells[0].get_text(" ", strip=True), cells[1].get_text(" ", strip=True))

    # "Label: value" paragraphs
    for p in soup.find_all(["p", "li", "div"]):
        text = p.get_text(" ", strip=True)
        if ":" in text and len(text) < 500:
            label, _, value = text.partition(":")
            if label.strip().lower() in label_map:
                record(label, value)

    # Breadcrumbs / category trail
    crumbs = soup.select("nav.breadcrumb a, .breadcrumb a, #breadcrumbs a")
    doc.categories = [c.get_text(" ", strip=True) for c in crumbs if c.get_text(strip=True)]

    # PDF links: capture every .pdf anchor (primary + amendments/revisions).
    seen_pdfs: set[str] = set()
    for a in soup.find_all("a", href=re.compile(r"\.pdf($|\?)", re.I)):
        pdf_url = normalize(a["href"], url)
        if pdf_url in seen_pdfs:
            continue
        seen_pdfs.add(pdf_url)
        label = " ".join(a.get_text(" ", strip=True).split()) or None
        doc.pdfs.append((pdf_url, label))
    if doc.pdfs:
        doc.pdf_url = doc.pdfs[0][0]

    # cross-references
    for rel, attr in (("superseded_by", doc.superseded_by), ("supersedes", doc.supersedes)):
        if attr:
            for m in DOC_NUMBER_RE.finditer(attr):
                doc.links.append((rel, m.group(1)))

    # letter-index bucket from URL, e.g. /library.php?letter=M
    q = urlparse.parse_qs(urlparse.urlparse(url).query)
    if "letter" in q:
        doc.letter_index = q["letter"][0].upper()

    return doc


# ------------------------------------------------------------------- PERSIST

def persist_doc(conn: sqlite3.Connection, doc: ParsedDoc) -> None:
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO documents(
            url, doc_number, doc_prefix, revision, title, status,
            date_issued, date_revised, superseded_by, supersedes,
            agency, fsc, fsg, scope, pdf_url, pdf_size, page_count,
            letter_index, extra_json, last_updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,datetime('now'))
        ON CONFLICT(url) DO UPDATE SET
            doc_number=excluded.doc_number,
            doc_prefix=excluded.doc_prefix,
            revision=excluded.revision,
            title=excluded.title,
            status=excluded.status,
            date_issued=excluded.date_issued,
            date_revised=excluded.date_revised,
            superseded_by=excluded.superseded_by,
            supersedes=excluded.supersedes,
            agency=excluded.agency,
            fsc=excluded.fsc,
            fsg=excluded.fsg,
            scope=excluded.scope,
            pdf_url=excluded.pdf_url,
            pdf_size=excluded.pdf_size,
            page_count=excluded.page_count,
            letter_index=excluded.letter_index,
            extra_json=excluded.extra_json,
            last_updated_at=datetime('now')
        """,
        (
            doc.url, doc.doc_number, doc.doc_prefix, doc.revision, doc.title, doc.status,
            doc.date_issued, doc.date_revised, doc.superseded_by, doc.supersedes,
            doc.agency, doc.fsc, doc.fsg, doc.scope, doc.pdf_url, doc.pdf_size,
            doc.page_count, doc.letter_index,
            json.dumps(doc.attributes, ensure_ascii=False) if doc.attributes else None,
        ),
    )
    doc_id = cur.execute("SELECT id FROM documents WHERE url=?", (doc.url,)).fetchone()["id"]

    # category chain
    parent_id = None
    for name in doc.categories:
        parent_id = upsert_category(conn, name, None, parent_id)
        conn.execute(
            "INSERT OR IGNORE INTO document_categories(document_id, category_id) VALUES (?,?)",
            (doc_id, parent_id),
        )

    # free-form attributes
    for k, v in doc.attributes.items():
        conn.execute(
            "INSERT OR REPLACE INTO document_attributes(document_id, key, value) VALUES (?,?,?)",
            (doc_id, k, v),
        )

    # links
    for rel, num in doc.links:
        conn.execute(
            "INSERT OR IGNORE INTO document_links(src_document_id, dst_doc_number, relation) "
            "VALUES (?,?,?)",
            (doc_id, num, rel),
        )

    # all PDF URLs seen on the page
    for pdf_url, label in doc.pdfs:
        conn.execute(
            "INSERT OR REPLACE INTO document_pdfs(document_id, pdf_url, label) VALUES (?,?,?)",
            (doc_id, pdf_url, label),
        )


# ------------------------------------------------------------------- DRIVER

def load_robots() -> robotparser.RobotFileParser:
    rp = robotparser.RobotFileParser()
    rp.set_url(f"{BASE}/robots.txt")
    try:
        rp.read()
    except Exception as e:
        LOG.warning("robots.txt unreachable (%s); defaulting to allow-all within %s", e, BASE)
    return rp


def crawl(conn: sqlite3.Connection, fetcher: Fetcher, max_pages: int | None) -> None:
    enqueue(conn, SEED_URL, "index")
    conn.commit()
    processed = 0

    while True:
        row = conn.execute(
            "SELECT url, kind, depth FROM crawl_queue "
            "WHERE status='pending' AND retries < 3 "
            "ORDER BY depth, queued_at LIMIT 1"
        ).fetchone()
        if not row:
            break

        url, kind, depth = row["url"], row["kind"], row["depth"]
        if not in_scope(url) or not fetcher.allowed(url):
            mark_queue(conn, url, "skipped", "out-of-scope or robots-disallowed")
            conn.commit()
            continue

        try:
            status, html = fetcher.fetch(conn, url)
            if status != 200 or not html:
                mark_queue(conn, url, "failed", f"HTTP {status}")
                conn.commit()
                continue

            if kind == "index":
                for child_url, child_kind, _ in parse_index(html, url):
                    enqueue(conn, child_url, child_kind, parent_url=url, depth=depth + 1)
            elif kind == "detail":
                doc = parse_detail(html, url)
                persist_doc(conn, doc)

            mark_queue(conn, url, "done")
            conn.commit()
            processed += 1
            LOG.info("[%d] %s %s", processed, kind, url)

            if max_pages is not None and processed >= max_pages:
                LOG.info("Reached --max-pages=%d; stopping.", max_pages)
                break
        except Exception as e:  # noqa: BLE001
            LOG.exception("error on %s", url)
            mark_queue(conn, url, "failed", str(e)[:500])
            conn.commit()


def reparse(conn: sqlite3.Connection) -> None:
    """Re-run parsers on every cached page; useful after tweaking selectors."""
    rows = conn.execute(
        "SELECT r.url, q.kind, r.html FROM raw_pages r "
        "JOIN crawl_queue q ON q.url = r.url "
        "WHERE r.http_status = 200 AND r.html IS NOT NULL"
    ).fetchall()
    for r in rows:
        if r["kind"] == "detail":
            persist_doc(conn, parse_detail(r["html"], r["url"]))
        elif r["kind"] == "index":
            for child_url, child_kind, _ in parse_index(r["html"], r["url"]):
                enqueue(conn, child_url, child_kind, parent_url=r["url"])
    conn.commit()
    LOG.info("Re-parsed %d cached pages.", len(rows))


def main(argv: Iterable[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", type=Path, default=Path("everyspec.db"))
    ap.add_argument("--delay", type=float, default=1.5, help="seconds between requests")
    ap.add_argument("--max-pages", type=int, default=None, help="stop after N processed pages")
    ap.add_argument("--reparse", action="store_true", help="re-parse cached HTML only")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    conn = open_db(args.db)
    try:
        if args.reparse:
            reparse(conn)
        else:
            robots = load_robots()
            fetcher = Fetcher(delay=args.delay, robots=robots)
            crawl(conn, fetcher, args.max_pages)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
