# everyspec.com scraper

Resumable crawler that walks `https://everyspec.com/library.php`, discovers
category pages and specification detail pages, and stores all metadata in a
SQLite database. **PDF files are not downloaded** — only their URLs are recorded.

## Install

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Run

```bash
# Full crawl (polite: 1.5s between requests, single thread)
python scraper.py --db everyspec.db --delay 1.5

# Smoke test: stop after 50 pages
python scraper.py --db everyspec.db --max-pages 50 -v

# Tweaked selectors? Re-parse cached HTML without re-fetching.
python scraper.py --db everyspec.db --reparse
```

The crawl is **resumable** — progress is persisted after every page, so you can
Ctrl-C and re-run. `raw_pages` caches the HTML, so re-parsing is free.

## Schema

See `schema.sql`. Highlights:

| table | purpose |
|---|---|
| `raw_pages` | cached HTML for every URL we fetched |
| `crawl_queue` | frontier + per-URL status (pending / done / failed / skipped) |
| `categories` | hierarchical category tree (parent_id + denormalised `path`) |
| `documents` | one row per spec: number, title, status, dates, agency, FSC/FSG, PDF url, ... |
| `document_categories` | many-to-many doc ↔ category |
| `document_attributes` | free-form key/value pairs (future-proof against new fields) |
| `document_links` | cross-refs (supersedes / superseded_by / references / related) |
| `document_pdfs` | every PDF link found on the page (primary + revisions / amendments) |

## Sample queries

```sql
-- All MIL-STDs, newest first
SELECT doc_number, title, date_issued, status
FROM documents
WHERE doc_prefix = 'MIL-STD'
ORDER BY date_issued DESC;

-- Category tree with doc counts
SELECT c.path, COUNT(dc.document_id) AS docs
FROM categories c LEFT JOIN document_categories dc ON dc.category_id = c.id
GROUP BY c.id ORDER BY docs DESC;

-- Docs missing a PDF url (parser likely needs a tweak)
SELECT url FROM documents WHERE pdf_url IS NULL;
```

## Notes & caveats

- **Selectors are a best-effort baseline.** everyspec.com's markup isn't
  documented; after your first smoke run, inspect a few rows in
  `document_attributes` and tighten `parse_detail()` in `scraper.py` if you see
  fields landing in `attributes` that should be promoted to typed columns. Then
  re-run with `--reparse` — no re-fetching needed.
- Honours `robots.txt` (falls back to allow-all on `everyspec.com` if the file
  is unreachable).
- Set a real contact email in the `USER_AGENT` constant before running at
  scale — it's good manners and helps the site operator reach you if there's a
  problem.
- The sandbox that produced this code can't reach everyspec.com (host
  allowlist), so the scraper hasn't been end-to-end tested against the live
  site. Run the smoke test (`--max-pages 50 -v`) first and report back any
  parse misses.
