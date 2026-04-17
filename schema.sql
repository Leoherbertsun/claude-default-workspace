-- SQLite schema for everyspec.com scrape.
-- All classification dimensions (category path, doc-number prefix, status, agency,
-- FSC/FSG, letter index, etc.) are preserved so the data can be re-sliced later.

PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- Raw HTML cache; lets us re-parse without re-hitting the network.
CREATE TABLE IF NOT EXISTS raw_pages (
    url           TEXT PRIMARY KEY,
    http_status   INTEGER,
    content_type  TEXT,
    html          BLOB,
    fetched_at    TEXT NOT NULL DEFAULT (datetime('now')),
    etag          TEXT,
    last_modified TEXT
);

-- Crawl frontier. Kind = 'index' (a listing page) | 'detail' (a doc page).
CREATE TABLE IF NOT EXISTS crawl_queue (
    url         TEXT PRIMARY KEY,
    kind        TEXT NOT NULL,
    parent_url  TEXT,
    depth       INTEGER NOT NULL DEFAULT 0,
    status      TEXT NOT NULL DEFAULT 'pending', -- pending | done | failed | skipped
    retries     INTEGER NOT NULL DEFAULT 0,
    last_error  TEXT,
    queued_at   TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_crawl_queue_status ON crawl_queue(status);

-- Hierarchical category tree (MIL-STD > Environmental, FED-STD > ..., etc.).
CREATE TABLE IF NOT EXISTS categories (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    parent_id  INTEGER REFERENCES categories(id) ON DELETE CASCADE,
    name       TEXT NOT NULL,
    slug       TEXT,
    url        TEXT UNIQUE,
    path       TEXT,   -- denormalised "Parent / Child / Grandchild" for quick filtering
    UNIQUE(parent_id, name)
);
CREATE INDEX IF NOT EXISTS idx_categories_parent ON categories(parent_id);

-- One row per specification document.
CREATE TABLE IF NOT EXISTS documents (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    url                TEXT NOT NULL UNIQUE,     -- detail page URL on everyspec.com
    doc_number         TEXT,                     -- e.g. "MIL-STD-810H"
    doc_prefix         TEXT,                     -- e.g. "MIL-STD"
    revision           TEXT,                     -- e.g. "H", "Rev A"
    title              TEXT,
    status             TEXT,                     -- active / inactive / cancelled / superseded / draft
    date_issued        TEXT,
    date_revised       TEXT,
    superseded_by      TEXT,
    supersedes         TEXT,
    agency             TEXT,                     -- DoD, NASA, FAA, ...
    fsc                TEXT,                     -- Federal Supply Class
    fsg                TEXT,                     -- Federal Supply Group
    scope              TEXT,                     -- long description / abstract
    pdf_url            TEXT,                     -- link to PDF (not downloaded)
    pdf_size           TEXT,
    page_count         INTEGER,
    letter_index       TEXT,                     -- A-Z index bucket, if any
    extra_json         TEXT,                     -- JSON blob for any extra key/value pairs
    first_seen_at      TEXT NOT NULL DEFAULT (datetime('now')),
    last_updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_documents_doc_number ON documents(doc_number);
CREATE INDEX IF NOT EXISTS idx_documents_prefix    ON documents(doc_prefix);
CREATE INDEX IF NOT EXISTS idx_documents_status    ON documents(status);

-- Many-to-many: a doc can appear in multiple categories.
CREATE TABLE IF NOT EXISTS document_categories (
    document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    category_id INTEGER NOT NULL REFERENCES categories(id) ON DELETE CASCADE,
    PRIMARY KEY (document_id, category_id)
);

-- Free-form key/value attributes captured from detail pages (future-proofing
-- against new fields we haven't modelled yet).
CREATE TABLE IF NOT EXISTS document_attributes (
    document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    key         TEXT NOT NULL,
    value       TEXT,
    PRIMARY KEY (document_id, key)
);

-- Cross-references between docs (supersedes, referenced, related).
CREATE TABLE IF NOT EXISTS document_links (
    src_document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    dst_doc_number  TEXT NOT NULL,
    relation        TEXT NOT NULL,  -- supersedes | superseded_by | references | related
    PRIMARY KEY (src_document_id, dst_doc_number, relation)
);

-- Every PDF link found on a detail page (covers revision history, amendments).
CREATE TABLE IF NOT EXISTS document_pdfs (
    document_id INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    pdf_url     TEXT NOT NULL,
    label       TEXT,    -- anchor text, e.g. "MIL-STD-810H (2019)" or "Change 1"
    PRIMARY KEY (document_id, pdf_url)
);
