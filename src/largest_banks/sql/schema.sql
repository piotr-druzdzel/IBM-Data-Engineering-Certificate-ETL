-- The clean tables are replaced as a whole by every run. The run log keeps its history.

CREATE TABLE IF NOT EXISTS bank (
    bank      TEXT PRIMARY KEY,
    name      TEXT NOT NULL,
    region    TEXT NOT NULL,
    currency  TEXT NOT NULL                 -- in which the bank publishes its accounts
) STRICT;

CREATE TABLE IF NOT EXISTS bank_list (
    year                INTEGER PRIMARY KEY,
    balance_sheet_date  TEXT NOT NULL,
    source              TEXT NOT NULL,
    revision            INTEGER NOT NULL,   -- of the Wikipedia article
    saved               TEXT NOT NULL       -- when that revision was saved
) STRICT;

CREATE TABLE IF NOT EXISTS position (
    year           INTEGER NOT NULL REFERENCES bank_list,
    rank           INTEGER NOT NULL,
    bank           TEXT NOT NULL REFERENCES bank,
    assets_usd_bn  REAL NOT NULL CHECK (assets_usd_bn > 0),
    assets_own_bn  REAL NOT NULL CHECK (assets_own_bn > 0),   -- in the bank's own currency
    PRIMARY KEY (year, rank),
    UNIQUE (year, bank)
) STRICT;

CREATE TABLE IF NOT EXISTS exchange_rate (
    year           INTEGER NOT NULL REFERENCES bank_list,
    currency       TEXT NOT NULL,
    units_per_usd  REAL NOT NULL CHECK (units_per_usd > 0),   -- on the balance-sheet date
    PRIMARY KEY (year, currency)
) STRICT;

CREATE TABLE IF NOT EXISTS reported_total (
    bank                TEXT NOT NULL REFERENCES bank,
    balance_sheet_date  TEXT NOT NULL,
    amount_bn           REAL NOT NULL,      -- in the bank's own currency
    source              TEXT NOT NULL,
    PRIMARY KEY (bank, balance_sheet_date)
) STRICT;

CREATE TABLE IF NOT EXISTS year_end_page (
    year           INTEGER PRIMARY KEY,
    shows          INTEGER NOT NULL REFERENCES bank_list,     -- the list on the page
    column_header  TEXT NOT NULL,           -- of the figures, as written by the editors
    revision       INTEGER NOT NULL,
    saved          TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS year_end_position (
    year           INTEGER NOT NULL REFERENCES year_end_page,
    rank           INTEGER NOT NULL,
    bank           TEXT NOT NULL REFERENCES bank,
    assets_usd_bn  REAL NOT NULL,
    PRIMARY KEY (year, rank),
    UNIQUE (year, bank)
) STRICT;

CREATE TABLE IF NOT EXISTS run (
    run          INTEGER PRIMARY KEY,
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    status       TEXT NOT NULL CHECK (status IN ('running', 'ok', 'failed')),
    message      TEXT
) STRICT;

CREATE TABLE IF NOT EXISTS run_rows (
    run         INTEGER NOT NULL REFERENCES run,
    table_name  TEXT NOT NULL,
    rows        INTEGER NOT NULL,
    PRIMARY KEY (run, table_name)
) STRICT;
