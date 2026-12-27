-- postgres runs this the first time it starts

-- one row for every raw file. status: pending -> processing -> done / failed
CREATE TABLE IF NOT EXISTS batches (
    batch_id     TEXT PRIMARY KEY,
    source       TEXT NOT NULL,          -- news, prices, inflation or csv
    file_path    TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending',
    attempts     INTEGER NOT NULL DEFAULT 0,
    rows_written INTEGER NOT NULL DEFAULT 0,
    error        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- clean headlines (only our 5 topics)
CREATE TABLE IF NOT EXISTS news (
    source       TEXT NOT NULL,
    article_id   TEXT NOT NULL,
    headline     TEXT NOT NULL,
    summary      TEXT,
    publisher    TEXT,
    url          TEXT,
    topic        TEXT NOT NULL,          -- economy, gold, inflation, crypto, tech
    published_at TIMESTAMPTZ NOT NULL,
    batch_id     TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, article_id)          -- same article can't be saved twice
);

-- one row per asset per price update
CREATE TABLE IF NOT EXISTS prices (
    asset        TEXT NOT NULL,          -- Bitcoin, Ethereum, Solana, Gold
    price_usd    DOUBLE PRECISION NOT NULL,
    change_24h   DOUBLE PRECISION,
    move_level   TEXT,                   -- calm, moving, big move
    price_time   TIMESTAMPTZ NOT NULL,
    batch_id     TEXT,
    UNIQUE (asset, price_time)
);

-- yearly inflation from world bank
CREATE TABLE IF NOT EXISTS inflation (
    country       TEXT NOT NULL,
    year          INTEGER NOT NULL,
    inflation_pct DOUBLE PRECISION NOT NULL,
    batch_id      TEXT,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (country, year)
);
