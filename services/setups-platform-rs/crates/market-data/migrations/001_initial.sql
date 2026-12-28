CREATE TABLE exchanges (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE instruments (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    exchange_id integer NOT NULL REFERENCES exchanges(id),
    category text NOT NULL,
    symbol text NOT NULL,
    status text NOT NULL DEFAULT 'active',
    listed_at timestamptz,
    delisted_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT instruments_identity_unique UNIQUE (exchange_id, category, symbol)
);

CREATE TABLE candles (
    instrument_id integer NOT NULL REFERENCES instruments(id),
    open_time timestamptz NOT NULL,
    open numeric NOT NULL,
    high numeric NOT NULL,
    low numeric NOT NULL,
    close numeric NOT NULL,
    volume numeric NOT NULL,
    quote_turnover numeric NOT NULL,
    source text NOT NULL DEFAULT 'bybit',
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_id, open_time)
) PARTITION BY RANGE (open_time);

CREATE TABLE candle_conflicts (
    id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id integer NOT NULL REFERENCES instruments(id),
    open_time timestamptz NOT NULL,
    existing_record jsonb NOT NULL,
    incoming_record jsonb NOT NULL,
    detected_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT candle_conflicts_unique UNIQUE (instrument_id, open_time)
);
