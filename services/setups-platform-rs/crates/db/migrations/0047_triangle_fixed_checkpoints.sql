CREATE TABLE triangle_fixed_checkpoints (
    algorithm_id text NOT NULL CHECK (algorithm_id IN ('triangles_bullish','triangles_bearish')),
    algorithm_version text NOT NULL CHECK (algorithm_version = '1'),
    venue text NOT NULL CHECK (octet_length(venue) BETWEEN 1 AND 128),
    instrument text NOT NULL CHECK (octet_length(instrument) BETWEEN 1 AND 128),
    generation bigint NOT NULL CHECK (generation > 0),
    next_open bigint NOT NULL CHECK (next_open % 60 = 0),
    checkpoint bytea NOT NULL CHECK (octet_length(checkpoint) BETWEEN 45 AND 33554476),
    PRIMARY KEY (algorithm_id, algorithm_version, venue, instrument)
);
