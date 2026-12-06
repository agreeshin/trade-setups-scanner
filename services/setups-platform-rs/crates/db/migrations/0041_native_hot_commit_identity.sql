-- One immutable attribution row per successful native hot generation.
-- Not scientific/source evidence; never backfill from successor metadata.
create table adaptive_native_hot_commit_identity (
    generation_id bigint primary key check (generation_id > 0),
    owner_id text not null,
    slot_id bigint not null check (slot_id > 0),
    predecessor_id bigint not null check (predecessor_id > 0 and predecessor_id <> generation_id),
    control_revision bigint not null check (control_revision > 0),
    epoch_revision bigint not null check (epoch_revision > 0),
    paid_token bigint not null check (paid_token > 0),
    paid_attempt integer not null check (paid_attempt > 0),
    paid_deadline_unix bigint not null,
    preparation_frontier bigint not null check (preparation_frontier >= 60 and preparation_frontier % 60 = 0),
    publication_watermark bigint not null check (publication_watermark >= preparation_frontier and publication_watermark % 60 = 0),
    intent_hash text not null check (intent_hash ~ '^[0-9a-f]{64}$'),
    epoch_hash text not null check (epoch_hash ~ '^[0-9a-f]{64}$'),
    scope_hash text not null check (scope_hash ~ '^[0-9a-f]{64}$'),
    initializer_hash text not null check (initializer_hash ~ '^[0-9a-f]{64}$'),
    cohort_hash text not null check (cohort_hash ~ '^[0-9a-f]{64}$')
);
