CREATE TABLE merchants (
    merchant_id  text PRIMARY KEY,
    last_seq     bigint NOT NULL DEFAULT 0,
    settled      bigint NOT NULL DEFAULT 0,
    held         bigint NOT NULL DEFAULT 0,
    reserve      bigint NOT NULL DEFAULT 0,
    bank_account text,
    currency     text
);

CREATE TABLE session_lease (
    id         int PRIMARY KEY,
    holder     text,
    epoch      bigint NOT NULL,
    since      timestamptz,
    expires_at timestamptz NOT NULL
);
INSERT INTO session_lease VALUES (1, NULL, 0, NULL, '-infinity');
