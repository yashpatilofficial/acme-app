-- +goose Up
CREATE TABLE item_audit (
    item_id     BIGINT      PRIMARY KEY,
    name        TEXT        NOT NULL,
    quantity    INTEGER     NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    producer    TEXT        NOT NULL
);

-- +goose Down
DROP TABLE item_audit;
