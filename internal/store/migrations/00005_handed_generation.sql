-- +goose Up
-- Zero leaves pre-upgrade claims on the normal registration path.
ALTER TABLE tasks ADD COLUMN handed_generation bigint NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE tasks DROP COLUMN handed_generation;
