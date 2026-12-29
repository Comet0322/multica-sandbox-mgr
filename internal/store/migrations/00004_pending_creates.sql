-- +goose Up
-- A service create may commit after its caller loses leadership.
CREATE TABLE pending_creates (
    instance text NOT NULL,
    runtime text NOT NULL,
    intent text NOT NULL,
    PRIMARY KEY (instance, runtime)
);

-- +goose Down
DROP TABLE pending_creates;
