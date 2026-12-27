-- event_addresses: inverted index from address to events. Mirrors Postgres
-- migration 0017, which the SQLite series was missing: ingestion logged
-- "no such table: event_addresses" and address history could not be queried.
CREATE TABLE IF NOT EXISTS event_addresses (
    address   TEXT NOT NULL,
    event_id  TEXT NOT NULL,
    role      TEXT NOT NULL,
    PRIMARY KEY (address, event_id, role)
);

CREATE INDEX IF NOT EXISTS idx_event_addresses_event_id
    ON event_addresses (event_id);
