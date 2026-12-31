CREATE TABLE IF NOT EXISTS links (
    code       TEXT PRIMARY KEY,
    payload    TEXT NOT NULL,
    generation INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS active (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    username   TEXT NOT NULL,
    generation INTEGER NOT NULL
);
