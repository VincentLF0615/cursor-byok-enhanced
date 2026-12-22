-- Identifiers persisted by older builds (which hashed display names) and any
-- display-name variants they used. Lookups resolve an alias to the current
-- route-only model_hash so existing conversations keep working.
CREATE TABLE IF NOT EXISTS model_aliases (
    alias_hash TEXT PRIMARY KEY,
    model_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS model_aliases_model_hash ON model_aliases(model_hash);
