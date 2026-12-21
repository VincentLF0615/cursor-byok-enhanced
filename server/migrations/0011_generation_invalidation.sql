-- Generations (engine Runs) that were cancelled or superseded by a newer
-- generation. Background task completions originating from an invalidated
-- generation must be consumed without starting another model turn.
CREATE TABLE IF NOT EXISTS invalidated_generations (
    run_id TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    invalidated_at_ms INTEGER NOT NULL
);
