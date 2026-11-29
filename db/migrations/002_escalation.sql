-- Milestone 3: Track search-radius escalation state on requests
ALTER TABLE requests
    ADD COLUMN IF NOT EXISTS escalation_step INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_escalated_at TIMESTAMPTZ NULL;
