-- RaktSetu PostgreSQL Schema
-- Requires PostgreSQL 15+ with PostGIS extension

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS hospitals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    location GEOGRAPHY(POINT, 4326) NOT NULL
);

CREATE TABLE IF NOT EXISTS blood_banks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    location GEOGRAPHY(POINT, 4326) NOT NULL
);

CREATE TABLE IF NOT EXISTS donors (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    blood_group TEXT NOT NULL CHECK (blood_group IN ('O-', 'O+', 'A-', 'A+', 'B-', 'B+', 'AB-', 'AB+')),
    last_donation_at TIMESTAMPTZ NULL,
    location GEOGRAPHY(POINT, 4326) NOT NULL,
    available BOOLEAN NOT NULL DEFAULT TRUE,
    phone TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS blood_units (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bank_id UUID NOT NULL REFERENCES blood_banks(id),
    blood_group TEXT NOT NULL CHECK (blood_group IN ('O-', 'O+', 'A-', 'A+', 'B-', 'B+', 'AB-', 'AB+')),
    component TEXT NOT NULL CHECK (component IN ('whole_blood', 'red_cells', 'platelets', 'plasma')),
    collected_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'reserved', 'used', 'expired'))
);

CREATE TABLE IF NOT EXISTS requests (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hospital_id UUID NOT NULL REFERENCES hospitals(id),
    blood_group TEXT NOT NULL CHECK (blood_group IN ('O-', 'O+', 'A-', 'A+', 'B-', 'B+', 'AB-', 'AB+')),
    units_needed INT NOT NULL CHECK (units_needed > 0),
    units_remaining INT NOT NULL CHECK (units_remaining >= 0),
    urgency TEXT NOT NULL CHECK (urgency IN ('critical', 'high', 'routine')),
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'matching', 'partially_fulfilled', 'fulfilled', 'cancelled', 'expired')),
    escalation_step INT NOT NULL DEFAULT 0,
    last_escalated_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS request_matches (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id UUID NOT NULL REFERENCES requests(id),
    donor_id UUID NULL REFERENCES donors(id),
    unit_id UUID NULL REFERENCES blood_units(id),
    source TEXT NOT NULL CHECK (source IN ('bank', 'donor')),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'confirmed', 'completed', 'cancelled', 'declined')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic TEXT NOT NULL,
    key TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ NULL
);

CREATE TABLE IF NOT EXISTS audit_log (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    entity TEXT NOT NULL,
    entity_id UUID NOT NULL,
    action TEXT NOT NULL,
    actor TEXT NOT NULL,
    at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    details JSONB NULL
);

-- Indexes for operational queries
CREATE INDEX IF NOT EXISTS idx_donors_location ON donors USING GIST (location);
CREATE INDEX IF NOT EXISTS idx_donors_blood_group_available ON donors (blood_group, available);
CREATE INDEX IF NOT EXISTS idx_blood_units_lookup ON blood_units (bank_id, blood_group, status, expires_at);
CREATE INDEX IF NOT EXISTS idx_requests_status_created ON requests (status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_request_matches_request ON request_matches (request_id);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_audit_entity ON audit_log (entity, entity_id, at DESC);
