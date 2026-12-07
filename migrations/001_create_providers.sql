CREATE TABLE IF NOT EXISTS providers (
    id UUID PRIMARY KEY,
    name VARCHAR(100) NOT NULL UNIQUE,
    status VARCHAR(20) NOT NULL,
    routing_weight INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_provider_status
        CHECK (status IN ('ACTIVE', 'INACTIVE')),

    CONSTRAINT chk_provider_weight
        CHECK (routing_weight >= 0)
);
