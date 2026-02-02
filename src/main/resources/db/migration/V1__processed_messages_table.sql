CREATE TABLE processed_messages (
    idempotency_key UUID PRIMARY KEY,
    processed_at TIMESTAMP NOT NULL DEFAULT now()
);