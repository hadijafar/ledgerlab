CREATE TABLE dead_letter_event (
 id UUID PRIMARY KEY,
 original_topic TEXT NOT NULL,
 payload TEXT NOT NULL,
 error_message TEXT,
 received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
