CREATE TABLE consumed_event (
 consumer_name TEXT NOT NULL,
 event_id UUID NOT NULL,
 event_type TEXT NOT NULL,
 aggregate_id UUID NOT NULL,
 processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 PRIMARY KEY (consumer_name, event_id)
);
