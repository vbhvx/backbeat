-- Receiver side: the idempotent-consumer table. Lives in the RECEIVER's database.
CREATE TABLE IF NOT EXISTS knock_inbox (
  consumer     text NOT NULL,
  event_id     text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
