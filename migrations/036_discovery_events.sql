CREATE INDEX inbox_pending_order_idx ON discovery.inbox(received_at, event_id)
    WHERE processed_at IS NULL;
