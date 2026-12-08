-- Where each external sink got to in the audit table (the audit table is their outbox).
CREATE TABLE ship_cursor (
    sink     TEXT PRIMARY KEY,
    last_id  INTEGER NOT NULL
);

-- Analytics scans leases by time window.
CREATE INDEX leases_created ON leases(created_at);
CREATE INDEX leases_ended ON leases(ended_at);
CREATE INDEX audit_action ON audit(action, ts);
