-- v0 -> v1: Latest fork schema (tables only this fork has)

-- The fork's old Messenger poll rows. Upstream's v18 has its own meta_poll, so these are kept under
-- another name; nothing reads them any more.
CREATE TABLE IF NOT EXISTS mxg_meta_poll (
    bridge_id  TEXT   NOT NULL,
    poll_id    BIGINT NOT NULL,
    thread_key BIGINT NOT NULL,
    message_id TEXT   NOT NULL,

    PRIMARY KEY (bridge_id, poll_id)
);
