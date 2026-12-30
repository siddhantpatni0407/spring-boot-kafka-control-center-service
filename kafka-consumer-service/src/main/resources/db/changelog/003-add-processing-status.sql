--liquibase formatted sql

--changeset kafka-demo:003-add-processing-status-constraint
--comment: Restricts processing_status to the values of the EventProcessingStatus enum.

ALTER TABLE events
    ADD CONSTRAINT chk_events_processing_status CHECK (processing_status IN ('PROCESSED', 'FAILED'));

--rollback ALTER TABLE events DROP CONSTRAINT chk_events_processing_status;

--changeset kafka-demo:003-add-failed-events-index
--comment: Partial index that keeps GET /api/events/failed fast even with many processed events.

CREATE INDEX idx_events_failed_received_at ON events (received_at DESC) WHERE processing_status = 'FAILED';

--rollback DROP INDEX IF EXISTS idx_events_failed_received_at;
