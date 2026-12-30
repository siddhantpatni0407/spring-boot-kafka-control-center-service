package com.sid.app.kafka.consumer.exception;

/** No event with the requested id is stored. Mapped to HTTP 404. */
public class EventNotFoundException extends RuntimeException {

    public EventNotFoundException(String eventId) {
        super("Event not found: " + eventId);
    }
}
