package com.sid.app.kafka.producer.dto;

/** Publishing style. SYNC waits for the broker acknowledgement, ASYNC returns immediately. */
public enum PublishMode {
    SYNC,
    ASYNC
}
