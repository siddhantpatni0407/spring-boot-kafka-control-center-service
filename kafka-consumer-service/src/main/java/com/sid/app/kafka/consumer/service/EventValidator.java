package com.sid.app.kafka.consumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.dto.OrderPayload;
import com.sid.app.kafka.consumer.exception.InvalidEventException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

/**
 * Business validation of consumed events.
 *
 * <p>Failures throw {@link InvalidEventException}, which the Kafka error handler treats as not
 * retryable: the record goes straight to the dead-letter topic.
 */
@Component
public class EventValidator {

    private static final int MAX_ID_LENGTH = 100;

    private final Validator validator;
    private final ObjectMapper objectMapper;

    public EventValidator(Validator validator, ObjectMapper objectMapper) {
        this.validator = validator;
        this.objectMapper = objectMapper;
    }

    /** Checks the fields every event must have, independent of its type. */
    public void validateEnvelope(KafkaEventMessage message) {
        if (message == null) {
            throw new InvalidEventException("Event is empty");
        }
        if (isBlank(message.eventId()) || message.eventId().length() > MAX_ID_LENGTH) {
            throw new InvalidEventException(
                    "eventId is required and must be at most " + MAX_ID_LENGTH + " characters");
        }
        if (isBlank(message.eventType()) || message.eventType().length() > MAX_ID_LENGTH) {
            throw new InvalidEventException(
                    "eventType is required and must be at most " + MAX_ID_LENGTH + " characters");
        }
        if (message.payload() == null || message.payload().isNull()) {
            throw new InvalidEventException("payload is required");
        }
    }

    /** Converts the JSON payload of an ORDER_CREATED event and validates its fields. */
    public OrderPayload toValidOrder(KafkaEventMessage message) {
        OrderPayload order;
        try {
            order = objectMapper.treeToValue(message.payload(), OrderPayload.class);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new InvalidEventException("ORDER_CREATED payload cannot be read: " + e.getMessage(), e);
        }

        Set<ConstraintViolation<OrderPayload>> violations = validator.validate(order);
        if (!violations.isEmpty()) {
            String details = violations.stream()
                    .map(violation -> violation.getPropertyPath() + " " + violation.getMessage())
                    .sorted()
                    .collect(Collectors.joining("; "));
            throw new InvalidEventException("ORDER_CREATED payload is invalid: " + details);
        }
        return order;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
