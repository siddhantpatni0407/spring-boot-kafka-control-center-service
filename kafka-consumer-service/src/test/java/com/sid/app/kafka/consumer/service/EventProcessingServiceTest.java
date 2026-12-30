package com.sid.app.kafka.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sid.app.kafka.consumer.TestData;
import com.sid.app.kafka.consumer.config.AppKafkaProperties;
import com.sid.app.kafka.consumer.dto.KafkaEventMessage;
import com.sid.app.kafka.consumer.dto.ProcessingResult;
import com.sid.app.kafka.consumer.dto.RecordContext;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.entity.OrderEntity;
import com.sid.app.kafka.consumer.exception.InvalidEventException;
import com.sid.app.kafka.consumer.exception.RetryableProcessingException;
import com.sid.app.kafka.consumer.mapper.EventMapper;
import com.sid.app.kafka.consumer.repository.EventRepository;
import com.sid.app.kafka.consumer.repository.OrderRepository;
import jakarta.validation.Validation;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

/**
 * Unit tests of the business processing with mocked repositories. Transaction rollback against a
 * real database is covered by {@code ConsumerKafkaIT}.
 */
@ExtendWith(MockitoExtension.class)
class EventProcessingServiceTest {

    private static final RecordContext CONTEXT =
            new RecordContext("demo_events", 2, 17L, Instant.parse("2026-01-01T10:00:01Z"));

    @Mock
    private EventRepository eventRepository;

    @Mock
    private OrderRepository orderRepository;

    private EventProcessingService service;

    @BeforeEach
    void setUp() {
        EventValidator validator = new EventValidator(
                Validation.buildDefaultValidatorFactory().getValidator(), TestData.MAPPER);
        AppKafkaProperties properties = new AppKafkaProperties(
                null, null, null, new AppKafkaProperties.Simulation("FAIL", "FLAKY", 2));

        service = new EventProcessingService(
                eventRepository, orderRepository, validator, new FailureSimulator(properties), new EventMapper());
    }

    @Test
    @DisplayName("stores event and order with Kafka coordinates and PROCESSED status")
    void persistsEventAndOrder() {
        when(eventRepository.existsByEventId("evt-1")).thenReturn(false);

        ProcessingResult result =
                service.process(TestData.orderEvent("evt-1", "ORD-1", "PROD-1", 2, "2500.00"), CONTEXT);

        assertThat(result).isEqualTo(ProcessingResult.PROCESSED);

        ArgumentCaptor<EventEntity> eventCaptor = ArgumentCaptor.forClass(EventEntity.class);
        verify(eventRepository).save(eventCaptor.capture());
        EventEntity event = eventCaptor.getValue();
        assertThat(event.getEventId()).isEqualTo("evt-1");
        assertThat(event.getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(event.getProcessingStatus()).isEqualTo(EventProcessingStatus.PROCESSED);
        assertThat(event.getKafkaTopic()).isEqualTo("demo_events");
        assertThat(event.getKafkaPartition()).isEqualTo(2);
        assertThat(event.getKafkaOffset()).isEqualTo(17L);
        assertThat(event.getCorrelationId()).isEqualTo("corr-1");
        assertThat(event.getProcessedAt()).isNotNull();
        assertThat(event.getEventPayload()).contains("ORD-1");

        ArgumentCaptor<OrderEntity> orderCaptor = ArgumentCaptor.forClass(OrderEntity.class);
        verify(orderRepository).save(orderCaptor.capture());
        assertThat(orderCaptor.getValue().getOrderId()).isEqualTo("ORD-1");
        assertThat(orderCaptor.getValue().getAmount()).isEqualByComparingTo("2500.00");
    }

    @Test
    @DisplayName("duplicate event id is ignored without touching the database")
    void ignoresDuplicates() {
        when(eventRepository.existsByEventId("evt-1")).thenReturn(true);

        ProcessingResult result =
                service.process(TestData.orderEvent("evt-1", "ORD-1", "PROD-1", 1, "10.00"), CONTEXT);

        assertThat(result).isEqualTo(ProcessingResult.DUPLICATE);
        verify(eventRepository, never()).save(any());
        verify(orderRepository, never()).save(any());
    }

    @Test
    @DisplayName("invalid order payload is rejected as not retryable")
    void rejectsInvalidOrder() {
        KafkaEventMessage invalid = TestData.orderEvent("evt-2", "ORD-2", "PROD-1", 0, "10.00");

        assertThatThrownBy(() -> service.process(invalid, CONTEXT))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageContaining("quantity");
        verify(eventRepository, never()).save(any());
    }

    @Test
    @DisplayName("event without id is invalid")
    void rejectsMissingEventId() {
        KafkaEventMessage invalid = new KafkaEventMessage(
                " ", "ORDER_CREATED", Instant.now(), "c", "s", TestData.orderPayload("O", "P", 1, "1.00"));

        assertThatThrownBy(() -> service.process(invalid, CONTEXT)).isInstanceOf(InvalidEventException.class);
    }

    @Test
    @DisplayName("products with the FAIL prefix always raise a retryable failure")
    void simulatedPermanentFailure() {
        when(eventRepository.existsByEventId("evt-3")).thenReturn(false);
        KafkaEventMessage failing = TestData.orderEvent("evt-3", "ORD-3", "FAIL-1", 1, "10.00");

        assertThatThrownBy(() -> service.process(failing, CONTEXT))
                .isInstanceOf(RetryableProcessingException.class);
        verify(eventRepository, never()).save(any());
    }

    @Test
    @DisplayName("FLAKY products fail the configured number of times and then succeed")
    void simulatedTransientFailure() {
        when(eventRepository.existsByEventId("evt-4")).thenReturn(false);
        KafkaEventMessage flaky = TestData.orderEvent("evt-4", "ORD-4", "FLAKY-1", 1, "10.00");

        // the simulation is configured to fail twice
        assertThatThrownBy(() -> service.process(flaky, CONTEXT)).isInstanceOf(RetryableProcessingException.class);
        assertThatThrownBy(() -> service.process(flaky, CONTEXT)).isInstanceOf(RetryableProcessingException.class);

        assertThat(service.process(flaky, CONTEXT)).isEqualTo(ProcessingResult.PROCESSED);
    }

    @Test
    @DisplayName("database failure while saving the order propagates so the transaction rolls back")
    void databaseFailurePropagates() {
        when(eventRepository.existsByEventId("evt-5")).thenReturn(false);
        when(orderRepository.save(any())).thenThrow(new DataIntegrityViolationException("duplicate order_id"));
        KafkaEventMessage event = TestData.orderEvent("evt-5", "ORD-5", "PROD-1", 1, "10.00");

        assertThatThrownBy(() -> service.process(event, CONTEXT))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @DisplayName("non order events are stored without an order row")
    void storesGenericEvents() {
        KafkaEventMessage generic = new KafkaEventMessage(
                "evt-6", "USER_REGISTERED", Instant.now(), "c", "s",
                TestData.MAPPER.createObjectNode().put("user", "alice"));
        when(eventRepository.existsByEventId("evt-6")).thenReturn(false);

        assertThat(service.process(generic, CONTEXT)).isEqualTo(ProcessingResult.PROCESSED);

        verify(eventRepository).save(any());
        verify(orderRepository, never()).save(any());
    }

    @Test
    @DisplayName("a previously FAILED event is processed again and its row becomes PROCESSED")
    void reprocessesPreviouslyFailedEvent() {
        EventEntity failed = EventEntity.builder().eventId("evt-9").eventType("ORDER_CREATED").eventPayload("{}")
                .kafkaTopic("demo_events").kafkaPartition(0).kafkaOffset(1L)
                .processingStatus(EventProcessingStatus.FAILED).errorMessage("old error").build();
        when(eventRepository.existsByEventId("evt-9")).thenReturn(true);
        when(eventRepository.findByEventId("evt-9")).thenReturn(Optional.of(failed));

        ProcessingResult result =
                service.process(TestData.orderEvent("evt-9", "ORD-9", "PROD-1", 1, "10.00"), CONTEXT);

        assertThat(result).isEqualTo(ProcessingResult.PROCESSED);
        verify(eventRepository).save(failed);
        assertThat(failed.getProcessingStatus()).isEqualTo(EventProcessingStatus.PROCESSED);
        assertThat(failed.getErrorMessage()).isNull();
        assertThat(failed.getKafkaPartition()).isEqualTo(2);
        assertThat(failed.getKafkaOffset()).isEqualTo(17L);
        verify(orderRepository).save(any(OrderEntity.class));
    }

    @Test
    @DisplayName("an already PROCESSED event is still a duplicate")
    void processedEventStaysDuplicate() {
        EventEntity processed = EventEntity.builder().eventId("evt-8")
                .processingStatus(EventProcessingStatus.PROCESSED).build();
        when(eventRepository.existsByEventId("evt-8")).thenReturn(true);
        when(eventRepository.findByEventId("evt-8")).thenReturn(Optional.of(processed));

        ProcessingResult result =
                service.process(TestData.orderEvent("evt-8", "ORD-8", "PROD-1", 1, "10.00"), CONTEXT);

        assertThat(result).isEqualTo(ProcessingResult.DUPLICATE);
        verify(eventRepository, never()).save(any());
    }}
