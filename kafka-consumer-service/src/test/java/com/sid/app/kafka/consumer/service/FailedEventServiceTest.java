package com.sid.app.kafka.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sid.app.kafka.consumer.TestData;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.repository.EventRepository;
import com.sid.app.kafka.consumer.service.FailedEventService.FailureDetails;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Unit test of how dead-lettered records are stored as FAILED events. */
@ExtendWith(MockitoExtension.class)
class FailedEventServiceTest {

    private final FailureDetails details =
            new FailureDetails("demo_events", 1, 9L, "corr-x", "boom", "key");

    @Mock
    private EventRepository eventRepository;

    private FailedEventService service() {
        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        return new FailedEventService(eventRepository, objectMapper);
    }

    @Test
    void storesParsableEventAsFailed() {
        when(eventRepository.existsByEventId("evt-1")).thenReturn(false);
        String json = TestData.orderEventJson("evt-1", "ORD-1", "FAIL-1", 1, "10.00");

        boolean stored = service().recordFailure(json, details);

        assertThat(stored).isTrue();
        EventEntity entity = captureSavedEntity();
        assertThat(entity.getEventId()).isEqualTo("evt-1");
        assertThat(entity.getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(entity.getProcessingStatus()).isEqualTo(EventProcessingStatus.FAILED);
        assertThat(entity.getErrorMessage()).isEqualTo("boom");
        assertThat(entity.getKafkaTopic()).isEqualTo("demo_events");
        assertThat(entity.getKafkaPartition()).isEqualTo(1);
        assertThat(entity.getKafkaOffset()).isEqualTo(9L);
    }

    @Test
    void storesGarbageWithSyntheticEventId() {
        when(eventRepository.existsByEventId("INVALID-demo_events-1-9")).thenReturn(false);

        boolean stored = service().recordFailure("not-json{{", details);

        assertThat(stored).isTrue();
        EventEntity entity = captureSavedEntity();
        assertThat(entity.getEventId()).isEqualTo("INVALID-demo_events-1-9");
        assertThat(entity.getEventType()).isEqualTo("UNKNOWN");
        assertThat(entity.getEventPayload()).isEqualTo("not-json{{");
    }

    @Test
    void doesNotOverwriteAnExistingEvent() {
        when(eventRepository.existsByEventId("evt-1")).thenReturn(true);
        String json = TestData.orderEventJson("evt-1", "ORD-1", "P", 1, "10.00");

        boolean stored = service().recordFailure(json, details);

        assertThat(stored).isFalse();
        verify(eventRepository, never()).save(any());
    }

    private EventEntity captureSavedEntity() {
        ArgumentCaptor<EventEntity> captor = ArgumentCaptor.forClass(EventEntity.class);
        verify(eventRepository).save(captor.capture());
        return captor.getValue();
    }

    @Test
    void updatesTheRowWhenAReplayedEventFailsAgain() {
        EventEntity existing = EventEntity.builder().eventId("evt-1").eventType("ORDER_CREATED").eventPayload("{}")
                .processingStatus(EventProcessingStatus.FAILED).errorMessage("old").kafkaTopic("t")
                .kafkaPartition(0).kafkaOffset(0L).build();
        when(eventRepository.existsByEventId("evt-1")).thenReturn(true);
        when(eventRepository.findByEventId("evt-1")).thenReturn(Optional.of(existing));
        String json = TestData.orderEventJson("evt-1", "ORD-1", "FAIL-1", 1, "10.00");

        boolean stored = service().recordFailure(json, details);

        assertThat(stored).isTrue();
        verify(eventRepository).save(existing);
        assertThat(existing.getErrorMessage()).isEqualTo("boom");
        assertThat(existing.getKafkaOffset()).isEqualTo(9L);
        assertThat(existing.getProcessingStatus()).isEqualTo(EventProcessingStatus.FAILED);
    }}
