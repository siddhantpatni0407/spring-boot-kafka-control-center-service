package com.sid.app.kafka.consumer.repository;

import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;

/** Access to the {@code events} table. */
public interface EventRepository extends JpaRepository<EventEntity, Long>, JpaSpecificationExecutor<EventEntity> {

    /** Idempotency check: has this event id been stored before? */
    boolean existsByEventId(String eventId);

    Optional<EventEntity> findByEventId(String eventId);

    Page<EventEntity> findByProcessingStatus(EventProcessingStatus status, Pageable pageable);

    Page<EventEntity> findByProcessingStatusAndEventType(EventProcessingStatus status, String eventType, Pageable pageable);

    long countByProcessingStatus(EventProcessingStatus status);

    /** All events of one request flow (same correlation id), oldest first. */
    List<EventEntity> findByCorrelationIdOrderByReceivedAtAsc(String correlationId);

    /** Receive time and outcome of every event since the given instant, used to build the timeline. */
    @Query("""
            select e.receivedAt as receivedAt, e.processingStatus as status
            from EventEntity e
            where e.receivedAt >= :since
            """)
    List<EventTime> findEventTimesSince(@org.springframework.data.repository.query.Param("since") Instant since);

    /** Topics that appear in stored events. */
    @Query("select distinct e.kafkaTopic from EventEntity e order by e.kafkaTopic")
    List<String> findDistinctTopics();

    interface EventTime {

        Instant getReceivedAt();

        EventProcessingStatus getStatus();
    }

    /** Time of the most recent successfully processed event, or null when there is none. */
    @Query("""
            select max(e.processedAt)
            from EventEntity e
            where e.processingStatus = com.sid.app.kafka.consumer.entity.EventProcessingStatus.PROCESSED
            """)
    Instant findLastProcessedAt();

    /** Number of stored events per event type. */
    @Query("""
            select e.eventType as eventType, count(e) as total
            from EventEntity e
            group by e.eventType
            """)
    List<EventTypeCount> countByEventType();

    /** Projection of {@link #countByEventType()}. */
    interface EventTypeCount {

        String getEventType();

        long getTotal();
    }
}
