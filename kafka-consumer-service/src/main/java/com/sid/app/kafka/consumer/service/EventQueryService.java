package com.sid.app.kafka.consumer.service;

import com.sid.app.kafka.consumer.dto.ConsumerStatsResponse;
import com.sid.app.kafka.consumer.dto.EventResponse;
import com.sid.app.kafka.consumer.dto.EventSearchCriteria;
import org.springframework.data.domain.Sort;
import org.springframework.data.domain.PageRequest;
import java.util.regex.Pattern;
import java.util.LinkedHashMap;
import java.util.Comparator;
import com.sid.app.kafka.consumer.dto.FailureSummaryResponse;
import com.sid.app.kafka.consumer.dto.PagedResponse;
import com.sid.app.kafka.consumer.dto.TimelineBucket;
import com.sid.app.kafka.consumer.entity.EventEntity;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.exception.EventNotFoundException;
import com.sid.app.kafka.consumer.kafka.ConsumerMetrics;
import com.sid.app.kafka.consumer.mapper.EventMapper;
import com.sid.app.kafka.consumer.repository.EventRepository;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Read side of the service: queries events and builds the statistics. All methods are read only
 * transactions.
 */
@Service
@Transactional(readOnly = true)
public class EventQueryService {

    private static final int MAX_TIMELINE_HOURS = 168;
    /** Largest number of rows one export may contain. */
    public static final int MAX_EXPORT_ROWS = 10_000;

    private final EventRepository eventRepository;
    private final EventMapper mapper;
    private final ConsumerMetrics metrics;

    public EventQueryService(EventRepository eventRepository, EventMapper mapper, ConsumerMetrics metrics) {
        this.eventRepository = eventRepository;
        this.mapper = mapper;
        this.metrics = metrics;
    }

    public PagedResponse<EventResponse> findAll(Pageable pageable) {
        return PagedResponse.from(eventRepository.findAll(pageable).map(mapper::toResponse));
    }

    public EventResponse findByEventId(String eventId) {
        return eventRepository.findByEventId(eventId)
                .map(mapper::toResponse)
                .orElseThrow(() -> new EventNotFoundException(eventId));
    }

    public PagedResponse<EventResponse> findByStatus(EventProcessingStatus status, Pageable pageable) {
        return PagedResponse.from(eventRepository.findByProcessingStatus(status, pageable).map(mapper::toResponse));
    }

    /**
     * Combines two kinds of numbers: counts read from PostgreSQL (they survive restarts) and
     * in-memory counters of this service instance (they start at 0 after a restart).
     */
    /** Filtered, paged search. Every filter is optional and filters combine with AND. */
    public PagedResponse<EventResponse> search(EventSearchCriteria criteria, Pageable pageable) {
        return PagedResponse.from(eventRepository.findAll(toSpecification(criteria), pageable).map(mapper::toResponse));
    }

    /** All events that belong to one request flow, oldest first. */
    public List<EventResponse> findByCorrelationId(String correlationId) {
        return eventRepository.findByCorrelationIdOrderByReceivedAtAsc(correlationId).stream()
                .map(mapper::toResponse)
                .toList();
    }

    /** Distinct Kafka topics found in stored events, used to fill filter lists. */
    public List<String> topics() {
        return eventRepository.findDistinctTopics();
    }

    /**
     * Events per hour for the last {@code hours} hours, oldest bucket first. Hours without events
     * are included with zero counts so a chart has no gaps.
     */
    public List<TimelineBucket> timeline(int hours) {
        if (hours < 1 || hours > MAX_TIMELINE_HOURS) {
            throw new IllegalArgumentException("hours must be between 1 and " + MAX_TIMELINE_HOURS);
        }
        Instant currentHour = Instant.now().truncatedTo(ChronoUnit.HOURS);
        Instant since = currentHour.minus(hours - 1L, ChronoUnit.HOURS);
        Map<Instant, long[]> counts = new TreeMap<>();
        for (int i = 0; i < hours; i++) {
            counts.put(since.plus(i, ChronoUnit.HOURS), new long[2]);
        }
        eventRepository.findEventTimesSince(since).forEach(event -> {
            long[] bucket = counts.get(event.getReceivedAt().truncatedTo(ChronoUnit.HOURS));
            if (bucket != null) {
                bucket[event.getStatus() == EventProcessingStatus.PROCESSED ? 0 : 1]++;
            }
        });
        return counts.entrySet().stream()
                .map(entry -> new TimelineBucket(entry.getKey(), entry.getValue()[0], entry.getValue()[1]))
                .toList();
    }

    private Specification<EventEntity> toSpecification(EventSearchCriteria c) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (hasText(c.eventType())) {
                predicates.add(cb.equal(root.get("eventType"), c.eventType().trim()));
            }
            if (c.status() != null) {
                predicates.add(cb.equal(root.get("processingStatus"), c.status()));
            }
            if (hasText(c.correlationId())) {
                predicates.add(cb.equal(root.get("correlationId"), c.correlationId().trim()));
            }
            if (hasText(c.topic())) {
                predicates.add(cb.equal(root.get("kafkaTopic"), c.topic().trim()));
            }
            if (c.partition() != null) {
                predicates.add(cb.equal(root.get("kafkaPartition"), c.partition()));
            }
            if (c.from() != null) {
                predicates.add(cb.greaterThanOrEqualTo(root.<Instant>get("receivedAt"), c.from()));
            }
            if (c.to() != null) {
                predicates.add(cb.lessThan(root.<Instant>get("receivedAt"), c.to()));
            }
            if (hasText(c.text())) {
                String pattern = "%" + escapeLike(c.text().trim().toLowerCase(Locale.ROOT)) + "%";
                predicates.add(cb.or(
                        cb.like(cb.lower(root.get("eventId")), pattern, '\\'),
                        cb.like(cb.lower(root.get("eventPayload")), pattern, '\\')));
            }
            return cb.and(predicates.toArray(new Predicate[0]));
        };
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    /** Makes the LIKE wildcards % and _ literal, so user input cannot widen the search. */
    private static String escapeLike(String value) {
        return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    /** Rows read for the failure summary. Older failures are ignored to keep the query cheap. */
    private static final int SUMMARY_SCAN_LIMIT = 5000;

    private static final Pattern UUID_PATTERN =
            Pattern.compile("\\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\\b");
    private static final Pattern CODE_PATTERN = Pattern.compile("\\b[A-Z]{2,}-[A-Za-z0-9-]{3,}\\b");
    private static final Pattern NUMBER_PATTERN = Pattern.compile("\\b\\d{2,}\\b");

    /**
     * Groups the most recent FAILED events by cause. Ids, codes and numbers inside the message are
     * replaced by placeholders, so "duplicate key ORD-1" and "duplicate key ORD-2" count as one reason.
     *
     * @param maxGroups number of reasons to return, most frequent first
     */
    public FailureSummaryResponse failureSummary(int maxGroups) {
        if (maxGroups < 1 || maxGroups > 100) {
            throw new IllegalArgumentException("limit must be between 1 and 100");
        }
        List<EventEntity> failed = eventRepository.findByProcessingStatus(EventProcessingStatus.FAILED,
                PageRequest.of(0, SUMMARY_SCAN_LIMIT, Sort.by(Sort.Direction.DESC, "receivedAt"))).getContent();

        Map<String, List<EventEntity>> byReason = new LinkedHashMap<>();
        for (EventEntity event : failed) {
            byReason.computeIfAbsent(normalizeReason(event.getErrorMessage()), reason -> new ArrayList<>()).add(event);
        }
        List<FailureSummaryResponse.FailureGroup> groups = byReason.entrySet().stream()
                .map(entry -> {
                    List<EventEntity> events = entry.getValue();
                    EventEntity latest = events.get(0); // the query is newest first
                    List<String> types = events.stream().map(EventEntity::getEventType).distinct().sorted().toList();
                    return new FailureSummaryResponse.FailureGroup(
                            entry.getKey(), events.size(), latest.getReceivedAt(), latest.getEventId(), types);
                })
                .sorted(Comparator.comparingLong(FailureSummaryResponse.FailureGroup::count).reversed())
                .limit(maxGroups)
                .toList();
        return new FailureSummaryResponse(failed.size(), byReason.size(), groups);
    }

    static String normalizeReason(String errorMessage) {
        if (errorMessage == null || errorMessage.isBlank()) {
            return "(no error message)";
        }
        String reason = UUID_PATTERN.matcher(errorMessage).replaceAll("<id>");
        reason = CODE_PATTERN.matcher(reason).replaceAll("<id>");
        reason = NUMBER_PATTERN.matcher(reason).replaceAll("<n>");
        reason = reason.replaceAll("\\s+", " ").trim();
        return reason.length() > 200 ? reason.substring(0, 200) + "..." : reason;
    }

    /** Events matching the filters, newest first, for the export. */
    public List<EventResponse> export(EventSearchCriteria criteria, int limit) {
        if (limit < 1 || limit > MAX_EXPORT_ROWS) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_EXPORT_ROWS);
        }
        return eventRepository.findAll(toSpecification(criteria),
                        PageRequest.of(0, limit, Sort.by(Sort.Direction.DESC, "receivedAt")))
                .map(mapper::toResponse)
                .getContent();
    }
    public ConsumerStatsResponse stats() {
        long processed = eventRepository.countByProcessingStatus(EventProcessingStatus.PROCESSED);
        long failed = eventRepository.countByProcessingStatus(EventProcessingStatus.FAILED);

        Map<String, Long> countByType = new TreeMap<>();
        eventRepository.countByEventType().forEach(row -> countByType.put(row.getEventType(), row.getTotal()));

        return new ConsumerStatsResponse(
                processed + failed,
                processed,
                failed,
                countByType,
                eventRepository.findLastProcessedAt(),
                (long) metrics.sum("demo.events.consumed"),
                (long) metrics.count("demo.events.processed", "result", "processed"),
                (long) metrics.count("demo.events.processed", "result", "duplicate"),
                (long) metrics.sum("demo.events.processing.failures"),
                (long) metrics.sum("demo.events.retry.routed"),
                (long) metrics.sum("demo.events.dlt.routed"),
                (long) metrics.sum("demo.events.dlt.recorded"),
                (long) metrics.count("demo.events.retry.attempts", "stage", ConsumerMetrics.STAGE_IN_PLACE),
                (long) metrics.count("demo.events.retry.attempts", "stage", ConsumerMetrics.STAGE_RETRY_TOPIC),
                (long) metrics.sum("demo.events.recovered"));
    }
}
