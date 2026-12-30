package com.sid.app.kafka.consumer.controller;

import com.sid.app.kafka.consumer.dto.ConsumerStatsResponse;
import com.sid.app.kafka.consumer.dto.EventResponse;
import com.sid.app.kafka.consumer.dto.EventSearchCriteria;
import com.sid.app.kafka.consumer.dto.PagedResponse;
import com.sid.app.kafka.consumer.dto.TimelineBucket;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.service.EventQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springdoc.core.annotations.ParameterObject;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.http.ResponseEntity;
import org.springframework.http.MediaType;
import org.springframework.http.HttpHeaders;
import java.time.format.DateTimeFormatter;
import java.time.ZoneOffset;
import java.nio.charset.StandardCharsets;
import com.sid.app.kafka.consumer.util.CsvExport;
import com.sid.app.kafka.consumer.service.EventReplayService;
import com.sid.app.kafka.consumer.dto.ReplayResult;
import com.sid.app.kafka.consumer.dto.FailureSummaryResponse;
import com.sid.app.kafka.consumer.dto.BulkReplayResult;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read API for the events stored by the Kafka listeners. Paged endpoints accept the standard
 * {@code page}, {@code size} and {@code sort=field,asc|desc} parameters; the default is newest first.
 */
@RestController
@RequestMapping("/api/events")
@Tag(name = "Events", description = "Events consumed from Kafka and stored in PostgreSQL")
public class EventController {

    private final EventQueryService queryService;
    private final EventReplayService replayService;
    private final ObjectMapper objectMapper;

    public EventController(EventQueryService queryService, EventReplayService replayService, ObjectMapper objectMapper) {
        this.queryService = queryService;
        this.replayService = replayService;
        this.objectMapper = objectMapper;
    }

    @GetMapping
    @Operation(summary = "All events (page, size, sort=field,asc|desc)")
    public PagedResponse<EventResponse> getAll(
            @ParameterObject
            @PageableDefault(size = 20, sort = "receivedAt", direction = Sort.Direction.DESC)
            Pageable pageable) {
        return queryService.findAll(pageable);
    }

    @GetMapping("/consumer-stats")
    @Operation(summary = "Stored and runtime consumer statistics")
    public ConsumerStatsResponse stats() {
        return queryService.stats();
    }

    @GetMapping("/failed")
    @Operation(summary = "Events that ended in the dead-letter topic (status FAILED)")
    public PagedResponse<EventResponse> failed(
            @ParameterObject
            @PageableDefault(size = 20, sort = "receivedAt", direction = Sort.Direction.DESC)
            Pageable pageable) {
        return queryService.findByStatus(EventProcessingStatus.FAILED, pageable);
    }

    @GetMapping("/status/{status}")
    @Operation(summary = "Events by processing status (PROCESSED or FAILED)")
    public PagedResponse<EventResponse> byStatus(
            @Parameter(description = "PROCESSED or FAILED") @PathVariable String status,
            @ParameterObject
            @PageableDefault(size = 20, sort = "receivedAt", direction = Sort.Direction.DESC)
            Pageable pageable) {
        return queryService.findByStatus(EventProcessingStatus.fromString(status), pageable);
    }

    @GetMapping("/search")
    @Operation(summary = "Search events by type, status, correlation id, topic, partition, time range or text")
    public PagedResponse<EventResponse> search(
            @RequestParam(required = false) String eventType,
            @Parameter(description = "PROCESSED or FAILED") @RequestParam(required = false) String status,
            @RequestParam(required = false) String correlationId,
            @RequestParam(required = false) String topic,
            @RequestParam(required = false) Integer partition,
            @Parameter(description = "ISO-8601 instant, inclusive") @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @Parameter(description = "ISO-8601 instant, exclusive") @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @Parameter(description = "Text contained in the event id or payload") @RequestParam(required = false) String text,
            @ParameterObject
            @PageableDefault(size = 20, sort = "receivedAt", direction = Sort.Direction.DESC)
            Pageable pageable) {
        EventProcessingStatus parsedStatus = status == null || status.isBlank()
                ? null
                : EventProcessingStatus.fromString(status);
        return queryService.search(
                new EventSearchCriteria(eventType, parsedStatus, correlationId, topic, partition, from, to, text),
                pageable);
    }

    @GetMapping("/correlation/{correlationId}")
    @Operation(summary = "All events of one request flow, oldest first")
    public List<EventResponse> byCorrelationId(@PathVariable String correlationId) {
        return queryService.findByCorrelationId(correlationId);
    }

    @GetMapping("/timeline")
    @Operation(summary = "Events per hour for the last N hours (1-168), including empty hours")
    public List<TimelineBucket> timeline(@RequestParam(defaultValue = "24") int hours) {
        return queryService.timeline(hours);
    }

    @GetMapping("/topics")
    @Operation(summary = "Kafka topics that appear in stored events")
    public List<String> topics() {
        return queryService.topics();
    }

    @GetMapping("/failed/summary")
    @Operation(summary = "Failed events grouped by cause (ids and numbers replaced by placeholders), most frequent first")
    public FailureSummaryResponse failedSummary(@RequestParam(defaultValue = "20") int limit) {
        return queryService.failureSummary(limit);
    }

    @PostMapping("/failed/replay")
    @Operation(summary = "Replay the oldest FAILED events (optionally one eventType, max 100) back to the main topic. "
            + "Needs admin Basic auth.")
    public BulkReplayResult replayFailed(@RequestParam(required = false) String eventType,
                                         @RequestParam(defaultValue = "50") int limit) {
        return replayService.replayFailed(eventType, limit);
    }

    @PostMapping("/{eventId}/replay")
    @Operation(summary = "Replay one FAILED event back to the main topic so it is processed again. "
            + "Needs admin Basic auth.")
    public ReplayResult replay(@PathVariable String eventId) {
        return replayService.replay(eventId);
    }

    @GetMapping("/export")
    @Operation(summary = "Download events as CSV or JSON. Accepts the same filters as /search. Max 10000 rows.")
    public ResponseEntity<byte[]> export(
            @Parameter(description = "csv (default) or json") @RequestParam(defaultValue = "csv") String format,
            @RequestParam(required = false) String eventType,
            @Parameter(description = "PROCESSED or FAILED") @RequestParam(required = false) String status,
            @RequestParam(required = false) String correlationId,
            @RequestParam(required = false) String topic,
            @RequestParam(required = false) Integer partition,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @RequestParam(required = false) String text,
            @RequestParam(defaultValue = "1000") int limit) throws JsonProcessingException {
        EventProcessingStatus parsedStatus = status == null || status.isBlank() ? null : EventProcessingStatus.fromString(status);
        List<EventResponse> events = queryService.export(
                new EventSearchCriteria(eventType, parsedStatus, correlationId, topic, partition, from, to, text), limit);
        String stamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(Instant.now());

        if ("json".equalsIgnoreCase(format)) {
            return download("events-" + stamp + ".json", MediaType.APPLICATION_JSON,
                    objectMapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(events));
        }
        if (!"csv".equalsIgnoreCase(format)) {
            throw new IllegalArgumentException("format must be csv or json");
        }
        StringBuilder csv = new StringBuilder(CsvExport.BOM).append(CsvExport.row(List.of(
                "eventId", "eventType", "status", "correlationId", "sourceService", "topic", "partition", "offset",
                "receivedAt", "processedAt", "errorMessage", "payload")));
        for (EventResponse e : events) {
            csv.append(CsvExport.row(Arrays.asList(
                    e.eventId(), e.eventType(), e.processingStatus(), e.correlationId(), e.sourceService(), e.kafkaTopic(),
                    e.kafkaPartition(), e.kafkaOffset(), e.receivedAt(), e.processedAt(), e.errorMessage(), e.eventPayload())));
        }
        return download("events-" + stamp + ".csv", new MediaType("text", "csv", StandardCharsets.UTF_8),
                csv.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static ResponseEntity<byte[]> download(String filename, MediaType type, byte[] body) {
        return ResponseEntity.ok()
                .contentType(type)
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + filename + "\"")
                .body(body);
    }

    @GetMapping("/{eventId}")
    @Operation(summary = "Event details by event id")
    public EventResponse byEventId(@PathVariable String eventId) {
        return queryService.findByEventId(eventId);
    }
}
