package com.sid.app.kafka.producer.controller;

import com.sid.app.kafka.producer.dto.BulkPublishRequest;
import com.sid.app.kafka.producer.dto.BulkPublishResponse;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.InspectionResult;
import com.sid.app.kafka.producer.dto.PublishEventRequest;
import com.sid.app.kafka.producer.dto.PublishEventResponse;
import com.sid.app.kafka.producer.dto.PublishMode;
import com.sid.app.kafka.producer.service.KafkaMessageInspectionService;
import com.sid.app.kafka.producer.service.KafkaProducerService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Management API for messages: publish one message, publish many, and inspect the messages of a
 * topic. Protected with HTTP Basic (see SecurityConfig).
 */
@RestController
@RequestMapping("/api/kafka")
@Tag(name = "Kafka messages", description = "Publish and inspect messages (admin protected)")
public class KafkaMessageController {

    private final KafkaProducerService producerService;
    private final KafkaMessageInspectionService inspectionService;

    public KafkaMessageController(KafkaProducerService producerService,
                                  KafkaMessageInspectionService inspectionService) {
        this.producerService = producerService;
        this.inspectionService = inspectionService;
    }

    @PostMapping("/messages")
    @Operation(summary = "Publish a message (SYNC returns 200 with partition/offset, ASYNC returns 202)")
    public ResponseEntity<PublishEventResponse> publish(@Valid @RequestBody PublishEventRequest request) {
        PublishEventResponse response = producerService.publish(request);

        // ASYNC means "accepted for sending", the broker has not confirmed yet.
        HttpStatus status = request.effectiveMode() == PublishMode.ASYNC
                ? HttpStatus.ACCEPTED
                : HttpStatus.OK;
        return ResponseEntity.status(status).body(response);
    }

    @PostMapping("/messages/bulk")
    @Operation(summary = "Publish multiple messages and report the partition distribution")
    public BulkPublishResponse publishBulk(@Valid @RequestBody BulkPublishRequest request) {
        return producerService.publishBulk(request.messages());
    }

    @GetMapping("/topics/{topicName}/messages")
    @Operation(summary = "Inspect messages with a diagnostic consumer that never commits offsets")
    public InspectionResult inspect(@PathVariable String topicName,
                                    @RequestParam(required = false) Integer partition,
                                    @RequestParam(required = false) Long offset,
                                    @RequestParam(defaultValue = "10") int limit) {
        return inspectionService.inspect(topicName, partition, offset, limit);
    }
}
