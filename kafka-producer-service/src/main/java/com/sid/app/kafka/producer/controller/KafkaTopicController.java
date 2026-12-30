package com.sid.app.kafka.producer.controller;

import com.sid.app.kafka.producer.dto.ManagementDtos.IncreasePartitionsRequest;
import com.sid.app.kafka.producer.dto.ManagementDtos.PurgeResult;
import com.sid.app.kafka.producer.dto.ManagementDtos.UpdateTopicConfigRequest;
import com.sid.app.kafka.producer.dto.TopicDtos.CreateTopicRequest;
import com.sid.app.kafka.producer.dto.TopicDtos.PartitionDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.TopicDetails;
import com.sid.app.kafka.producer.dto.TopicDtos.TopicSummary;
import com.sid.app.kafka.producer.service.KafkaTopicAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import java.net.URI;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Topic management through the Kafka AdminClient. Protected with HTTP Basic.
 */
@Validated
@RestController
@RequestMapping("/api/kafka/topics")
@Tag(name = "Kafka topics", description = "Topic management through the Kafka AdminClient (admin protected)")
public class KafkaTopicController {

    private final KafkaTopicAdminService topicService;

    public KafkaTopicController(KafkaTopicAdminService topicService) {
        this.topicService = topicService;
    }

    @PostMapping
    @Operation(summary = "Create a topic")
    public ResponseEntity<TopicDetails> create(@Valid @RequestBody CreateTopicRequest request) {
        TopicDetails created = topicService.createTopic(request);
        URI location = URI.create("/api/kafka/topics/" + created.name());
        return ResponseEntity.created(location).body(created);
    }

    @GetMapping
    @Operation(summary = "List topics")
    public List<TopicSummary> list() {
        return topicService.listTopics();
    }

    @GetMapping("/{topicName}")
    @Operation(summary = "Topic details including configs and partition offsets")
    public TopicDetails get(@PathVariable String topicName) {
        return topicService.getTopic(topicName);
    }

    @GetMapping("/{topicName}/partitions")
    @Operation(summary = "Partition leaders, replicas, ISR and offsets")
    public List<PartitionDetails> partitions(@PathVariable String topicName) {
        return topicService.getPartitions(topicName);
    }

    @PutMapping("/{topicName}/configs")
    @Operation(summary = "Change topic configs (blank value restores the broker default)")
    public TopicDetails updateConfigs(@PathVariable String topicName,
                                      @Valid @RequestBody UpdateTopicConfigRequest request) {
        return topicService.updateConfigs(topicName, request.configs());
    }

    @PostMapping("/{topicName}/partitions")
    @Operation(summary = "Increase the partition count (partitions can never be removed)")
    public TopicDetails increasePartitions(@PathVariable String topicName,
                                           @Valid @RequestBody IncreasePartitionsRequest request) {
        return topicService.increasePartitions(topicName, request.totalPartitions());
    }

    @DeleteMapping("/{topicName}/messages")
    @Operation(summary = "Purge records without deleting the topic "
            + "(disabled unless app.kafka.admin.delete-enabled=true)")
    public PurgeResult purge(@PathVariable String topicName,
                             @RequestParam(required = false) @Min(0) Integer partition,
                             @RequestParam(required = false) @Min(0) Long beforeOffset) {
        return topicService.purge(topicName, partition, beforeOffset);
    }

    @DeleteMapping("/{topicName}")    @Operation(summary = "Delete a topic (disabled unless app.kafka.admin.delete-enabled=true)")
    public ResponseEntity<Void> delete(@PathVariable String topicName) {
        topicService.deleteTopic(topicName);
        return ResponseEntity.noContent().build();
    }
}
