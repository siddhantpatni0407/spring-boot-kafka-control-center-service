package com.sid.app.kafka.producer.controller;

import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupDetails;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupLag;
import com.sid.app.kafka.producer.dto.ConsumerGroupDtos.GroupSummary;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetOffsetsRequest;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetOffsetsResult;
import com.sid.app.kafka.producer.dto.ManagementDtos.ResetPreview;
import com.sid.app.kafka.producer.dto.ManagementDtos.SkipOffsetRequest;
import com.sid.app.kafka.producer.service.KafkaConsumerGroupAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Inspection and management of consumer groups. Protected with HTTP Basic.
 */
@RestController
@RequestMapping("/api/kafka/consumer-groups")
@Tag(name = "Kafka consumer groups", description = "Consumer group inspection (admin protected)")
public class KafkaConsumerGroupController {

    private final KafkaConsumerGroupAdminService groupService;

    public KafkaConsumerGroupController(KafkaConsumerGroupAdminService groupService) {
        this.groupService = groupService;
    }

    @GetMapping
    @Operation(summary = "List consumer groups")
    public List<GroupSummary> list() {
        return groupService.listGroups();
    }

    @GetMapping("/{groupId}")
    @Operation(summary = "Group state, coordinator, members and partition assignment")
    public GroupDetails get(@PathVariable String groupId) {
        return groupService.getGroup(groupId);
    }

    @PostMapping("/{groupId}/offsets/reset")
    @Operation(summary = "Reset committed offsets (earliest, latest, offset or timestamp). "
            + "The group must have no active members.")
    public ResetOffsetsResult resetOffsets(@PathVariable String groupId,
                                           @Valid @RequestBody ResetOffsetsRequest request) {
        return groupService.resetOffsets(groupId, request);
    }

    @PostMapping("/{groupId}/offsets/reset/preview")
    @Operation(summary = "Dry run of an offset reset: shows previous and new offsets, changes nothing")
    public ResetPreview previewReset(@PathVariable String groupId,
                                     @Valid @RequestBody ResetOffsetsRequest request) {
        return groupService.previewReset(groupId, request);
    }

    @PostMapping("/{groupId}/offsets/skip")
    @Operation(summary = "Skip the next message of a partition (moves the committed offset forward by one). "
            + "The group must have no active members.")
    public ResetOffsetsResult skipNext(@PathVariable String groupId,
                                       @Valid @RequestBody SkipOffsetRequest request) {
        return groupService.skipNext(groupId, request);
    }

    @DeleteMapping("/{groupId}")    @Operation(summary = "Delete an inactive group (disabled unless app.kafka.admin.delete-enabled=true)")
    public ResponseEntity<Void> delete(@PathVariable String groupId) {
        groupService.deleteGroup(groupId);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/{groupId}/lag")    @Operation(summary = "Committed offset, log end offset and lag per partition")
    public GroupLag lag(@PathVariable String groupId) {
        return groupService.getLag(groupId);
    }
}
