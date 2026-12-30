package com.sid.app.kafka.producer.controller;

import com.sid.app.kafka.producer.dto.ClusterDtos.BrokerConfigEntry;
import com.sid.app.kafka.producer.dto.ClusterDtos.ClusterInfo;
import com.sid.app.kafka.producer.service.KafkaClusterAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Read-only inspection of the Kafka cluster. Protected with HTTP Basic.
 */
@RestController
@RequestMapping("/api/kafka/cluster")
@Tag(name = "Kafka cluster", description = "Brokers and cluster health (admin protected)")
public class KafkaClusterController {

    private final KafkaClusterAdminService clusterService;

    public KafkaClusterController(KafkaClusterAdminService clusterService) {
        this.clusterService = clusterService;
    }

    @GetMapping
    @Operation(summary = "Cluster id, controller, brokers and partition health summary")
    public ClusterInfo cluster() {
        return clusterService.describeCluster();
    }

    @GetMapping("/brokers/{brokerId}/configs")
    @Operation(summary = "Effective configuration of one broker (sensitive values hidden)")
    public List<BrokerConfigEntry> brokerConfigs(@PathVariable int brokerId) {
        return clusterService.brokerConfigs(brokerId);
    }
}
