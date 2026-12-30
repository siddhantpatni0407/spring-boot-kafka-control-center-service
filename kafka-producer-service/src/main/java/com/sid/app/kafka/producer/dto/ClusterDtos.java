package com.sid.app.kafka.producer.dto;

import java.util.List;

/**
 * Response types of the cluster inspection API.
 */
public final class ClusterDtos {

    private ClusterDtos() {
        // holder for nested records, no instances
    }

    /** One broker of the cluster. */
    public record BrokerInfo(int id, String host, int port, String rack, boolean controller) {
    }

    /**
     * Cluster overview.
     *
     * @param underReplicatedPartitions partitions whose in-sync replica set is smaller than the replica set
     * @param offlinePartitions         partitions without a leader (not readable or writable)
     * @param topicCount                number of non-internal topics
     * @param partitionCount            partitions of all non-internal topics
     */
    public record ClusterInfo(
            String clusterId,
            Integer controllerId,
            int brokerCount,
            List<BrokerInfo> brokers,
            int topicCount,
            int partitionCount,
            int underReplicatedPartitions,
            int offlinePartitions) {
    }

    /** One configuration entry of a broker. Sensitive values are never returned. */
    public record BrokerConfigEntry(
            String name,
            String value,
            String source,
            boolean readOnly,
            boolean sensitive) {
    }
}
