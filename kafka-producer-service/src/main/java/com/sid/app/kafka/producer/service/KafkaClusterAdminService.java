package com.sid.app.kafka.producer.service;

import com.sid.app.kafka.producer.dto.ClusterDtos.BrokerConfigEntry;
import com.sid.app.kafka.producer.dto.ClusterDtos.BrokerInfo;
import com.sid.app.kafka.producer.dto.ClusterDtos.ClusterInfo;
import com.sid.app.kafka.producer.exception.ResourceNotFoundException;
import com.sid.app.kafka.producer.kafka.AdminCalls;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.stereotype.Service;

/**
 * Read only view of the Kafka cluster: brokers, controller, partition health and broker configs.
 */
@Service
public class KafkaClusterAdminService {

    private final AdminClient adminClient;
    private final AdminCalls admin;

    public KafkaClusterAdminService(AdminClient adminClient, AdminCalls admin) {
        this.adminClient = adminClient;
        this.admin = admin;
    }

    /** Brokers plus a health summary (under replicated and offline partitions of all user topics). */
    public ClusterInfo describeCluster() {
        DescribeClusterResult cluster = adminClient.describeCluster();
        String clusterId = admin.await(cluster.clusterId(), "Describe cluster");
        Node controller = admin.await(cluster.controller(), "Describe cluster controller");
        Collection<Node> nodes = admin.await(cluster.nodes(), "Describe cluster nodes");
        Integer controllerId = controller == null || controller.isEmpty() ? null : controller.id();

        List<BrokerInfo> brokers = nodes.stream()
                .sorted(Comparator.comparingInt(Node::id))
                .map(node -> new BrokerInfo(node.id(), node.host(), node.port(), node.rack(),
                        controllerId != null && controllerId == node.id()))
                .toList();

        Collection<TopicListing> listings = admin.await(
                adminClient.listTopics(new ListTopicsOptions().listInternal(false)).listings(), "List topics");
        List<String> names = listings.stream().map(TopicListing::name).toList();

        int partitionCount = 0;
        int underReplicated = 0;
        int offline = 0;
        if (!names.isEmpty()) {
            Map<String, TopicDescription> descriptions = admin.await(
                    adminClient.describeTopics(names).allTopicNames(), "Describe topics");
            for (TopicDescription description : descriptions.values()) {
                for (TopicPartitionInfo partition : description.partitions()) {
                    partitionCount++;
                    if (partition.leader() == null) {
                        offline++;
                    }
                    if (partition.isr().size() < partition.replicas().size()) {
                        underReplicated++;
                    }
                }
            }
        }
        return new ClusterInfo(clusterId, controllerId, brokers.size(), brokers,
                names.size(), partitionCount, underReplicated, offline);
    }

    /** Effective configuration of one broker. Values of sensitive entries are hidden. */
    public List<BrokerConfigEntry> brokerConfigs(int brokerId) {
        Collection<Node> nodes = admin.await(adminClient.describeCluster().nodes(), "Describe cluster nodes");
        if (nodes.stream().noneMatch(node -> node.id() == brokerId)) {
            throw new ResourceNotFoundException("Broker not found: " + brokerId);
        }
        ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
        Map<ConfigResource, Config> configs = admin.await(
                adminClient.describeConfigs(List.of(resource)).all(), "Describe configs of broker " + brokerId);
        return configs.values().stream()
                .flatMap(config -> config.entries().stream())
                .map(this::toEntry)
                .sorted(Comparator.comparing(BrokerConfigEntry::name))
                .toList();
    }

    private BrokerConfigEntry toEntry(ConfigEntry entry) {
        boolean sensitive = entry.isSensitive();
        return new BrokerConfigEntry(
                entry.name(),
                sensitive ? null : entry.value(),
                entry.source().name(),
                entry.isReadOnly(),
                sensitive);
    }
}
