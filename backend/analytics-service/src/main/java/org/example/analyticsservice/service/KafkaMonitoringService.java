package org.example.analyticsservice.service;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaMonitoringService {

    private final Admin admin;

    // Topic name from application.yml
    @Value("${app.kafka.topic}")
    private String topicName;

    // Consumer group from application.yml
    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    public KafkaMonitoringService(Admin admin) {
        this.admin = admin;
    }

    // Retrieve Kafka cluster information
    public Map<String, Object> getClusterInformation()
            throws Exception {

        // Retrieve available Kafka brokers
        var brokers = admin.describeCluster()
                .nodes()
                .get(5, TimeUnit.SECONDS);

        // Retrieve topic partition information
        var topic = admin.describeTopics(List.of(topicName))
                .allTopicNames()
                .get(5, TimeUnit.SECONDS)
                .get(topicName);

        var partitions = topic.partitions()
                .stream()
                .map(partition -> {

                    Map<String, Object> data =
                            new LinkedHashMap<>();

                    Integer leader =
                            partition.leader() == null
                            || partition.leader().id() < 0
                            ? null
                            : partition.leader().id();

                    data.put("partition", partition.partition());

                    data.put("leader", leader);

                    // All assigned replicas
                    data.put("replicas", partition.replicas()
                            .stream()
                            .map(Node::id)
                            .toList());

                    // Assigned replicas excluding the leader
                    data.put("followers", partition.replicas()
                            .stream()
                            .map(Node::id)
                            .filter(id -> !id.equals(leader))
                            .toList());

                    // Currently in-sync replicas
                    data.put("isr", partition.isr()
                            .stream()
                            .map(Node::id)
                            .toList());

                    return data;

                })
                .toList();

        Map<String, Object> response = new LinkedHashMap<>();

        response.put("topic", topicName);
        response.put("brokerCount", brokers.size());

        response.put("brokers", brokers.stream()
                .map(Node::id)
                .sorted()
                .toList());

        response.put("partitionCount", partitions.size());
        response.put("partitions", partitions);

        return response;
    }

    // Retrieve consumer lag for every partition
    public Map<String, Object> getConsumerLag()
            throws Exception {

        // Retrieve topic information
        var topic = admin.describeTopics(List.of(topicName))
                .allTopicNames()
                .get(5, TimeUnit.SECONDS)
                .get(topicName);

        Map<TopicPartition, OffsetSpec> offsetRequest =
                new HashMap<>();

        // Request latest offset for every partition
        topic.partitions().forEach(partition -> {

            TopicPartition topicPartition =
                    new TopicPartition(
                            topicName,
                            partition.partition()
                    );

            offsetRequest.put(
                    topicPartition,
                    OffsetSpec.latest()
            );
        });

        // Latest partition offsets
        var latestOffsets = admin.listOffsets(offsetRequest)
                .all()
                .get(5, TimeUnit.SECONDS);

        // Consumer group committed offsets
        var committedOffsets = admin
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS);

        var partitions = offsetRequest.keySet()
                .stream()
                .sorted(Comparator.comparingInt(
                        TopicPartition::partition))
                .map(partition -> {

                    long latestOffset = latestOffsets
                            .get(partition)
                            .offset();

                    var committed =
                            committedOffsets.get(partition);

                    Long committedOffset = committed == null
                            ? null
                            : committed.offset();

                    // Calculate pending offset distance
                    Long lag = committedOffset == null
                            ? null
                            : latestOffset - committedOffset;

                    Map<String, Object> data =
                            new LinkedHashMap<>();

                    data.put("partition", partition.partition());

                    data.put("latestOffset", latestOffset);

                    data.put("committedOffset", committedOffset);

                    data.put("lag", lag);

                    return data;

                })
                .toList();

        Map<String, Object> response = new LinkedHashMap<>();

        response.put("consumerGroup", groupId);
        response.put("topic", topicName);
        response.put("partitions", partitions);

        return response;
    }
}