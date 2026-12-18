
package org.example.streamservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.example.streamservice.dto.PublishResponse;
import org.example.streamservice.dto.StreamEvent;
import org.example.streamservice.dto.StreamEventRequest;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class KafkaProducerService {

    // Spring abstraction for publishing Kafka messages
    private final KafkaTemplate<String, String> kafkaTemplate;

    // Converts Java objects into JSON
    private final ObjectMapper objectMapper;

    // Reads topic name from application.properties
    @Value("${app.kafka.topic}")
    private String topic;

    public CompletableFuture<PublishResponse> publishEvent(
            StreamEventRequest request
    ) throws JsonProcessingException {

        // Create a new event with a unique ID and timestamp
        StreamEvent event = new StreamEvent(
                UUID.randomUUID().toString(),
                request.userId(),
                request.streamId(),
                request.eventType(),
                request.message(),
                Instant.now()
        );

        // Convert event object into JSON
        String payload = objectMapper.writeValueAsString(event);

        // Same user ID maps to the same partition
        // with default keyed partitioning and unchanged partition count
        String key = event.userId();

        log.info("Publishing event: {}, Key: {}",
                event.eventId(), key);

        // Publish event asynchronously
        return kafkaTemplate.send(topic, key, payload)

                // Execute after successful broker acknowledgment
                .thenApply(result -> {

                    // Extract Kafka partition and offset information
                    var metadata = result.getRecordMetadata();

                    log.info(
                            "Published successfully. Topic: {}, Partition: {}, Offset: {}",
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset()
                    );

                    // Return Kafka publishing information
                    return new PublishResponse(
                            event.eventId(),
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset(),
                            "PUBLISHED"
                    );
                })

                // Handle asynchronous publishing failures
                .whenComplete((response, error) -> {

                    if (error != null) {
                        log.error(
                                "Failed to publish event: {}",
                                event.eventId(),
                                error
                        );
                    }
                });
    }
}
