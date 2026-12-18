package org.example.analyticsservice.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.example.analyticsservice.dto.StreamEvent;
import org.example.analyticsservice.service.AnalyticsService;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class StreamEventConsumer {

    private final ObjectMapper objectMapper;
    private final AnalyticsService analyticsService;

    // Automatically receives records from the Kafka topic
    @KafkaListener(
            id = "streamEventListener",
            idIsGroup = false,
            topics = "${app.kafka.topic}"
    )
    public void consumeEvent(
            ConsumerRecord<String, String> record
    ) throws JsonProcessingException {

        log.info(
                "Received event. Key: {}, Partition: {}, Offset: {}",
                record.key(),
                record.partition(),
                record.offset()
        );

        // Parse the incoming JSON message
        JsonNode json = objectMapper.readTree(record.value());

        // Skip old console-based learning messages
        // Those messages used 'event' instead of 'eventType'
        if (!json.has("eventType") && json.has("event")) {

            log.warn(
                    "Skipping legacy console event at partition: {}, offset: {}",
                    record.partition(),
                    record.offset()
            );

            return;
        }

        // Convert JSON into a Java event object
        StreamEvent event = objectMapper.treeToValue(
                json,
                StreamEvent.class
        );

        // Reject incomplete application events
        if (event.eventId() == null
                || event.eventId().isBlank()
                || event.userId() == null
                || event.userId().isBlank()
                || event.streamId() == null
                || event.streamId().isBlank()
                || event.eventType() == null) {

            throw new IllegalArgumentException(
                    "Invalid stream event"
            );
        }

        // Process event and update live statistics
        analyticsService.processEvent(event);

        log.info(
                "Event processed. EventId: {}, Stream: {}, Type: {}",
                event.eventId(),
                event.streamId(),
                event.eventType()
        );
    }
}