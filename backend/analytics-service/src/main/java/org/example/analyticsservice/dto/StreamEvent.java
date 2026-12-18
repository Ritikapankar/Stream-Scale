package org.example.analyticsservice.dto;

import org.example.analyticsservice.enums.EventType;

import java.time.Instant;

// Represents an event received from Kafka
public record StreamEvent(

        String eventId,
        String userId,
        String streamId,
        EventType eventType,
        String message,
        Instant timestamp

) {
}