package org.example.streamservice.dto;

import org.example.streamservice.enums.EventType;
import java.time.Instant;

public record StreamEvent(

        String eventId,
        String userId,
        String streamId,
        EventType eventType,
        String message,
        Instant timestamp

) {
}