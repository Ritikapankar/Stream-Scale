package org.example.streamservice.dto;

public record PublishResponse(

        String eventId,
        String topic,
        int partition,
        long offset,
        String status

) {
}