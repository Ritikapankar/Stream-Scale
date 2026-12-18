package org.example.streamservice.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.example.streamservice.enums.EventType;

public record StreamEventRequest(

        // Identifies the viewer
        @NotBlank
        String userId,

        // Identifies the live stream
        @NotBlank
        String streamId,

        // Type of viewer activity
        @NotNull
        EventType eventType,

        // Optional comment message
        String message

) {
}