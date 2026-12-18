package org.example.streamservice.controller;

import java.util.concurrent.CompletableFuture;

import org.example.streamservice.dto.PublishResponse;
import org.example.streamservice.dto.StreamEventRequest;
import org.example.streamservice.service.KafkaProducerService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.fasterxml.jackson.core.JsonProcessingException;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

@RestController
@RequestMapping("/api/streams")
@RequiredArgsConstructor
public class StreamEventController {

       private final KafkaProducerService kafkaProducerService;


        @PostMapping("/events")
        public CompletableFuture<PublishResponse> publishEvent( @Valid @RequestBody StreamEventRequest request) throws JsonProcessingException {
            return kafkaProducerService.publishEvent(request);
        }


    }

