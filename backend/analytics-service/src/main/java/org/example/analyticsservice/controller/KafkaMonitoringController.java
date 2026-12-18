package org.example.analyticsservice.controller;

import org.example.analyticsservice.service.KafkaMonitoringService;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.*;
import java.util.Map;
import java.util.Objects;

@RestController
@RequestMapping("/api/kafka")
@CrossOrigin(origins = "http://localhost:8081")
public class KafkaMonitoringController {

    private final KafkaMonitoringService monitoringService;
    private final KafkaListenerEndpointRegistry registry;

    public KafkaMonitoringController(
            KafkaMonitoringService monitoringService,
            KafkaListenerEndpointRegistry registry) {

        this.monitoringService = monitoringService;
        this.registry = registry;
    }

    // Retrieve brokers, partitions, leaders and ISR
    @GetMapping("/cluster")
    public Map<String, Object> getCluster() throws Exception {

        return monitoringService.getClusterInformation();
    }

    // Retrieve consumer lag for each partition
    @GetMapping("/lag")
    public Map<String, Object> getConsumerLag() throws Exception {

        return monitoringService.getConsumerLag();
    }

    // Retrieve registered Kafka listener
    private MessageListenerContainer getListener() {

        return Objects.requireNonNull(
                registry.getListenerContainer("streamEventListener")
        );
    }

    // Pause Kafka consumer
    @PostMapping("/consumer/pause")
    public Map<String, String> pauseConsumer() {

        getListener().pause();

        return Map.of("status", "PAUSE_REQUESTED");
    }

    // Resume Kafka consumer
    @PostMapping("/consumer/resume")
    public Map<String, String> resumeConsumer() {

        getListener().resume();

        return Map.of("status", "RESUME_REQUESTED");
    }

    // Retrieve actual consumer status
    @GetMapping("/consumer/status")
    public Map<String, Boolean> getConsumerStatus() {

        var listener = getListener();

        return Map.of(
                "running", listener.isRunning(),
                "pauseRequested", listener.isPauseRequested(),
                "paused", listener.isContainerPaused()
        );
    }
}