
package org.example.analyticsservice.controller;

import lombok.RequiredArgsConstructor;

import org.example.analyticsservice.dto.StreamStatistics;
import org.example.analyticsservice.service.AnalyticsService;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/analytics")
@RequiredArgsConstructor
@CrossOrigin(origins = "http://localhost:8081")
public class AnalyticsController {

    private final AnalyticsService analyticsService;

    // Returns current statistics of a specific live stream
    @GetMapping("/{streamId}")
    public StreamStatistics getStatistics(
            @PathVariable("streamId") String streamId
    ) {

        return analyticsService.getStatistics(streamId);
    }
}
