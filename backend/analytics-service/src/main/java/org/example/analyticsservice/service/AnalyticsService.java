package org.example.analyticsservice.service;

import org.example.analyticsservice.dto.StreamEvent;
import org.example.analyticsservice.dto.StreamStatistics;
import org.springframework.stereotype.Service;

import java.util.HashSet;
import java.util.Set;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class AnalyticsService {

    // Stores independent statistics for every live stream.
    // ConcurrentHashMap supports access from multiple consumer threads.
    private final Map<String, StreamState> streams =
            new ConcurrentHashMap<>();

    public void processEvent(StreamEvent event) {

        // Create stream state if this is its first event
        StreamState state = streams.computeIfAbsent(
                event.streamId(),
                id -> new StreamState()
        );

        state.process(event);
    }

    public StreamStatistics getStatistics(String streamId) {

        StreamState state = streams.get(streamId);

        // Return empty statistics for an unknown stream
        if (state == null) {
            return new StreamStatistics(
                    streamId, 0, 0, 0, 0, 0, 0, 0
            );
        }

        return state.snapshot(streamId);
    }

    private static class StreamState {

        // Tracks unique currently active viewers
        private final Set<String> activeViewers = new HashSet<>();

        // Tracks already processed event IDs
        private final Set<String> processedEvents = new HashSet<>();

        private long totalJoins;
        private long totalLeaves;
        private long totalLikes;
        private long totalComments;
        private long totalShares;
        private long totalEvents;

        // Synchronization protects shared state from concurrent updates
        private synchronized void process(StreamEvent event) {

            // Ignore duplicate events within this application instance
            if (!processedEvents.add(event.eventId())) {
                return;
            }

            switch (event.eventType()) {

                case JOIN -> {

                    // The same viewer should not be counted twice
                    activeViewers.add(event.userId());
                    totalJoins++;
                }

                case LEAVE -> {

                    // Remove viewer from the active viewer set
                    activeViewers.remove(event.userId());
                    totalLeaves++;
                }

                case LIKE -> totalLikes++;

                case COMMENT -> totalComments++;

                case SHARE -> totalShares++;
            }

            totalEvents++;
        }

        // Return a consistent snapshot of current stream statistics
        private synchronized StreamStatistics snapshot(String streamId) {

            return new StreamStatistics(
                    streamId,
                    activeViewers.size(),
                    totalJoins,
                    totalLeaves,
                    totalLikes,
                    totalComments,
                    totalShares,
                    totalEvents
            );
        }
    }
}
