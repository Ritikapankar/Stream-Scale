package org.example.analyticsservice.dto;

// Represents current statistics of a live stream
public record StreamStatistics(

        String streamId,
        long activeViewers,
        long totalJoins,
        long totalLeaves,
        long totalLikes,
        long totalComments,
        long totalShares,
        long totalEvents

) {
}