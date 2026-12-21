package org.example.analyticsservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.example.analyticsservice.dto.StreamEvent;
import org.example.analyticsservice.dto.StreamStatistics;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AnalyticsService {

    private final StringRedisTemplate redisTemplate;

    // Redis script executes event processing atomically
    private static final DefaultRedisScript<Long> EVENT_SCRIPT =
            new DefaultRedisScript<>("""

                    local statsKey = KEYS[1]
                    local viewersKey = KEYS[2]
                    local processedKey = KEYS[3]

                    local eventId = ARGV[1]
                    local userId = ARGV[2]
                    local eventType = ARGV[3]

                    -- Check whether this event is already processed
                    if redis.call('SISMEMBER', processedKey, eventId) == 1 then
                        return 0
                    end

                    -- Process the event based on event type
                    if eventType == 'JOIN' then

                        redis.call('SADD', viewersKey, userId)
                        redis.call('HINCRBY', statsKey, 'totalJoins', 1)

                    elseif eventType == 'LEAVE' then

                        redis.call('SREM', viewersKey, userId)
                        redis.call('HINCRBY', statsKey, 'totalLeaves', 1)

                    elseif eventType == 'LIKE' then

                        redis.call('HINCRBY', statsKey, 'totalLikes', 1)

                    elseif eventType == 'COMMENT' then

                        redis.call('HINCRBY', statsKey, 'totalComments', 1)

                    elseif eventType == 'SHARE' then

                        redis.call('HINCRBY', statsKey, 'totalShares', 1)

                    else

                        return redis.error_reply('Unsupported event type')

                    end

                    -- Update active viewer count
                    local activeViewers = redis.call('SCARD', viewersKey)

                    redis.call(
                        'HSET',
                        statsKey,
                        'activeViewers',
                        activeViewers
                    )

                    -- Increment total number of processed events
                    redis.call('HINCRBY', statsKey, 'totalEvents', 1)

                    -- Mark event as processed
                    redis.call('SADD', processedKey, eventId)

                    return 1

                    """, Long.class);


    // Process incoming Kafka event
    public void processEvent(StreamEvent event) {

        String streamId = event.streamId();

        Long result = redisTemplate.execute(
                EVENT_SCRIPT,

                List.of(
                        statsKey(streamId),
                        viewersKey(streamId),
                        processedKey(streamId)
                ),

                event.eventId(),
                event.userId(),
                event.eventType().name()
        );

        if (result == null) {

            throw new IllegalStateException(
                    "Redis event processing returned no result"
            );
        }

        if (result == 0) {

            log.warn(
                    "Duplicate event skipped. EventId: {}",
                    event.eventId()
            );

            return;
        }

        log.debug(
                "Event saved in Redis. EventId: {}, Stream: {}",
                event.eventId(),
                streamId
        );
    }


    // Retrieve live statistics from Redis
    public StreamStatistics getStatistics(String streamId) {

        Map<Object, Object> stats = redisTemplate
                .opsForHash()
                .entries(statsKey(streamId));

        return new StreamStatistics(

                streamId,

                getLong(stats, "activeViewers"),

                getLong(stats, "totalJoins"),

                getLong(stats, "totalLeaves"),

                getLong(stats, "totalLikes"),

                getLong(stats, "totalComments"),

                getLong(stats, "totalShares"),

                getLong(stats, "totalEvents")

        );
    }


    // Convert Redis string values into long
    private long getLong(
            Map<Object, Object> stats,
            String field
    ) {

        Object value = stats.get(field);

        return value == null
                ? 0L
                : Long.parseLong(value.toString());
    }


    private String statsKey(String streamId) {

        return "streamscale:stream:" + streamId + ":stats";
    }


    private String viewersKey(String streamId) {

        return "streamscale:stream:" + streamId + ":viewers";
    }


    private String processedKey(String streamId) {

        return "streamscale:stream:" + streamId + ":processed";
    }
}