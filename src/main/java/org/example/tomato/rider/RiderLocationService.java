package org.example.tomato.rider;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.dto.LatLng;
import org.springframework.data.geo.Circle;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.geo.Metrics;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Redis-backed geospatial store and presence tracker for riders.
 * Keys per Tomato_Database_Schema_Final.md §7:
 * - riders:geo (GEO sorted set: riderId -> lng, lat)
 * - riders:last_seen (Sorted set: riderId -> server epoch ms)
 * - rider:{id}:availability (Hash: capacity, occupied, reserved; advisory cache only)
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RiderLocationService {

    public static final String RIDERS_GEO_KEY = "riders:geo";
    public static final String RIDERS_LAST_SEEN_KEY = "riders:last_seen";

    private static final DefaultRedisScript<Long> UPSERT_LOCATION_SCRIPT = new DefaultRedisScript<>("""
            local existing = redis.call('ZSCORE', KEYS[2], ARGV[1])
            local incomingTs = tonumber(ARGV[4])
            if existing and tonumber(existing) > incomingTs then
                return 0
            end
            redis.call('GEOADD', KEYS[1], ARGV[2], ARGV[3], ARGV[1])
            redis.call('ZADD', KEYS[2], incomingTs, ARGV[1])
            return 1
            """, Long.class);

    private static final DefaultRedisScript<Long> REMOVE_IF_STALE_SCRIPT = new DefaultRedisScript<>("""
            local existing = redis.call('ZSCORE', KEYS[2], ARGV[1])
            local cutoff = tonumber(ARGV[2])
            if existing and tonumber(existing) <= cutoff then
                redis.call('ZREM', KEYS[1], ARGV[1])
                redis.call('ZREM', KEYS[2], ARGV[1])
                return 1
            end
            return 0
            """, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final TomatoProperties properties;

    public static String availabilityKey(Long riderId) {
        return "rider:" + riderId + ":availability";
    }

    /**
     * Atomically updates rider coordinates and server receive timestamp (ms).
     * Older concurrent pings will never overwrite a newer position.
     */
    public long recordLocation(Long riderId, double lat, double lng, long serverEpochMs) {
        Long updated = redisTemplate.execute(
                UPSERT_LOCATION_SCRIPT,
                List.of(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY),
                String.valueOf(riderId),
                String.valueOf(lng), // Redis GEO takes longitude first
                String.valueOf(lat),
                String.valueOf(serverEpochMs)
        );
        return updated == null ? 0L : updated;
    }

    public long recordLocationNow(Long riderId, double lat, double lng) {
        long nowMs = System.currentTimeMillis();
        recordLocation(riderId, lat, lng, nowMs);
        return nowMs;
    }

    public void updateAvailabilityCache(Long riderId, int capacity, int occupied, int reserved) {
        try {
            redisTemplate.opsForHash().putAll(availabilityKey(riderId), Map.of(
                    "capacity", String.valueOf(capacity),
                    "occupied", String.valueOf(occupied),
                    "reserved", String.valueOf(reserved)
            ));
        } catch (Exception ex) {
            // Cache is advisory only; never fail a committed SQL transaction
            log.warn("Failed to update availability cache for rider {}: {}", riderId, ex.getMessage());
        }
    }

    public boolean hasAdvisoryFreeCapacity(Long riderId) {
        try {
            List<Object> vals = redisTemplate.opsForHash().multiGet(
                    availabilityKey(riderId), List.of("capacity", "occupied", "reserved"));
            if (vals == null || vals.size() < 3 || vals.get(0) == null || vals.get(1) == null || vals.get(2) == null) {
                // Cache miss: treat as potentially eligible so MySQL decides authoritatively
                return true;
            }
            int cap = Integer.parseInt(vals.get(0).toString());
            int occ = Integer.parseInt(vals.get(1).toString());
            int res = Integer.parseInt(vals.get(2).toString());
            return (occ + res) < cap;
        } catch (Exception ex) {
            return true;
        }
    }

    public Optional<RiderSnapshot> getRiderLocationIfOnline(Long riderId) {
        long cutoffMs = offlineCutoffMs();
        try {
            String member = String.valueOf(riderId);
            Double lastSeen = redisTemplate.opsForZSet().score(RIDERS_LAST_SEEN_KEY, member);
            if (lastSeen == null || lastSeen.longValue() <= cutoffMs) {
                return Optional.empty();
            }
            List<Point> points = redisTemplate.opsForGeo().position(RIDERS_GEO_KEY, member);
            if (points == null || points.isEmpty() || points.get(0) == null) {
                return Optional.empty();
            }
            Point p = points.get(0);
            LatLng latLng = new LatLng(
                    BigDecimal.valueOf(p.getY()).setScale(6, RoundingMode.HALF_UP),
                    BigDecimal.valueOf(p.getX()).setScale(6, RoundingMode.HALF_UP)
            );
            return Optional.of(new RiderSnapshot(riderId, latLng, Instant.ofEpochMilli(lastSeen.longValue())));
        } catch (Exception ex) {
            log.warn("Redis error reading location for rider {}: {}", riderId, ex.getMessage());
            return Optional.empty();
        }
    }

    public boolean isOnline(Long riderId) {
        try {
            Double lastSeen = redisTemplate.opsForZSet().score(RIDERS_LAST_SEEN_KEY, String.valueOf(riderId));
            return lastSeen != null && lastSeen.longValue() > offlineCutoffMs();
        } catch (Exception ex) {
            log.warn("Redis error checking presence for rider {}: {}", riderId, ex.getMessage());
            return false;
        }
    }

    /**
     * Queries Redis GEO for nearest online riders within radiusKm, sorted ascending by distance.
     * Applies query-time presence check against offline threshold and advisory capacity filter.
     */
    public List<CandidateRider> findNearestEligibleRiders(double pickupLat, double pickupLng, double radiusKm, int limit) {
        long cutoffMs = offlineCutoffMs();
        Circle searchArea = new Circle(
                new Point(pickupLng, pickupLat),
                new Distance(radiusKm, Metrics.KILOMETERS)
        );
        RedisGeoCommands.GeoRadiusCommandArgs args = RedisGeoCommands.GeoRadiusCommandArgs.newGeoRadiusArgs()
                .includeDistance()
                .sortAscending()
                .limit(limit);

        GeoResults<RedisGeoCommands.GeoLocation<String>> results =
                redisTemplate.opsForGeo().radius(RIDERS_GEO_KEY, searchArea, args);
        if (results == null) {
            return Collections.emptyList();
        }

        List<GeoCandidate> parsed = new ArrayList<>();
        for (GeoResult<RedisGeoCommands.GeoLocation<String>> geoResult : results) {
            String member = geoResult.getContent().getName();
            Long riderId;
            try {
                riderId = Long.parseLong(member);
            } catch (NumberFormatException ignored) {
                continue;
            }
            double distKm = geoResult.getDistance() != null ? geoResult.getDistance().getValue() : 0.0;
            parsed.add(new GeoCandidate(riderId, member, distKm));
        }
        if (parsed.isEmpty()) {
            return Collections.emptyList();
        }

        // Single pipelined round-trip checks last_seen + advisory capacity using raw RedisConnection commands
        // (avoids ClassCastException because executePipelined wraps the connection in a JDK proxy).
        byte[] lastSeenKeyBytes = RIDERS_LAST_SEEN_KEY.getBytes(StandardCharsets.UTF_8);
        byte[] capField = "capacity".getBytes(StandardCharsets.UTF_8);
        byte[] occField = "occupied".getBytes(StandardCharsets.UTF_8);
        byte[] resField = "reserved".getBytes(StandardCharsets.UTF_8);
        List<Object> pipeResults = redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            for (GeoCandidate c : parsed) {
                connection.zSetCommands().zScore(lastSeenKeyBytes, c.member().getBytes(StandardCharsets.UTF_8));
                connection.hashCommands().hMGet(
                        availabilityKey(c.riderId()).getBytes(StandardCharsets.UTF_8),
                        capField, occField, resField);
            }
            return null;
        });

        List<CandidateRider> candidates = new ArrayList<>();
        for (int i = 0; i < parsed.size(); i++) {
            GeoCandidate c = parsed.get(i);
            Object lastSeenObj = (pipeResults != null && pipeResults.size() > i * 2) ? pipeResults.get(i * 2) : null;
            Long lastSeenMs = parseLongOrNull(lastSeenObj);
            if (lastSeenMs == null || lastSeenMs <= cutoffMs) {
                continue;
            }
            Object availObj = (pipeResults != null && pipeResults.size() > i * 2 + 1) ? pipeResults.get(i * 2 + 1) : null;
            if (!isAdvisoryFree(availObj)) {
                continue;
            }
            candidates.add(new CandidateRider(c.riderId(), c.distanceKm()));
        }
        return candidates;
    }

    private Long parseLongOrNull(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number n) {
            return n.longValue();
        }
        String s = toUtf8String(value);
        if (s == null || s.isBlank()) {
            return null;
        }
        try {
            return (long) Double.parseDouble(s);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private String toUtf8String(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return value.toString();
    }

    private boolean isAdvisoryFree(Object availObj) {
        if (!(availObj instanceof List<?> vals) || vals.size() < 3) {
            return true; // Cache miss: treat as potentially eligible so MySQL decides authoritatively
        }
        String capStr = toUtf8String(vals.get(0));
        String occStr = toUtf8String(vals.get(1));
        String resStr = toUtf8String(vals.get(2));
        if (capStr == null || occStr == null || resStr == null) {
            return true;
        }
        try {
            int cap = Integer.parseInt(capStr);
            int occ = Integer.parseInt(occStr);
            int res = Integer.parseInt(resStr);
            return (occ + res) < cap;
        } catch (Exception ex) {
            return true;
        }
    }

    private record GeoCandidate(Long riderId, String member, double distanceKm) {
    }

    /**
     * Finds rider IDs whose last_seen timestamp is at or before offline cutoff and removes them atomically
     * only if no fresh ping arrived in the meantime.
     */
    public List<Long> sweepStaleRiders() {
        long cutoffMs = offlineCutoffMs();
        Set<String> staleMembers = redisTemplate.opsForZSet()
                .rangeByScore(RIDERS_LAST_SEEN_KEY, Double.NEGATIVE_INFINITY, (double) cutoffMs, 0, 500);
        if (staleMembers == null || staleMembers.isEmpty()) {
            return Collections.emptyList();
        }
        List<Long> removed = new ArrayList<>();
        for (String member : staleMembers) {
            Long result = redisTemplate.execute(
                    REMOVE_IF_STALE_SCRIPT,
                    List.of(RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY),
                    member,
                    String.valueOf(cutoffMs)
            );
            if (result != null && result == 1L) {
                try {
                    removed.add(Long.parseLong(member));
                } catch (NumberFormatException ignored) {
                }
            }
        }
        return removed;
    }

    public void removeRiders(Collection<Long> riderIds) {
        if (riderIds == null || riderIds.isEmpty()) {
            return;
        }
        try {
            Object[] members = riderIds.stream().map(String::valueOf).toArray();
            redisTemplate.opsForZSet().remove(RIDERS_GEO_KEY, members);
            redisTemplate.opsForZSet().remove(RIDERS_LAST_SEEN_KEY, members);
        } catch (Exception ex) {
            log.warn("Failed to remove riders from Redis GEO: {}", ex.getMessage());
        }
    }

    public long offlineCutoffMs() {
        return System.currentTimeMillis() - (properties.getDispatch().getRiderOfflineSeconds() * 1000L);
    }

    /**
     * Counts riders whose last_seen timestamp is strictly newer than the offline cutoff (O(log N) in Redis).
     */
    public long countOnlineRiders() {
        try {
            Long count = redisTemplate.opsForZSet().count(
                    RIDERS_LAST_SEEN_KEY,
                    (double) (offlineCutoffMs() + 1),
                    Double.POSITIVE_INFINITY
            );
            return count == null ? 0L : count;
        } catch (Exception ex) {
            log.warn("Redis error counting online riders: {}", ex.getMessage());
            return 0L;
        }
    }

    public record CandidateRider(Long riderId, double distanceKm) {
    }

    public record RiderSnapshot(Long riderId, LatLng location, Instant lastSeen) {
    }
}
