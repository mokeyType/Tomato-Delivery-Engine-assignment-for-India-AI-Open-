package org.example.tomato.dispatch;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.rider.RiderLocationService;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class DispatchScheduler {

    private final DispatchService dispatchService;
    private final RiderLocationService riderLocationService;

    @Scheduled(fixedDelayString = "${tomato.dispatch.expiry-poll-ms:1000}")
    public void sweepExpiredOffers() {
        try {
            int expired = dispatchService.expireDueOffers();
            if (expired > 0) {
                log.info("Expired {} pending offer(s)", expired);
            }
        } catch (Exception ex) {
            log.warn("Error during offer expiry sweep: {}", ex.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${tomato.dispatch.retry-poll-ms:1000}")
    public void retryDueWaitingOrders() {
        try {
            dispatchService.wakeDueWaitingOrders(25);
        } catch (Exception ex) {
            log.warn("Error during waiting-order retry sweep: {}", ex.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${tomato.dispatch.stale-rider-sweep-ms:10000}")
    public void sweepStaleRiders() {
        try {
            List<Long> removed = riderLocationService.sweepStaleRiders();
            for (Long riderId : removed) {
                log.info("Rider {} went offline (removed from Redis GEO)", riderId);
                dispatchService.handleRiderOffline(riderId);
            }
        } catch (Exception ex) {
            log.warn("Error during stale rider sweep: {}", ex.getMessage());
        }
    }
}
