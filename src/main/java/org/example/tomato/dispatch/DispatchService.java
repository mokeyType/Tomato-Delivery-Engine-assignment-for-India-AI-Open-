package org.example.tomato.dispatch;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.common.tx.TransactionRetryExecutor;
import org.example.tomato.event.OutboxService;
import org.example.tomato.order.DispatchState;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.rider.Rider;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.rider.RiderRepository;
import org.example.tomato.tracking.SseTrackingGateway;
import org.example.tomato.tracking.TrackingDtos;
import org.example.tomato.tracking.TrackingService;
import org.example.tomato.user.UserRole;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Authoritative dispatch engine.
 * Strict lock order across all paths: order -> offer (if any) -> rider -> assignment (if any).
 * Never holds SQL locks across Redis/Kafka/network I/O.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DispatchService {

    private final OrderRepository orderRepository;
    private final OfferRepository offerRepository;
    private final AssignmentRepository assignmentRepository;
    private final RiderRepository riderRepository;
    private final RiderLocationService riderLocationService;
    private final OutboxService outboxService;
    private final RouteBatchingEvaluator routeBatchingEvaluator;
    private final SurgeEvaluator surgeEvaluator;
    private final SseTrackingGateway sseTrackingGateway;
    private final TransactionTemplate transactionTemplate;
    private final TransactionRetryExecutor retryExecutor;
    private final TomatoProperties properties;
    private final ConcurrentHashMap<Long, Long> lastDelayNoticeMs = new ConcurrentHashMap<>();

    public DispatchDtos.OffersResponse listPendingOffers(AuthenticatedUser actor, Long riderId) {
        requireMatchingRider(actor, riderId);
        List<DispatchDtos.OfferSummary> items = transactionTemplate.execute(status -> {
            Instant dbNow = orderRepository.currentDatabaseTime();
            return offerRepository.findActivePendingByRiderId(riderId, dbNow).stream()
                    .map(o -> new DispatchDtos.OfferSummary(o.getId(), o.getOrderId()))
                    .toList();
        });
        return new DispatchDtos.OffersResponse(items == null ? List.of() : items);
    }

    /**
     * Attempts to offer a READY/WAITING order to the fairest eligible online rider.
     * Priority: lowest attempt count for this order -> lowest ranking score (distance minus batching bonus) -> riderId.
     * Retains per-rider cooldown (measured from resolved_at) and max attempts per rider per order as safety guards.
     * Safe to invoke concurrently and repeatedly on duplicate Kafka events.
     */
    public boolean attemptDispatchOrder(Long orderId) {
        DispatchContext ctx = transactionTemplate.execute(status -> {
            Order order = orderRepository.findById(orderId).orElse(null);
            if (order == null || order.getStatus() != OrderStatus.READY || order.getDispatchState() != DispatchState.WAITING) {
                return null;
            }
            if (offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)
                    || assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)) {
                return null;
            }
            Instant dbNow = orderRepository.currentDatabaseTime();
            Map<Long, RiderAttemptStats> attemptStats = loadAttemptStatsByOrder(orderId);
            return new DispatchContext(
                    order,
                    order.getPickupLatitude().doubleValue(),
                    order.getPickupLongitude().doubleValue(),
                    attemptStats,
                    dbNow
            );
        });

        if (ctx == null) {
            return false;
        }

        int maxAttempts = Math.max(1, properties.getDispatch().getMaxOffersPerRiderPerOrder());
        long cooldownSeconds = Math.max(0L, properties.getDispatch().getExclusionWindowSeconds());
        Instant cooldownSince = ctx.dbNow().minusSeconds(cooldownSeconds);

        // Compute live surge snapshot strictly OUTSIDE any SQL write lock
        SurgeEvaluator.SurgeSnapshot surge = surgeEvaluator.evaluateCurrent();
        double searchRadiusKm = resolveSearchRadiusKm(ctx.order(), ctx.dbNow(), surge);

        // Redis candidate lookup happens strictly OUTSIDE any SQL transaction/lock.
        // Start with 50 candidates; if every returned rider is exhausted/on cooldown, expand once to 200
        // so unattempted riders are never hidden behind previously attempted closer riders.
        List<RiderLocationService.CandidateRider> eligibleCandidates = List.of();
        int[] candidateLimits = {50, 200};
        for (int limit : candidateLimits) {
            List<RiderLocationService.CandidateRider> candidates;
            try {
                candidates = riderLocationService.findNearestEligibleRiders(
                        ctx.pickupLat(), ctx.pickupLng(), searchRadiusKm, limit);
            } catch (Exception ex) {
                log.warn("Redis unavailable during dispatch search for order {}: {}", orderId, ex.getMessage());
                scheduleRetry(orderId, 5);
                return false;
            }

            eligibleCandidates = candidates.stream()
                    .filter(c -> isRiderEligibleForOrder(ctx.attemptStats().get(c.riderId()), maxAttempts, cooldownSince))
                    .toList();
            if (!eligibleCandidates.isEmpty() || candidates.size() < limit) {
                break;
            }
        }

        // Batch-load active orders for ALL eligible candidates in 1-2 SQL queries (zero N+1).
        java.util.Map<Long, List<Order>> activeOrdersByRider = eligibleCandidates.isEmpty()
                ? java.util.Map.of()
                : loadActiveOrdersByRider(eligibleCandidates.stream()
                        .map(RiderLocationService.CandidateRider::riderId).toList());

        // Rank candidates strictly by:
        // 1. Lowest attempt count for this order (prevents starvation & A->B->A->B cycles)
        // 2. Lowest ranking score (distance minus route-batching/surge bonus)
        // 3. Lowest rider ID (deterministic tie-breaker)
        List<RankedCandidate> ranked = new java.util.ArrayList<>();
        for (RiderLocationService.CandidateRider candidate : eligibleCandidates) {
            List<Order> activeOrders = activeOrdersByRider.getOrDefault(candidate.riderId(), List.of());
            RouteBatchingEvaluator.BatchDecision decision = routeBatchingEvaluator.evaluate(
                    ctx.order(), activeOrders, candidate.distanceKm(), surge.effectiveBatchBonusKm());
            if (!decision.eligible()) {
                continue;
            }
            RiderAttemptStats stats = ctx.attemptStats().get(candidate.riderId());
            int attemptCount = stats == null ? 0 : stats.attemptCount();
            ranked.add(new RankedCandidate(candidate, decision, attemptCount));
        }
        ranked.sort(java.util.Comparator
                .comparingInt(RankedCandidate::attemptCount)
                .thenComparingDouble(rc -> rc.decision().rankingScore())
                .thenComparingLong(rc -> rc.candidate().riderId()));

        for (RankedCandidate rc : ranked) {
            Long riderId = rc.candidate().riderId();
            OfferAttemptResult result = tryCreateOffer(orderId, riderId, rc.decision(), surge, maxAttempts, cooldownSeconds);
            if (result.cacheState() != null) {
                refreshCache(result.cacheState());
            }
            if (result.status() == OfferAttemptStatus.OFFERED) {
                lastDelayNoticeMs.remove(orderId);
                log.info("Created offer {} for order {} -> rider {} (attempt={}/{}, {} km, batched={}, detour={} km, surge={} x{}, radius={} km)",
                        result.offerId(), orderId, riderId,
                        rc.attemptCount() + 1, maxAttempts,
                        String.format("%.3f", rc.candidate().distanceKm()),
                        rc.decision().batched(), rc.decision().extraDetourKm(),
                        surge.surgeLevel(), surge.surgeRatio(), searchRadiusKm);
                return true;
            }
            if (result.status() == OfferAttemptStatus.ORDER_NOT_ELIGIBLE) {
                return false;
            }
            // RIDER_FULL / RIDER_SKIPPED: continue to next ranked candidate
        }

        // No eligible candidate right now; keep order durable in WAITING and retry shortly
        if (ctx.order().getReadyAt() != null && ctx.dbNow() != null) {
            long waitSec = Math.max(0L, Duration.between(ctx.order().getReadyAt(), ctx.dbNow()).getSeconds());
            long cancelSec = properties.getDispatch().getNoRiderCancelSeconds();
            if (waitSec >= 20 && cancelSec > waitSec) {
                long remainingSec = cancelSec - waitSec;
                long nowMs = System.currentTimeMillis();
                Long prevNotice = lastDelayNoticeMs.get(orderId);
                if (prevNotice == null || (nowMs - prevNotice) >= 15_000L) {
                    lastDelayNoticeMs.put(orderId, nowMs);
                    String notice = TrackingService.formatSearchingNotice(searchRadiusKm, remainingSec);
                    log.info("Order {} reached max search radius ({} km) — still searching; auto-cancel/refund in {}s (est extra wait {}s)",
                            orderId, searchRadiusKm, remainingSec, surge.estimatedExtraWaitSeconds());
                    sseTrackingGateway.publishEvent(new TrackingDtos.TrackingEvent(
                            "DISPATCH_DELAY_NOTICE",
                            orderId,
                            OrderStatus.READY,
                            DispatchState.WAITING,
                            null,
                            null,
                            null,
                            ctx.dbNow(),
                            notice,
                            searchRadiusKm,
                            remainingSec
                    ));
                }
            }
        }
        scheduleRetry(orderId, 5);
        return false;
    }

    private java.util.Map<Long, List<Order>> loadActiveOrdersByRider(List<Long> riderIds) {
        java.util.Map<Long, List<Order>> result = transactionTemplate.execute(status -> {
            List<Assignment> activeAssignments = assignmentRepository.findActiveByRiderIds(riderIds);
            if (activeAssignments == null || activeAssignments.isEmpty()) {
                return java.util.Map.of();
            }
            List<Long> orderIds = activeAssignments.stream()
                    .map(Assignment::getOrderId)
                    .distinct()
                    .toList();
            java.util.Map<Long, Order> ordersById = new java.util.HashMap<>();
            for (Order o : orderRepository.findAllById(orderIds)) {
                ordersById.put(o.getId(), o);
            }
            java.util.Map<Long, List<Order>> byRider = new java.util.HashMap<>();
            for (Assignment a : activeAssignments) {
                Order o = ordersById.get(a.getOrderId());
                if (o != null) {
                    byRider.computeIfAbsent(a.getRiderId(), k -> new java.util.ArrayList<>()).add(o);
                }
            }
            return byRider;
        });
        return result == null ? java.util.Map.of() : result;
    }

    private OfferAttemptResult tryCreateOffer(Long orderId,
                                              Long riderId,
                                              RouteBatchingEvaluator.BatchDecision batchDecision,
                                              SurgeEvaluator.SurgeSnapshot surge,
                                              int maxAttempts,
                                              long cooldownSeconds) {
        return retryExecutor.execute("create-offer-" + orderId, () -> {
            Order order = orderRepository.findByIdForUpdate(orderId).orElse(null);
            if (order == null || order.getStatus() != OrderStatus.READY || order.getDispatchState() != DispatchState.WAITING) {
                return new OfferAttemptResult(OfferAttemptStatus.ORDER_NOT_ELIGIBLE, null, null);
            }
            if (offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)
                    || assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)) {
                return new OfferAttemptResult(OfferAttemptStatus.ORDER_NOT_ELIGIBLE, null, null);
            }

            // Revalidate attempt limit & cooldown authoritatively under the order lock
            Instant dbNow = orderRepository.currentDatabaseTime();
            RiderAttemptStats freshStats = loadAttemptStatsForRider(orderId, riderId);
            if (!isRiderEligibleForOrder(freshStats, maxAttempts, dbNow.minusSeconds(cooldownSeconds))) {
                return new OfferAttemptResult(OfferAttemptStatus.RIDER_FULL, null, null);
            }

            Rider rider = riderRepository.findByIdForUpdate(riderId).orElse(null);
            if (rider == null) {
                return new OfferAttemptResult(OfferAttemptStatus.RIDER_FULL, null, null);
            }

            int reserved = riderRepository.tryReserveSlot(riderId);
            if (reserved != 1) {
                // Return current DB state so caller repairs stale Redis advisory cache
                return new OfferAttemptResult(
                        OfferAttemptStatus.RIDER_FULL,
                        null,
                        new RiderCacheState(rider.getId(), rider.getCapacity(),
                                rider.getOccupiedCapacity(), rider.getReservedCapacity())
                );
            }

            Instant expiresAt = dbNow.plusSeconds(properties.getDispatch().getOfferExpirySeconds());

            Offer offer = new Offer();
            offer.setOrderId(orderId);
            offer.setRiderId(riderId);
            offer.setStatus(OfferStatus.PENDING);
            offer.setCreatedAt(dbNow);
            offer.setExpiresAt(expiresAt);
            offer = offerRepository.saveAndFlush(offer);

            order.setDispatchState(DispatchState.OFFERED);
            order.setNextDispatchAt(null);
            orderRepository.save(order);

            java.util.Map<String, Object> offerPayload = new java.util.LinkedHashMap<>();
            offerPayload.put("offer_id", offer.getId());
            offerPayload.put("order_id", orderId);
            offerPayload.put("rider_id", riderId);
            offerPayload.put("expires_at", expiresAt.toString());
            offerPayload.put("batched", batchDecision.batched());
            offerPayload.put("surge_level", surge.surgeLevel().name());
            offerPayload.put("surge_ratio", surge.surgeRatio());
            if (batchDecision.batchOrderId() != null) {
                offerPayload.put("batch_order_id", batchDecision.batchOrderId());
                offerPayload.put("detour_km", batchDecision.extraDetourKm());
            }
            outboxService.enqueue("OFFER", offer.getId(), "offer.created", offerPayload);

            return new OfferAttemptResult(
                    OfferAttemptStatus.OFFERED,
                    offer.getId(),
                    new RiderCacheState(rider.getId(), rider.getCapacity(),
                            rider.getOccupiedCapacity(), rider.getReservedCapacity() + 1)
            );
        });
    }

    public DispatchDtos.AcceptOfferResponse acceptOffer(AuthenticatedUser actor, Long riderId, Long offerId) {
        requireMatchingRider(actor, riderId);

        // Read orderId first so the transaction ALWAYS acquires lock in order -> offer -> rider order
        Long orderId = offerRepository.findById(offerId)
                .map(Offer::getOrderId)
                .orElseThrow(() -> ApiException.notFound("OFFER_NOT_FOUND", "Offer not found."));

        AcceptOutcome outcome = retryExecutor.execute("accept-offer-" + offerId, () -> {
            Order order = orderRepository.findByIdForUpdate(orderId)
                    .orElseThrow(() -> ApiException.notFound("ORDER_NOT_FOUND", "Order not found."));
            Offer offer = offerRepository.findByIdForUpdate(offerId)
                    .orElseThrow(() -> ApiException.notFound("OFFER_NOT_FOUND", "Offer not found."));

            if (!offer.getRiderId().equals(riderId)) {
                throw ApiException.forbidden("FORBIDDEN", "This offer does not belong to you.");
            }

            // Idempotent duplicate acceptance: return existing assignment without consuming capacity again
            if (offer.getStatus() == OfferStatus.ACCEPTED) {
                Assignment existing = assignmentRepository.findByOfferId(offerId)
                        .orElseThrow(() -> ApiException.conflict("ASSIGNMENT_NOT_FOUND", "Assignment record missing."));
                return new AcceptOutcome(new DispatchDtos.AcceptOfferResponse(
                        existing.getId(), offer.getId(), order.getId(), riderId,
                        existing.getStatus().name(), existing.getAssignedAt()), null);
            }

            if (offer.getStatus() == OfferStatus.EXPIRED) {
                throw ApiException.conflict("OFFER_EXPIRED", "The offer has expired.");
            }
            if (offer.getStatus() != OfferStatus.PENDING) {
                throw ApiException.conflict("OFFER_NOT_PENDING", "The offer is no longer available.");
            }

            Instant dbNow = orderRepository.currentDatabaseTime();
            // Authoritative check against database clock while holding order + offer locks
            if (!dbNow.isBefore(offer.getExpiresAt())) {
                throw ApiException.conflict("OFFER_EXPIRED", "The offer has expired.");
            }

            if (order.getStatus() != OrderStatus.READY || order.getDispatchState() != DispatchState.OFFERED) {
                throw ApiException.conflict("ORDER_NOT_AVAILABLE", "Order is no longer available for assignment.");
            }
            if (assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)) {
                throw ApiException.conflict("ORDER_ALREADY_ASSIGNED", "Order already has an active rider assignment.");
            }

            Rider rider = riderRepository.findByIdForUpdate(riderId)
                    .orElseThrow(() -> ApiException.notFound("RIDER_NOT_FOUND", "Rider not found."));

            int converted = riderRepository.convertReservedToOccupied(riderId);
            if (converted != 1) {
                throw ApiException.conflict("CAPACITY_EXCEEDED", "Rider capacity reservation is unavailable.");
            }

            offer.setStatus(OfferStatus.ACCEPTED);
            offer.setResolvedAt(dbNow);
            offer.setResolutionReason("ACCEPTED");
            offerRepository.save(offer);

            Assignment assignment = new Assignment();
            assignment.setOrderId(orderId);
            assignment.setRiderId(riderId);
            assignment.setOfferId(offerId);
            assignment.setStatus(AssignmentStatus.ACTIVE);
            assignment.setAssignedAt(dbNow);
            assignment = assignmentRepository.saveAndFlush(assignment);

            order.setDispatchState(DispatchState.ASSIGNED);
            order.setNextDispatchAt(null);
            orderRepository.save(order);

            outboxService.enqueue("ORDER", orderId, "order.assigned", Map.of(
                    "order_id", orderId,
                    "offer_id", offerId,
                    "assignment_id", assignment.getId(),
                    "rider_id", riderId
            ));

            Rider updated = riderRepository.findById(riderId).orElse(rider);
            return new AcceptOutcome(
                    new DispatchDtos.AcceptOfferResponse(
                            assignment.getId(), offer.getId(), orderId, riderId,
                            assignment.getStatus().name(), assignment.getAssignedAt()),
                    new RiderCacheState(updated.getId(), updated.getCapacity(),
                            updated.getOccupiedCapacity(), updated.getReservedCapacity())
            );
        });

        if (outcome.cacheState() != null) {
            refreshCache(outcome.cacheState());
        }
        return outcome.response();
    }

    public int expireDueOffers() {
        List<Object[]> due = transactionTemplate.execute(status -> {
            Instant dbNow = orderRepository.currentDatabaseTime();
            return offerRepository.findDueExpiredOffers(dbNow, PageRequest.of(0, 100));
        });
        if (due == null || due.isEmpty()) {
            return 0;
        }
        int expiredCount = 0;
        for (Object[] row : due) {
            Long offerId = (Long) row[0];
            Long orderId = (Long) row[1];
            ExpireOutcome outcome = expireSingleOffer(orderId, offerId, "EXPIRED");
            if (outcome != null) {
                expiredCount++;
                if (outcome.cacheState() != null) {
                    refreshCache(outcome.cacheState());
                }
                // Immediately retry dispatch for next eligible rider outside lock
                if (outcome.shouldRedispatch()) {
                    attemptDispatchOrder(orderId);
                }
            }
        }
        return expiredCount;
    }

    private ExpireOutcome expireSingleOffer(Long orderId, Long offerId, String reason) {
        return retryExecutor.execute("expire-offer-" + offerId, () -> {
            Order order = orderRepository.findByIdForUpdate(orderId).orElse(null);
            Offer offer = offerRepository.findByIdForUpdate(offerId).orElse(null);
            if (order == null || offer == null || offer.getStatus() != OfferStatus.PENDING) {
                return null;
            }
            Instant dbNow = orderRepository.currentDatabaseTime();
            if ("EXPIRED".equals(reason) && dbNow.isBefore(offer.getExpiresAt())) {
                return null;
            }

            Rider rider = riderRepository.findByIdForUpdate(offer.getRiderId()).orElse(null);
            if (rider != null) {
                int released = riderRepository.releaseReservedSlot(rider.getId());
                if (released != 1) {
                    log.warn("Reserved capacity already 0 when expiring offer {} for rider {}", offerId, rider.getId());
                }
            }

            OfferStatus targetStatus = "EXPIRED".equals(reason) ? OfferStatus.EXPIRED : OfferStatus.CANCELLED;
            offer.setStatus(targetStatus);
            offer.setResolvedAt(dbNow);
            offer.setResolutionReason(reason);
            offerRepository.save(offer);

            boolean shouldRedispatch = false;
            if (order.getStatus() == OrderStatus.READY && order.getDispatchState() == DispatchState.OFFERED) {
                order.setDispatchState(DispatchState.WAITING);
                order.setNextDispatchAt(dbNow);
                orderRepository.save(order);
                shouldRedispatch = true;
            }

            outboxService.enqueue("OFFER", offerId,
                    targetStatus == OfferStatus.EXPIRED ? "offer.expired" : "offer.cancelled",
                    Map.of("offer_id", offerId, "order_id", orderId, "rider_id", offer.getRiderId(), "reason", reason));

            RiderCacheState cacheState = null;
            if (rider != null) {
                Rider updated = riderRepository.findById(rider.getId()).orElse(rider);
                cacheState = new RiderCacheState(updated.getId(), updated.getCapacity(),
                        updated.getOccupiedCapacity(), updated.getReservedCapacity());
            }
            return new ExpireOutcome(shouldRedispatch, cacheState);
        });
    }

    /**
     * Handles a rider going offline:
     * - Rechecks Redis presence first to avoid racing with a fresh ping.
     * - Cancels pending offers and redispatches.
     * - Revokes pre-pickup active assignments and redispatches.
     * - Flags post-pickup active assignments for ops without sending a second rider.
     */
    public void handleRiderOffline(Long riderId) {
        if (riderLocationService.isOnline(riderId)) {
            return; // Fresh ping arrived in the meantime
        }

        List<Object[]> pendingOffers = offerRepository.findPendingOfferIdsByRiderId(riderId);
        for (Object[] row : pendingOffers) {
            Long offerId = (Long) row[0];
            Long orderId = (Long) row[1];
            ExpireOutcome outcome = expireSingleOffer(orderId, offerId, "RIDER_OFFLINE");
            if (outcome != null) {
                if (outcome.cacheState() != null) {
                    refreshCache(outcome.cacheState());
                }
                if (outcome.shouldRedispatch()) {
                    attemptDispatchOrder(orderId);
                }
            }
        }

        List<Long> activeOrderIds = assignmentRepository.findActiveOrderIdsByRiderId(riderId);
        for (Long orderId : activeOrderIds) {
            // Recheck presence again right before mutating each order
            if (riderLocationService.isOnline(riderId)) {
                return;
            }
            ExpireOutcome outcome = revokeIfBeforePickup(orderId, riderId);
            if (outcome != null) {
                if (outcome.cacheState() != null) {
                    refreshCache(outcome.cacheState());
                }
                if (outcome.shouldRedispatch()) {
                    attemptDispatchOrder(orderId);
                }
            }
        }
    }

    private ExpireOutcome revokeIfBeforePickup(Long orderId, Long riderId) {
        return retryExecutor.execute("revoke-offline-" + orderId, () -> {
            Order order = orderRepository.findByIdForUpdate(orderId).orElse(null);
            if (order == null || order.getStatus().isTerminal()) {
                return null;
            }
            if (order.getStatus() == OrderStatus.PICKED_UP) {
                log.warn("Ops alert: rider {} is offline while carrying PICKED_UP order {} (no auto-reassignment)",
                        riderId, orderId);
                return null;
            }
            if (order.getStatus() != OrderStatus.READY) {
                return null;
            }
            Rider rider = riderRepository.findByIdForUpdate(riderId).orElse(null);
            Optional<Assignment> activeOpt = assignmentRepository.findActiveByOrderIdForUpdate(orderId);
            if (activeOpt.isEmpty() || !activeOpt.get().getRiderId().equals(riderId)) {
                return null;
            }
            Assignment assignment = activeOpt.get();
            Instant dbNow = orderRepository.currentDatabaseTime();

            if (rider != null) {
                int released = riderRepository.releaseOccupiedSlot(riderId);
                if (released != 1) {
                    log.warn("Occupied capacity already 0 when revoking assignment {} for rider {}", assignment.getId(), riderId);
                }
            }

            assignment.setStatus(AssignmentStatus.REVOKED);
            assignment.setEndedAt(dbNow);
            assignment.setEndReason("RIDER_OFFLINE");
            assignmentRepository.save(assignment);

            order.setDispatchState(DispatchState.WAITING);
            order.setNextDispatchAt(dbNow);
            orderRepository.save(order);

            outboxService.enqueue("ORDER", orderId, "assignment.revoked", Map.of(
                    "order_id", orderId,
                    "assignment_id", assignment.getId(),
                    "rider_id", riderId,
                    "reason", "RIDER_OFFLINE"
            ));

            RiderCacheState cacheState = null;
            if (rider != null) {
                Rider updated = riderRepository.findById(riderId).orElse(rider);
                cacheState = new RiderCacheState(updated.getId(), updated.getCapacity(),
                        updated.getOccupiedCapacity(), updated.getReservedCapacity());
            }
            return new ExpireOutcome(true, cacheState);
        });
    }

    public int wakeDueWaitingOrders(int maxOrders) {
        List<Long> orderIds = transactionTemplate.execute(status -> {
            Instant dbNow = orderRepository.currentDatabaseTime();
            return orderRepository.findDueWaitingOrderIds(dbNow, PageRequest.of(0, maxOrders));
        });
        if (orderIds == null || orderIds.isEmpty()) {
            return 0;
        }
        int offered = 0;
        for (Long id : orderIds) {
            if (attemptDispatchOrder(id)) {
                offered++;
            }
        }
        return offered;
    }

    public int wakeOldestWaitingOrders(int maxOrders) {
        List<Long> orderIds = transactionTemplate.execute(status ->
                orderRepository.findOldestWaitingOrderIds(PageRequest.of(0, maxOrders)));
        if (orderIds == null || orderIds.isEmpty()) {
            return 0;
        }
        int offered = 0;
        for (Long id : orderIds) {
            if (attemptDispatchOrder(id)) {
                offered++;
            }
        }
        return offered;
    }

    private void scheduleRetry(Long orderId, long delaySeconds) {
        transactionTemplate.executeWithoutResult(status -> {
            Order order = orderRepository.findByIdForUpdate(orderId).orElse(null);
            if (order != null && order.getStatus() == OrderStatus.READY && order.getDispatchState() == DispatchState.WAITING) {
                Instant dbNow = orderRepository.currentDatabaseTime();
                order.setNextDispatchAt(dbNow.plusSeconds(delaySeconds));
                orderRepository.save(order);
            }
        });
    }

    private void refreshCache(RiderCacheState state) {
        riderLocationService.updateAvailabilityCache(
                state.riderId(), state.capacity(), state.occupied(), state.reserved());
    }

    private void requireMatchingRider(AuthenticatedUser actor, Long riderId) {
        if (!actor.hasRole(UserRole.RIDER) || !actor.userId().equals(riderId)) {
            throw ApiException.forbidden("FORBIDDEN", "Not authorized to access this rider resource.");
        }
    }

    private enum OfferAttemptStatus {
        OFFERED,
        RIDER_FULL,
        ORDER_NOT_ELIGIBLE
    }

    /**
     * Progressively expands the search radius for waiting orders so riders who just completed
     * city-wide drop-offs (3–5.5 km away) can pick up the next order even when surge is NORMAL.
     */
    private double resolveSearchRadiusKm(Order order, Instant dbNow, SurgeEvaluator.SurgeSnapshot surge) {
        double base = surge.effectiveRadiusKm();
        if (order.getReadyAt() == null || dbNow == null) {
            return base;
        }
        long waitSeconds = Math.max(0L, Duration.between(order.getReadyAt(), dbNow).getSeconds());
        double maxConfigured = Math.max(base, properties.getSurge().getMaxRadiusKm());
        if (waitSeconds >= 20) {
            return Math.max(maxConfigured, 10.0);
        }
        if (waitSeconds >= 12) {
            return Math.max(base, maxConfigured);
        }
        if (waitSeconds >= 5) {
            return Math.min(maxConfigured, Math.max(base, 4.0));
        }
        return base;
    }

    private Map<Long, RiderAttemptStats> loadAttemptStatsByOrder(Long orderId) {
        List<Object[]> rows = offerRepository.findAttemptStatsByOrderId(orderId);
        if (rows == null || rows.isEmpty()) {
            return Map.of();
        }
        Map<Long, RiderAttemptStats> map = new java.util.HashMap<>(rows.size() * 2);
        for (Object[] row : rows) {
            if (row == null || row.length < 3 || row[0] == null) {
                continue;
            }
            long riderId = ((Number) row[0]).longValue();
            int count = row[1] == null ? 0 : ((Number) row[1]).intValue();
            Instant lastResolvedAt = row[2] instanceof Instant inst ? inst : null;
            map.put(riderId, new RiderAttemptStats(count, lastResolvedAt));
        }
        return map;
    }

    private RiderAttemptStats loadAttemptStatsForRider(Long orderId, Long riderId) {
        List<Object[]> rows = offerRepository.findAttemptStatsForOrderAndRider(orderId, riderId);
        if (rows == null || rows.isEmpty() || rows.get(0) == null || rows.get(0).length < 2) {
            return null;
        }
        Object[] row = rows.get(0);
        int count = row[0] == null ? 0 : ((Number) row[0]).intValue();
        if (count <= 0) {
            return null;
        }
        Instant lastResolvedAt = row[1] instanceof Instant inst ? inst : null;
        return new RiderAttemptStats(count, lastResolvedAt);
    }

    private boolean isRiderEligibleForOrder(RiderAttemptStats stats, int maxAttempts, Instant cooldownSince) {
        if (stats == null || stats.attemptCount() == 0) {
            return true;
        }
        if (stats.attemptCount() >= maxAttempts) {
            return false;
        }
        return stats.lastResolvedAt() == null || !stats.lastResolvedAt().isAfter(cooldownSince);
    }

    private record RiderAttemptStats(int attemptCount, Instant lastResolvedAt) {
    }

    private record DispatchContext(Order order, double pickupLat, double pickupLng,
                                   Map<Long, RiderAttemptStats> attemptStats, Instant dbNow) {
    }

    private record RankedCandidate(RiderLocationService.CandidateRider candidate,
                                   RouteBatchingEvaluator.BatchDecision decision,
                                   int attemptCount) {
    }

    private record RiderCacheState(Long riderId, int capacity, int occupied, int reserved) {
    }

    private record OfferAttemptResult(OfferAttemptStatus status, Long offerId, RiderCacheState cacheState) {
    }

    private record AcceptOutcome(DispatchDtos.AcceptOfferResponse response, RiderCacheState cacheState) {
    }

    private record ExpireOutcome(boolean shouldRedispatch, RiderCacheState cacheState) {
    }
}
