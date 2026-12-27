package org.example.tomato.dispatch;

import org.example.tomato.common.config.TomatoProperties;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers all 10 required scenarios for fair, attempt-based rider dispatch:
 * 1. Prevent rider starvation (A -> B -> C -> D)
 * 2. Second dispatch round (lowest attempt count + cooldown expired + nearest)
 * 3. Newly online rider (0 attempts) gets priority over previously attempted riders
 * 4. Only one rider available respects 60s cooldown after expiry
 * 5. Max attempts (2) excludes rider for this order, not other orders
 * 6. First candidate full falls through to next ranked rider
 * 7. Concurrent dispatch attempts create only one PENDING offer
 * 8. Rider reconnect preserves DB attempt history
 * 9. No eligible riders keeps order WAITING and schedules retry
 * 10. Application restart recovers attempt history from MySQL
 */
@ExtendWith(MockitoExtension.class)
class AttemptBasedDispatchTest {

    @Mock private OrderRepository orderRepository;
    @Mock private OfferRepository offerRepository;
    @Mock private AssignmentRepository assignmentRepository;
    @Mock private RiderRepository riderRepository;
    @Mock private RiderLocationService riderLocationService;
    @Mock private OutboxService outboxService;
    @Mock private SseTrackingGateway sseTrackingGateway;
    @Mock private TransactionTemplate transactionTemplate;

    private TomatoProperties props;
    private DispatchService dispatchService;
    private final AtomicLong offerIdSeq = new AtomicLong(1000);

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(new SimpleTransactionStatus());
        });
        lenient().doAnswer(inv -> {
            java.util.function.Consumer<SimpleTransactionStatus> c = inv.getArgument(0);
            c.accept(new SimpleTransactionStatus());
            return null;
        }).when(transactionTemplate).executeWithoutResult(any());

        props = new TomatoProperties();
        props.getDispatch().setOfferExpirySeconds(30);
        props.getDispatch().setExclusionWindowSeconds(60);
        props.getDispatch().setMaxOffersPerRiderPerOrder(2);
        props.getDispatch().setNoRiderCancelSeconds(300);

        dispatchService = buildService();
    }

    private DispatchService buildService() {
        TransactionRetryExecutor retry = new TransactionRetryExecutor(transactionTemplate, props);
        return new DispatchService(
                orderRepository, offerRepository, assignmentRepository, riderRepository,
                riderLocationService, outboxService, new RouteBatchingEvaluator(props),
                new SurgeEvaluator(orderRepository, riderLocationService, props),
                sseTrackingGateway, transactionTemplate, retry, props
        );
    }

    @Test
    void test1_preventsRiderStarvationAcrossFourRiders() {
        long orderId = 10L;
        Order order = waitingOrder(orderId);
        List<Offer> persistedOffers = new ArrayList<>();
        List<Long> offeredSequence = new ArrayList<>();
        Instant baseTime = Instant.parse("2026-12-27T10:00:00Z");
        AtomicLong clockOffsetSec = new AtomicLong(0);

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenAnswer(inv -> baseTime.plusSeconds(clockOffsetSec.get()));
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.5),
                        new RiderLocationService.CandidateRider(2L, 0.8),
                        new RiderLocationService.CandidateRider(3L, 1.2),
                        new RiderLocationService.CandidateRider(4L, 1.5)
                ));
        for (long rid : List.of(1L, 2L, 3L, 4L)) {
            Rider r = freeRider(rid, 2);
            when(riderRepository.findByIdForUpdate(rid)).thenReturn(Optional.of(r));
            when(riderRepository.tryReserveSlot(rid)).thenReturn(1);
        }
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenAnswer(inv -> statsRows(persistedOffers, orderId));
        when(offerRepository.findAttemptStatsForOrderAndRider(eq(orderId), any()))
                .thenAnswer(inv -> singleRiderStats(persistedOffers, orderId, inv.getArgument(1)));
        when(offerRepository.saveAndFlush(any(Offer.class))).thenAnswer(inv -> {
            Offer o = inv.getArgument(0);
            o.setId(offerIdSeq.incrementAndGet());
            persistedOffers.add(o);
            offeredSequence.add(o.getRiderId());
            return o;
        });

        // Simulate 4 rounds where each rider ignores the offer and it expires after 30s
        for (int round = 0; round < 4; round++) {
            order.setDispatchState(DispatchState.WAITING);
            assertThat(dispatchService.attemptDispatchOrder(orderId)).isTrue();
            Offer last = persistedOffers.get(persistedOffers.size() - 1);
            clockOffsetSec.addAndGet(30);
            last.setStatus(OfferStatus.EXPIRED);
            last.setResolvedAt(baseTime.plusSeconds(clockOffsetSec.get()));
        }

        // Strict starvation-free order: A (1) -> B (2) -> C (3) -> D (4)
        assertThat(offeredSequence).containsExactly(1L, 2L, 3L, 4L);
    }

    @Test
    void test2_secondRoundPicksNearestRiderWhoseCooldownExpired() {
        long orderId = 20L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:03:00Z");

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.5), // 1 attempt, cooldown expired (resolved 120s ago)
                        new RiderLocationService.CandidateRider(2L, 0.8), // 1 attempt, cooldown expired (resolved 90s ago)
                        new RiderLocationService.CandidateRider(3L, 0.2)  // 1 attempt, STILL ON COOLDOWN (resolved 10s ago)
                ));
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(List.of(
                new Object[]{1L, 1L, now.minusSeconds(120)},
                new Object[]{2L, 1L, now.minusSeconds(90)},
                new Object[]{3L, 1L, now.minusSeconds(10)}
        ));
        when(offerRepository.findAttemptStatsForOrderAndRider(orderId, 1L))
                .thenReturn(Collections.singletonList(new Object[]{1L, now.minusSeconds(120)}));
        Rider r1 = freeRider(1L, 2);
        when(riderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(r1));
        when(riderRepository.tryReserveSlot(1L)).thenReturn(1);
        List<Offer> saved = captureSavedOffers();

        assertThat(dispatchService.attemptDispatchOrder(orderId)).isTrue();
        assertThat(saved).hasSize(1);
        assertThat(saved.get(0).getRiderId()).isEqualTo(1L); // Rider 3 skipped (cooldown), Rider 1 beats Rider 2 (distance)
    }

    @Test
    void test3_newRiderWithZeroAttemptsBeatsPreviouslyAttemptedCloserRiders() {
        long orderId = 30L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:05:00Z");

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.5), // 2 attempts (exhausted)
                        new RiderLocationService.CandidateRider(2L, 0.8), // 1 attempt
                        new RiderLocationService.CandidateRider(3L, 1.2), // 1 attempt
                        new RiderLocationService.CandidateRider(4L, 1.5), // 1 attempt
                        new RiderLocationService.CandidateRider(5L, 1.8)  // NEW Rider E: 0 attempts!
                ));
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(List.of(
                new Object[]{1L, 2L, now.minusSeconds(200)},
                new Object[]{2L, 1L, now.minusSeconds(120)},
                new Object[]{3L, 1L, now.minusSeconds(100)},
                new Object[]{4L, 1L, now.minusSeconds(90)}
        ));
        when(offerRepository.findAttemptStatsForOrderAndRider(orderId, 5L)).thenReturn(List.of());
        Rider r5 = freeRider(5L, 2);
        when(riderRepository.findByIdForUpdate(5L)).thenReturn(Optional.of(r5));
        when(riderRepository.tryReserveSlot(5L)).thenReturn(1);
        List<Offer> saved = captureSavedOffers();

        assertThat(dispatchService.attemptDispatchOrder(orderId)).isTrue();
        assertThat(saved.get(0).getRiderId()).isEqualTo(5L);
    }

    @Test
    void test4_singleRiderRespects60sCooldownAfterExpiry() {
        long orderId = 40L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:01:00Z");

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(new RiderLocationService.CandidateRider(1L, 0.3)));
        // Expired 30s ago -> still inside 60s post-expiry cooldown!
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(Collections.singletonList(
                new Object[]{1L, 1L, now.minusSeconds(30)}
        ));

        assertThat(dispatchService.attemptDispatchOrder(orderId)).isFalse();
        verify(offerRepository, never()).saveAndFlush(any());
        assertThat(order.getDispatchState()).isEqualTo(DispatchState.WAITING);
        assertThat(order.getNextDispatchAt()).isEqualTo(now.plusSeconds(5));
    }

    @Test
    void test5_maxAttemptsExcludedForSameOrderButAllowedForOtherOrder() {
        long orderA = 50L;
        long orderB = 51L;
        Order oA = waitingOrder(orderA);
        Order oB = waitingOrder(orderB);
        Instant now = Instant.parse("2026-12-27T10:10:00Z");

        when(orderRepository.findById(orderA)).thenReturn(Optional.of(oA));
        when(orderRepository.findByIdForUpdate(orderA)).thenReturn(Optional.of(oA));
        when(orderRepository.findById(orderB)).thenReturn(Optional.of(oB));
        when(orderRepository.findByIdForUpdate(orderB)).thenReturn(Optional.of(oB));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(any(), eq(OfferStatus.PENDING))).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(any(), eq(AssignmentStatus.ACTIVE))).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(new RiderLocationService.CandidateRider(1L, 0.4)));

        // Rider 1 reached max attempts (2) on order A
        when(offerRepository.findAttemptStatsByOrderId(orderA)).thenReturn(Collections.singletonList(
                new Object[]{1L, 2L, now.minusSeconds(200)}
        ));
        assertThat(dispatchService.attemptDispatchOrder(orderA)).isFalse();

        // Same Rider 1 has 0 attempts on order B -> MUST be offered order B!
        when(offerRepository.findAttemptStatsByOrderId(orderB)).thenReturn(List.of());
        when(offerRepository.findAttemptStatsForOrderAndRider(orderB, 1L)).thenReturn(List.of());
        Rider r1 = freeRider(1L, 2);
        when(riderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(r1));
        when(riderRepository.tryReserveSlot(1L)).thenReturn(1);
        List<Offer> saved = captureSavedOffers();

        assertThat(dispatchService.attemptDispatchOrder(orderB)).isTrue();
        assertThat(saved).hasSize(1);
        assertThat(saved.get(0).getOrderId()).isEqualTo(orderB);
        assertThat(saved.get(0).getRiderId()).isEqualTo(1L);
    }

    @Test
    void test6_highestRankedRiderFullFallsThroughToNextCandidate() {
        long orderId = 60L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:10:00Z");

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.2),
                        new RiderLocationService.CandidateRider(2L, 0.6)
                ));
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(List.of());
        when(offerRepository.findAttemptStatsForOrderAndRider(orderId, 1L)).thenReturn(List.of());
        when(offerRepository.findAttemptStatsForOrderAndRider(orderId, 2L)).thenReturn(List.of());

        Rider full = freeRider(1L, 2);
        full.setOccupiedCapacity(2);
        Rider free = freeRider(2L, 2);
        when(riderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(full));
        when(riderRepository.tryReserveSlot(1L)).thenReturn(0);
        when(riderRepository.findByIdForUpdate(2L)).thenReturn(Optional.of(free));
        when(riderRepository.tryReserveSlot(2L)).thenReturn(1);
        List<Offer> saved = captureSavedOffers();

        assertThat(dispatchService.attemptDispatchOrder(orderId)).isTrue();
        assertThat(saved).hasSize(1);
        assertThat(saved.get(0).getRiderId()).isEqualTo(2L);
    }

    @Test
    void test7_concurrentDispatchCreatesOnlyOnePendingOffer() {
        long orderId = 70L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:10:00Z");

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        // First read sees no PENDING offer, then under the lock another worker already created one!
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING))
                .thenReturn(false)
                .thenReturn(true);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(new RiderLocationService.CandidateRider(1L, 0.4)));
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(List.of());

        boolean secondResult = dispatchService.attemptDispatchOrder(orderId);
        assertThat(secondResult).isFalse();
        verify(riderRepository, never()).tryReserveSlot(any());
        verify(offerRepository, never()).saveAndFlush(any());
    }

    @Test
    void test8_and_test10_riderReconnectAndAppRestartPreserveDbAttemptHistory() {
        long orderId = 80L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:15:00Z");

        // Fresh DispatchService instance simulates full application restart (zero in-memory state!)
        DispatchService restartedService = buildService();

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        // Rider 1 went offline & reconnected, now closest again; Rider 2 has 0 attempts
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.1), // DB says 1 expired attempt (cooldown passed)
                        new RiderLocationService.CandidateRider(2L, 1.4)  // DB says 0 attempts
                ));
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(Collections.singletonList(
                new Object[]{1L, 1L, now.minusSeconds(180)}
        ));
        when(offerRepository.findAttemptStatsForOrderAndRider(orderId, 2L)).thenReturn(List.of());
        Rider r2 = freeRider(2L, 2);
        when(riderRepository.findByIdForUpdate(2L)).thenReturn(Optional.of(r2));
        when(riderRepository.tryReserveSlot(2L)).thenReturn(1);
        List<Offer> saved = captureSavedOffers();

        assertThat(restartedService.attemptDispatchOrder(orderId)).isTrue();
        assertThat(saved.get(0).getRiderId()).isEqualTo(2L);
    }

    @Test
    void test9_noEligibleRidersKeepsOrderWaitingAndSchedulesRetry() {
        long orderId = 90L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:15:00Z");

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.5), // exhausted (2 attempts)
                        new RiderLocationService.CandidateRider(2L, 0.8)  // on cooldown (10s ago)
                ));
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(List.of(
                new Object[]{1L, 2L, now.minusSeconds(200)},
                new Object[]{2L, 1L, now.minusSeconds(10)}
        ));

        assertThat(dispatchService.attemptDispatchOrder(orderId)).isFalse();
        assertThat(order.getDispatchState()).isEqualTo(DispatchState.WAITING);
        assertThat(order.getNextDispatchAt()).isEqualTo(now.plusSeconds(5));
        verify(offerRepository, never()).saveAndFlush(any());
    }

    @Test
    void expandsCandidateLimitFrom50To200WhenFirst50AreExhausted() {
        long orderId = 95L;
        Order order = waitingOrder(orderId);
        Instant now = Instant.parse("2026-12-27T10:20:00Z");

        List<RiderLocationService.CandidateRider> first50 = new ArrayList<>();
        List<Object[]> exhaustedRows = new ArrayList<>();
        for (long i = 1; i <= 50; i++) {
            first50.add(new RiderLocationService.CandidateRider(i, 0.1 * i));
            exhaustedRows.add(new Object[]{i, 2L, now.minusSeconds(200)});
        }
        List<RiderLocationService.CandidateRider> expanded = new ArrayList<>(first50);
        expanded.add(new RiderLocationService.CandidateRider(51L, 5.1)); // unattempted rider hidden beyond 50!

        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(orderId)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(now);
        when(offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), eq(50)))
                .thenReturn(first50);
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), eq(200)))
                .thenReturn(expanded);
        when(offerRepository.findAttemptStatsByOrderId(orderId)).thenReturn(exhaustedRows);
        when(offerRepository.findAttemptStatsForOrderAndRider(orderId, 51L)).thenReturn(List.of());
        Rider r51 = freeRider(51L, 2);
        when(riderRepository.findByIdForUpdate(51L)).thenReturn(Optional.of(r51));
        when(riderRepository.tryReserveSlot(51L)).thenReturn(1);
        List<Offer> saved = captureSavedOffers();

        assertThat(dispatchService.attemptDispatchOrder(orderId)).isTrue();
        assertThat(saved.get(0).getRiderId()).isEqualTo(51L);
    }

    private List<Offer> captureSavedOffers() {
        List<Offer> saved = new ArrayList<>();
        when(offerRepository.saveAndFlush(any(Offer.class))).thenAnswer(inv -> {
            Offer o = inv.getArgument(0);
            o.setId(offerIdSeq.incrementAndGet());
            saved.add(o);
            return o;
        });
        return saved;
    }

    private List<Object[]> statsRows(List<Offer> offers, long orderId) {
        Map<Long, int[]> counts = new HashMap<>();
        Map<Long, Instant> latestResolved = new HashMap<>();
        for (Offer o : offers) {
            if (!o.getOrderId().equals(orderId)) continue;
            counts.computeIfAbsent(o.getRiderId(), k -> new int[1])[0]++;
            if (o.getResolvedAt() != null) {
                Instant prev = latestResolved.get(o.getRiderId());
                if (prev == null || o.getResolvedAt().isAfter(prev)) {
                    latestResolved.put(o.getRiderId(), o.getResolvedAt());
                }
            }
        }
        List<Object[]> rows = new ArrayList<>();
        for (var e : counts.entrySet()) {
            rows.add(new Object[]{e.getKey(), (long) e.getValue()[0], latestResolved.get(e.getKey())});
        }
        return rows;
    }

    private List<Object[]> singleRiderStats(List<Offer> offers, long orderId, long riderId) {
        long count = 0;
        Instant latest = null;
        for (Offer o : offers) {
            if (o.getOrderId().equals(orderId) && o.getRiderId().equals(riderId)) {
                count++;
                if (o.getResolvedAt() != null && (latest == null || o.getResolvedAt().isAfter(latest))) {
                    latest = o.getResolvedAt();
                }
            }
        }
        return count == 0 ? List.of() : Collections.singletonList(new Object[]{count, latest});
    }

    private Order waitingOrder(long id) {
        Order o = new Order();
        o.setId(id);
        o.setStatus(OrderStatus.READY);
        o.setDispatchState(DispatchState.WAITING);
        o.setPickupLatitude(new BigDecimal("30.704600"));
        o.setPickupLongitude(new BigDecimal("76.717900"));
        o.setDeliveryLatitude(new BigDecimal("30.714600"));
        o.setDeliveryLongitude(new BigDecimal("76.727900"));
        return o;
    }

    private Rider freeRider(long id, int capacity) {
        Rider r = new Rider();
        r.setId(id);
        r.setCapacity(capacity);
        r.setOccupiedCapacity(0);
        r.setReservedCapacity(0);
        return r;
    }
}
