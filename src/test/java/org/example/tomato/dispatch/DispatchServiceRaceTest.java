package org.example.tomato.dispatch;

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
import org.example.tomato.user.UserRole;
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
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DispatchServiceRaceTest {

    @Mock private OrderRepository orderRepository;
    @Mock private OfferRepository offerRepository;
    @Mock private AssignmentRepository assignmentRepository;
    @Mock private RiderRepository riderRepository;
    @Mock private RiderLocationService riderLocationService;
    @Mock private OutboxService outboxService;
    @Mock private TransactionTemplate transactionTemplate;

    private DispatchService dispatchService;
    private AuthenticatedUser riderActor;

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(new SimpleTransactionStatus());
        });
        TomatoProperties props = new TomatoProperties();
        TransactionRetryExecutor retry = new TransactionRetryExecutor(transactionTemplate, props);
        dispatchService = new DispatchService(
                orderRepository, offerRepository, assignmentRepository, riderRepository,
                riderLocationService, outboxService, new RouteBatchingEvaluator(props),
                new SurgeEvaluator(orderRepository, riderLocationService, props),
                org.mockito.Mockito.mock(org.example.tomato.tracking.SseTrackingGateway.class),
                transactionTemplate, retry, props
        );
        riderActor = new AuthenticatedUser(50L, "rider@test.local", UserRole.RIDER);
    }

    @Test
    void lateAcceptRejectedByAuthoritativeDbClockEvenBeforeExpirySweep() {
        Instant dbNow = Instant.parse("2026-12-22T10:30:30Z");
        Order order = readyOfferedOrder(100L);
        Offer offer = pendingOffer(501L, 100L, 50L, dbNow); // expiresAt == dbNow -> expired!

        when(offerRepository.findById(501L)).thenReturn(Optional.of(offer));
        when(orderRepository.findByIdForUpdate(100L)).thenReturn(Optional.of(order));
        when(offerRepository.findByIdForUpdate(501L)).thenReturn(Optional.of(offer));
        when(orderRepository.currentDatabaseTime()).thenReturn(dbNow);

        assertThatThrownBy(() -> dispatchService.acceptOffer(riderActor, 50L, 501L))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getCode()).isEqualTo("OFFER_EXPIRED"));

        verify(riderRepository, never()).convertReservedToOccupied(any());
        verify(assignmentRepository, never()).saveAndFlush(any());
    }

    @Test
    void duplicateAcceptReturnsExistingAssignmentWithoutDoubleChargingCapacity() {
        Order order = readyOfferedOrder(100L);
        order.setDispatchState(DispatchState.ASSIGNED);
        Offer offer = new Offer();
        offer.setId(501L);
        offer.setOrderId(100L);
        offer.setRiderId(50L);
        offer.setStatus(OfferStatus.ACCEPTED);

        Assignment existing = new Assignment();
        existing.setId(777L);
        existing.setOrderId(100L);
        existing.setRiderId(50L);
        existing.setOfferId(501L);
        existing.setStatus(AssignmentStatus.ACTIVE);
        existing.setAssignedAt(Instant.parse("2026-12-22T10:30:05Z"));

        when(offerRepository.findById(501L)).thenReturn(Optional.of(offer));
        when(orderRepository.findByIdForUpdate(100L)).thenReturn(Optional.of(order));
        when(offerRepository.findByIdForUpdate(501L)).thenReturn(Optional.of(offer));
        when(assignmentRepository.findByOfferId(501L)).thenReturn(Optional.of(existing));

        var res = dispatchService.acceptOffer(riderActor, 50L, 501L);
        assertThat(res.assignmentId()).isEqualTo(777L);
        verify(riderRepository, never()).convertReservedToOccupied(any());
    }

    @Test
    void fullFirstCandidateFallsThroughToNextRiderAndRepairsRedisCache() {
        Instant dbNow = Instant.parse("2026-12-22T10:30:00Z");
        Order order = readyOfferedOrder(100L);
        order.setDispatchState(DispatchState.WAITING);
        order.setPickupLatitude(new BigDecimal("30.704600"));
        order.setPickupLongitude(new BigDecimal("76.717900"));

        Rider fullRider = new Rider();
        fullRider.setId(1L);
        fullRider.setCapacity(2);
        fullRider.setOccupiedCapacity(2);
        fullRider.setReservedCapacity(0);

        Rider freeRider = new Rider();
        freeRider.setId(2L);
        freeRider.setCapacity(2);
        freeRider.setOccupiedCapacity(0);
        freeRider.setReservedCapacity(0);

        when(orderRepository.findById(100L)).thenReturn(Optional.of(order));
        when(orderRepository.findByIdForUpdate(100L)).thenReturn(Optional.of(order));
        when(offerRepository.existsByOrderIdAndStatus(100L, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(100L, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(orderRepository.currentDatabaseTime()).thenReturn(dbNow);
        when(offerRepository.findAttemptStatsByOrderId(100L)).thenReturn(List.of());
        when(offerRepository.findAttemptStatsForOrderAndRider(100L, 1L)).thenReturn(List.of());
        when(offerRepository.findAttemptStatsForOrderAndRider(100L, 2L)).thenReturn(List.of());
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of(
                        new RiderLocationService.CandidateRider(1L, 0.2),
                        new RiderLocationService.CandidateRider(2L, 0.5)
                ));
        when(riderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(fullRider));
        when(riderRepository.tryReserveSlot(1L)).thenReturn(0);
        when(riderRepository.findByIdForUpdate(2L)).thenReturn(Optional.of(freeRider));
        when(riderRepository.tryReserveSlot(2L)).thenReturn(1);
        when(offerRepository.saveAndFlush(any(Offer.class))).thenAnswer(inv -> {
            Offer o = inv.getArgument(0);
            o.setId(900L);
            return o;
        });

        boolean offered = dispatchService.attemptDispatchOrder(100L);
        assertThat(offered).isTrue();
        // Stale cache for full rider 1 was repaired
        verify(riderLocationService).updateAvailabilityCache(1L, 2, 2, 0);
        // Order moved to OFFERED
        assertThat(order.getDispatchState()).isEqualTo(DispatchState.OFFERED);
    }

    @Test
    void offlineHandlerSkipsRevocationIfFreshPingResumed() {
        when(riderLocationService.isOnline(50L)).thenReturn(true);
        dispatchService.handleRiderOffline(50L);
        verify(offerRepository, never()).findPendingOfferIdsByRiderId(any());
        verify(assignmentRepository, never()).findActiveOrderIdsByRiderId(any());
    }

    @Test
    void offlineHandlerDoesNotAutoRevokePickedUpOrder() {
        Order pickedUp = readyOfferedOrder(100L);
        pickedUp.setStatus(OrderStatus.PICKED_UP);
        pickedUp.setDispatchState(DispatchState.ASSIGNED);

        when(riderLocationService.isOnline(50L)).thenReturn(false);
        when(offerRepository.findPendingOfferIdsByRiderId(50L)).thenReturn(List.of());
        when(assignmentRepository.findActiveOrderIdsByRiderId(50L)).thenReturn(List.of(100L));
        when(orderRepository.findByIdForUpdate(100L)).thenReturn(Optional.of(pickedUp));

        dispatchService.handleRiderOffline(50L);
        verify(riderRepository, never()).releaseOccupiedSlot(any());
        verify(assignmentRepository, never()).save(any());
    }

    private Order readyOfferedOrder(Long id) {
        Order o = new Order();
        o.setId(id);
        o.setStatus(OrderStatus.READY);
        o.setDispatchState(DispatchState.OFFERED);
        return o;
    }

    private Offer pendingOffer(Long offerId, Long orderId, Long riderId, Instant expiresAt) {
        Offer o = new Offer();
        o.setId(offerId);
        o.setOrderId(orderId);
        o.setRiderId(riderId);
        o.setStatus(OfferStatus.PENDING);
        o.setExpiresAt(expiresAt);
        return o;
    }
}
