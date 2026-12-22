package org.example.tomato.support;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.dispatch.Assignment;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.dispatch.AssignmentStatus;
import org.example.tomato.dispatch.Offer;
import org.example.tomato.dispatch.OfferRepository;
import org.example.tomato.dispatch.OfferStatus;
import org.example.tomato.order.DispatchState;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.payment.Payment;
import org.example.tomato.payment.PaymentRepository;
import org.example.tomato.payment.PaymentStatus;
import org.example.tomato.rider.RiderLocationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DelayClassifierTest {

    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private OfferRepository offerRepository;
    @Mock
    private AssignmentRepository assignmentRepository;
    @Mock
    private RiderLocationService riderLocationService;

    private DelayClassifierService classifier;
    private Instant now;

    @BeforeEach
    void setUp() {
        TomatoProperties props = new TomatoProperties();
        props.getDelay().setPaymentPendingSeconds(300);
        props.getDelay().setRestaurantAcceptSeconds(300);
        props.getDelay().setRestaurantPrepSeconds(1200);
        props.getDelay().setDeliverySeconds(1800);
        classifier = new DelayClassifierService(paymentRepository, offerRepository, assignmentRepository, riderLocationService, props);
        now = Instant.parse("2026-12-22T10:30:00Z");
    }

    @Test
    void classifiesPaymentPending() {
        Order order = baseOrder(1L, OrderStatus.PLACED, DispatchState.NOT_READY, now.minusSeconds(400));
        when(paymentRepository.findByOrderId(1L)).thenReturn(Optional.of(payment(1L, PaymentStatus.PENDING)));

        var result = classifier.classify(order, now);
        assertThat(result.reason()).isEqualTo(DelayReason.PAYMENT_PENDING);
        assertThat(result.delayed()).isTrue();
    }

    @Test
    void classifiesRestaurantDelay() {
        Order order = baseOrder(2L, OrderStatus.ACCEPTED, DispatchState.NOT_READY, now.minusSeconds(1500));
        order.setAcceptedAt(now.minusSeconds(1300));
        when(paymentRepository.findByOrderId(2L)).thenReturn(Optional.of(payment(2L, PaymentStatus.SUCCEEDED)));

        var result = classifier.classify(order, now);
        assertThat(result.reason()).isEqualTo(DelayReason.RESTAURANT_DELAY);
        assertThat(result.delayed()).isTrue();
    }

    @Test
    void classifiesNoRiderAvailable() {
        Order order = baseOrder(3L, OrderStatus.READY, DispatchState.WAITING, now.minusSeconds(300));
        order.setReadyAt(now.minusSeconds(120));
        when(paymentRepository.findByOrderId(3L)).thenReturn(Optional.of(payment(3L, PaymentStatus.SUCCEEDED)));
        when(assignmentRepository.findByOrderIdAndStatus(3L, AssignmentStatus.ACTIVE)).thenReturn(Optional.empty());
        when(offerRepository.findByOrderIdOrderByCreatedAtDesc(3L)).thenReturn(List.of());

        var result = classifier.classify(order, now);
        assertThat(result.reason()).isEqualTo(DelayReason.NO_RIDER_AVAILABLE);
        assertThat(result.delayed()).isTrue();
    }

    @Test
    void classifiesOfferTimeout() {
        Order order = baseOrder(4L, OrderStatus.READY, DispatchState.WAITING, now.minusSeconds(300));
        order.setReadyAt(now.minusSeconds(120));
        Offer expired = new Offer();
        expired.setStatus(OfferStatus.EXPIRED);
        when(paymentRepository.findByOrderId(4L)).thenReturn(Optional.of(payment(4L, PaymentStatus.SUCCEEDED)));
        when(assignmentRepository.findByOrderIdAndStatus(4L, AssignmentStatus.ACTIVE)).thenReturn(Optional.empty());
        when(offerRepository.findByOrderIdOrderByCreatedAtDesc(4L)).thenReturn(List.of(expired));

        var result = classifier.classify(order, now);
        assertThat(result.reason()).isEqualTo(DelayReason.OFFER_TIMEOUT);
        assertThat(result.delayed()).isTrue();
    }

    @Test
    void classifiesRiderOffline() {
        Order order = baseOrder(5L, OrderStatus.PICKED_UP, DispatchState.ASSIGNED, now.minusSeconds(900));
        Assignment assignment = new Assignment();
        assignment.setRiderId(50L);
        when(paymentRepository.findByOrderId(5L)).thenReturn(Optional.of(payment(5L, PaymentStatus.SUCCEEDED)));
        when(assignmentRepository.findByOrderIdAndStatus(5L, AssignmentStatus.ACTIVE)).thenReturn(Optional.of(assignment));
        when(riderLocationService.isOnline(50L)).thenReturn(false);

        var result = classifier.classify(order, now);
        assertThat(result.reason()).isEqualTo(DelayReason.RIDER_OFFLINE);
        assertThat(result.delayed()).isTrue();
    }

    @Test
    void classifiesDeliveryDelay() {
        Order order = baseOrder(6L, OrderStatus.PICKED_UP, DispatchState.ASSIGNED, now.minusSeconds(2500));
        order.setPickedUpAt(now.minusSeconds(2000));
        Assignment assignment = new Assignment();
        assignment.setRiderId(60L);
        when(paymentRepository.findByOrderId(6L)).thenReturn(Optional.of(payment(6L, PaymentStatus.SUCCEEDED)));
        when(assignmentRepository.findByOrderIdAndStatus(6L, AssignmentStatus.ACTIVE)).thenReturn(Optional.of(assignment));
        when(riderLocationService.isOnline(60L)).thenReturn(true);

        var result = classifier.classify(order, now);
        assertThat(result.reason()).isEqualTo(DelayReason.DELIVERY_DELAY);
        assertThat(result.delayed()).isTrue();
    }

    @Test
    void classifiesUnknownWhenNoEvidenceOrTerminal() {
        Order delivered = baseOrder(7L, OrderStatus.DELIVERED, DispatchState.CLOSED, now.minusSeconds(1000));
        var result = classifier.classify(delivered, now);
        assertThat(result.reason()).isEqualTo(DelayReason.UNKNOWN);
        assertThat(result.delayed()).isFalse();
    }

    private Order baseOrder(Long id, OrderStatus status, DispatchState dispatchState, Instant createdAt) {
        Order order = new Order();
        order.setId(id);
        order.setStatus(status);
        order.setDispatchState(dispatchState);
        order.setCreatedAt(createdAt);
        return order;
    }

    private Payment payment(Long orderId, PaymentStatus status) {
        Payment p = new Payment();
        p.setOrderId(orderId);
        p.setStatus(status);
        return p;
    }
}
