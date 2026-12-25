package org.example.tomato.dispatch;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.tx.TransactionRetryExecutor;
import org.example.tomato.event.OutboxService;
import org.example.tomato.order.DispatchState;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.payment.Payment;
import org.example.tomato.payment.PaymentRepository;
import org.example.tomato.payment.PaymentStatus;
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
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NoRiderRefundServiceTest {

    @Mock private OrderRepository orderRepository;
    @Mock private OfferRepository offerRepository;
    @Mock private AssignmentRepository assignmentRepository;
    @Mock private PaymentRepository paymentRepository;
    @Mock private OutboxService outboxService;
    @Mock private TransactionTemplate transactionTemplate;

    private NoRiderRefundService service;

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(new SimpleTransactionStatus());
        });
        TomatoProperties props = new TomatoProperties();
        props.getDispatch().setNoRiderCancelSeconds(120);
        TransactionRetryExecutor retry = new TransactionRetryExecutor(transactionTemplate, props);
        service = new NoRiderRefundService(
                orderRepository, offerRepository, assignmentRepository,
                paymentRepository, outboxService, transactionTemplate, retry, props
        );
    }

    @Test
    void cancelsTimedOutWaitingOrderAndRefundsSucceededPayment() {
        Instant dbNow = Instant.parse("2026-12-25T12:00:00Z");
        Order order = readyWaitingOrder(10L, dbNow.minusSeconds(130));
        Payment payment = new Payment(10L, new BigDecimal("350.00"));
        payment.setId(99L);
        payment.setStatus(PaymentStatus.SUCCEEDED);

        when(orderRepository.findByIdForUpdate(10L)).thenReturn(Optional.of(order));
        when(offerRepository.existsByOrderIdAndStatus(10L, OfferStatus.PENDING)).thenReturn(false);
        when(assignmentRepository.existsByOrderIdAndStatus(10L, AssignmentStatus.ACTIVE)).thenReturn(false);
        when(orderRepository.currentDatabaseTime()).thenReturn(dbNow);
        when(paymentRepository.findByOrderIdForUpdate(10L)).thenReturn(Optional.of(payment));

        boolean cancelled = service.cancelAndRefundOrder(10L, 120);

        assertThat(cancelled).isTrue();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getDispatchState()).isEqualTo(DispatchState.CLOSED);
        assertThat(order.getCancellationReason()).isEqualTo(NoRiderRefundService.CANCELLATION_REASON);
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        verify(outboxService).enqueue(eq("PAYMENT"), eq(99L), eq("payment.refunded"), any());
        verify(outboxService).enqueue(eq("ORDER"), eq(10L), eq("order.cancelled"), any());
    }

    @Test
    void skipsOrderIfPendingOfferExists() {
        Order order = readyWaitingOrder(11L, Instant.parse("2026-12-25T11:50:00Z"));
        when(orderRepository.findByIdForUpdate(11L)).thenReturn(Optional.of(order));
        when(offerRepository.existsByOrderIdAndStatus(11L, OfferStatus.PENDING)).thenReturn(true);

        assertThat(service.cancelAndRefundOrder(11L, 120)).isFalse();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.READY);
        verify(paymentRepository, never()).save(any());
    }

    private Order readyWaitingOrder(Long id, Instant readyAt) {
        Order o = new Order();
        o.setId(id);
        o.setStatus(OrderStatus.READY);
        o.setDispatchState(DispatchState.WAITING);
        o.setReadyAt(readyAt);
        return o;
    }
}
