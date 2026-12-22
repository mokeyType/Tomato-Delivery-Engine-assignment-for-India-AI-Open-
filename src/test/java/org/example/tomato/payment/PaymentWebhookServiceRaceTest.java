package org.example.tomato.payment;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentWebhookServiceRaceTest {

    private static final String SECRET = "whsec_aiopen_r2_test";

    @Mock private OrderRepository orderRepository;
    @Mock private PaymentRepository paymentRepository;
    @Mock private PaymentEventRepository paymentEventRepository;
    @Mock private TransactionTemplate transactionTemplate;

    private PaymentWebhookService service;

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(new SimpleTransactionStatus());
        });
        TomatoProperties props = new TomatoProperties();
        props.getPayment().setWebhookSecret(SECRET);
        props.getPayment().setToleranceSeconds(300);
        service = new PaymentWebhookService(
                new PaymentWebhookVerifier(props),
                orderRepository, paymentRepository, paymentEventRepository,
                new ObjectMapper(), transactionTemplate
        );
    }

    @Test
    void duplicateWebhookEventReturns409WithoutMutatingPayment() {
        byte[] body = "{\"id\":\"evt_dup\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":1,\"amount\":500}}".getBytes(StandardCharsets.UTF_8);
        String sig = PaymentWebhookVerifier.signHeader(SECRET, Instant.now().getEpochSecond(), body);

        Order order = new Order();
        order.setId(1L);
        order.setStatus(OrderStatus.PLACED);
        Payment payment = new Payment(1L, new BigDecimal("500.00"));
        payment.setId(10L);

        when(orderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(order));
        when(paymentRepository.findByOrderIdForUpdate(1L)).thenReturn(Optional.of(payment));
        when(paymentEventRepository.existsById("evt_dup")).thenReturn(true);

        assertThatThrownBy(() -> service.processWebhook(sig, body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> {
                    assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(((ApiException) ex).getCode()).isEqualTo("DUPLICATE_WEBHOOK_EVENT");
                });
        verify(paymentRepository, never()).save(any());
    }

    @Test
    void latePaymentCannotReopenCancelledOrder() {
        byte[] body = "{\"id\":\"evt_late\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":1,\"amount\":500}}".getBytes(StandardCharsets.UTF_8);
        String sig = PaymentWebhookVerifier.signHeader(SECRET, Instant.now().getEpochSecond(), body);

        Order cancelled = new Order();
        cancelled.setId(1L);
        cancelled.setStatus(OrderStatus.CANCELLED);
        Payment payment = new Payment(1L, new BigDecimal("500.00"));
        payment.setId(10L);

        when(orderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(cancelled));
        when(paymentRepository.findByOrderIdForUpdate(1L)).thenReturn(Optional.of(payment));
        when(paymentEventRepository.existsById("evt_late")).thenReturn(false);

        var res = service.processWebhook(sig, body);
        assertThat(res.get("status")).isEqualTo("IGNORED_CANCELLED_ORDER");
        assertThat(cancelled.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        verify(paymentRepository, never()).save(any());
    }

    @Test
    void amountMismatchRejectedWith400() {
        byte[] body = "{\"id\":\"evt_amt\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":1,\"amount\":499}}".getBytes(StandardCharsets.UTF_8);
        String sig = PaymentWebhookVerifier.signHeader(SECRET, Instant.now().getEpochSecond(), body);

        Order order = new Order();
        order.setId(1L);
        order.setStatus(OrderStatus.PLACED);
        Payment payment = new Payment(1L, new BigDecimal("500.00"));
        payment.setId(10L);

        when(orderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(order));
        when(paymentRepository.findByOrderIdForUpdate(1L)).thenReturn(Optional.of(payment));

        assertThatThrownBy(() -> service.processWebhook(sig, body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> {
                    assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(((ApiException) ex).getCode()).isEqualTo("PAYMENT_AMOUNT_MISMATCH");
                });
    }
}
