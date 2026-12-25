package org.example.tomato.dispatch;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Automatically cancels READY/WAITING orders and refunds succeeded payments when no rider
 * could be assigned within {@code tomato.dispatch.no-rider-cancel-seconds} (even after
 * progressive search-radius expansion).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class NoRiderRefundService {

    public static final String CANCELLATION_REASON = "NO_RIDER_AVAILABLE_AUTO_REFUND";

    private final OrderRepository orderRepository;
    private final OfferRepository offerRepository;
    private final AssignmentRepository assignmentRepository;
    private final PaymentRepository paymentRepository;
    private final OutboxService outboxService;
    private final TransactionTemplate transactionTemplate;
    private final TransactionRetryExecutor retryExecutor;
    private final TomatoProperties properties;

    public int cancelAndRefundTimedOutOrders(int batchLimit) {
        long cancelAfterSeconds = properties.getDispatch().getNoRiderCancelSeconds();
        if (cancelAfterSeconds <= 0) {
            return 0;
        }
        List<Long> candidateIds = transactionTemplate.execute(status -> {
            Instant dbNow = orderRepository.currentDatabaseTime();
            Instant readyBefore = dbNow.minusSeconds(cancelAfterSeconds);
            return orderRepository.findTimedOutWaitingOrderIds(readyBefore, PageRequest.of(0, batchLimit));
        });
        if (candidateIds == null || candidateIds.isEmpty()) {
            return 0;
        }

        int cancelledCount = 0;
        for (Long orderId : candidateIds) {
            boolean done = cancelAndRefundOrder(orderId, cancelAfterSeconds);
            if (done) {
                cancelledCount++;
            }
        }
        return cancelledCount;
    }

    public boolean cancelAndRefundOrder(Long orderId, long cancelAfterSeconds) {
        Boolean result = retryExecutor.execute("no-rider-refund-" + orderId, () -> {
            Order order = orderRepository.findByIdForUpdate(orderId).orElse(null);
            if (order == null
                    || order.getStatus() != OrderStatus.READY
                    || order.getDispatchState() != DispatchState.WAITING
                    || order.getReadyAt() == null) {
                return false;
            }
            if (offerRepository.existsByOrderIdAndStatus(orderId, OfferStatus.PENDING)
                    || assignmentRepository.existsByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)) {
                return false;
            }
            Instant dbNow = orderRepository.currentDatabaseTime();
            if (order.getReadyAt().isAfter(dbNow.minusSeconds(cancelAfterSeconds))) {
                return false;
            }

            order.setStatus(OrderStatus.CANCELLED);
            order.setDispatchState(DispatchState.CLOSED);
            order.setCancelledAt(dbNow);
            order.setCancellationReason(CANCELLATION_REASON);
            orderRepository.save(order);

            boolean refunded = false;
            Payment payment = paymentRepository.findByOrderIdForUpdate(orderId).orElse(null);
            if (payment != null && payment.getStatus() == PaymentStatus.SUCCEEDED) {
                payment.setStatus(PaymentStatus.REFUNDED);
                paymentRepository.save(payment);
                refunded = true;

                Map<String, Object> refundPayload = new LinkedHashMap<>();
                refundPayload.put("order_id", orderId);
                refundPayload.put("payment_id", payment.getId());
                refundPayload.put("amount", payment.getAmount());
                refundPayload.put("reason", "NO_RIDER_AVAILABLE");
                refundPayload.put("refunded_at", dbNow.toString());
                outboxService.enqueue("PAYMENT", payment.getId(), "payment.refunded", refundPayload);
            }

            Map<String, Object> cancelPayload = new LinkedHashMap<>();
            cancelPayload.put("order_id", orderId);
            cancelPayload.put("status", OrderStatus.CANCELLED.name());
            cancelPayload.put("dispatch_state", DispatchState.CLOSED.name());
            cancelPayload.put("reason", CANCELLATION_REASON);
            cancelPayload.put("refunded", refunded);
            outboxService.enqueue("ORDER", orderId, "order.cancelled", cancelPayload);

            log.info("Auto-cancelled order {} (no rider available after {}s); refunded={}",
                    orderId, cancelAfterSeconds, refunded);
            return true;
        });
        return Boolean.TRUE.equals(result);
    }
}
