package org.example.tomato.payment;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.common.util.HashingUtil;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentWebhookService {

    private static final String PAYMENT_SUCCEEDED = "payment.succeeded";

    private final PaymentWebhookVerifier verifier;
    private final OrderRepository orderRepository;
    private final PaymentRepository paymentRepository;
    private final PaymentEventRepository paymentEventRepository;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    public Map<String, Object> processWebhook(String signatureHeader, byte[] rawBody) {
        // 1. Verify raw-body HMAC and timestamp freshness BEFORE parsing JSON
        long sigTimestamp = verifier.verify(signatureHeader, rawBody);

        // 2. Parse payload
        JsonNode root;
        try {
            root = objectMapper.readTree(rawBody);
        } catch (Exception ex) {
            throw ApiException.badRequest("INVALID_JSON", "Malformed webhook JSON body.");
        }

        String eventId = textOrNull(root, "id");
        String eventType = textOrNull(root, "type");
        JsonNode data = root.get("data");
        if (eventId == null || eventType == null || data == null || !data.isObject()) {
            throw ApiException.badRequest("INVALID_WEBHOOK_PAYLOAD",
                    "Webhook payload must include id, type, and data object.");
        }
        if (eventId.length() > 191) {
            throw ApiException.badRequest("INVALID_EVENT_ID", "Webhook event id exceeds max length 191.");
        }
        if (!PAYMENT_SUCCEEDED.equals(eventType)) {
            throw ApiException.badRequest("UNSUPPORTED_EVENT_TYPE", "Unsupported payment event type: " + eventType);
        }

        JsonNode orderIdNode = data.get("order_id");
        JsonNode amountNode = data.get("amount");
        if (orderIdNode == null || amountNode == null || !amountNode.isNumber()) {
            throw ApiException.badRequest("INVALID_WEBHOOK_PAYLOAD",
                    "Webhook data must include numeric order_id and amount.");
        }
        Long orderId;
        try {
            orderId = Long.parseLong(orderIdNode.asString());
        } catch (Exception ex) {
            throw ApiException.badRequest("INVALID_ORDER_ID", "order_id must be a valid integer.");
        }
        BigDecimal amount = amountNode.decimalValue();
        if (amount.signum() <= 0) {
            throw ApiException.badRequest("INVALID_AMOUNT", "amount must be positive.");
        }

        String payloadHash = HashingUtil.sha256Hex(rawBody);

        // 3. Atomic transactional persistence with strict lock order: order -> payment
        try {
            return transactionTemplate.execute(status -> {
                Order order = orderRepository.findByIdForUpdate(orderId)
                        .orElseThrow(() -> ApiException.notFound("ORDER_NOT_FOUND", "Order not found."));
                Payment payment = paymentRepository.findByOrderIdForUpdate(orderId)
                        .orElseThrow(() -> ApiException.notFound("PAYMENT_NOT_FOUND", "Payment not found."));

                if (payment.getAmount().compareTo(amount) != 0) {
                    throw ApiException.badRequest("PAYMENT_AMOUNT_MISMATCH",
                            "Webhook amount does not match expected order total.");
                }

                // Deduplicate event ID via primary key constraint
                if (paymentEventRepository.existsById(eventId)) {
                    throw ApiException.conflict("DUPLICATE_WEBHOOK_EVENT",
                            "Payment webhook event already processed.");
                }
                paymentEventRepository.saveAndFlush(
                        new PaymentEvent(eventId, payment.getId(), eventType, payloadHash, sigTimestamp));

                if (order.getStatus() == OrderStatus.CANCELLED) {
                    log.warn("Ops alert: received late payment.succeeded event {} for CANCELLED order {}",
                            eventId, orderId);
                    return Map.of(
                            "status", "IGNORED_CANCELLED_ORDER",
                            "event_id", eventId,
                            "order_id", orderId,
                            "payment_status", payment.getStatus().name()
                    );
                }

                if (payment.getStatus() == PaymentStatus.SUCCEEDED) {
                    // Already paid — do not mutate payment again
                    return Map.of(
                            "status", "ALREADY_PAID",
                            "event_id", eventId,
                            "order_id", orderId,
                            "payment_status", payment.getStatus().name()
                    );
                }

                Instant now = orderRepository.currentDatabaseTime();
                payment.setStatus(PaymentStatus.SUCCEEDED);
                payment.setPaidAt(now);
                paymentRepository.save(payment);

                return Map.of(
                        "status", "PROCESSED",
                        "event_id", eventId,
                        "order_id", orderId,
                        "payment_status", payment.getStatus().name()
                );
            });
        } catch (DataIntegrityViolationException dup) {
            throw ApiException.conflict("DUPLICATE_WEBHOOK_EVENT",
                    "Payment webhook event already processed.");
        }
    }

    private String textOrNull(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        String val = child.asString().trim();
        return val.isEmpty() ? null : val;
    }
}
