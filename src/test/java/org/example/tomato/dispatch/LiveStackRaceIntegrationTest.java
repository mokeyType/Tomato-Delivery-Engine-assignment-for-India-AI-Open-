package org.example.tomato.dispatch;

import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.evaluation.EvalActorService;
import org.example.tomato.evaluation.EvalDtos;
import org.example.tomato.order.OrderDtos;
import org.example.tomato.order.OrderService;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.payment.PaymentWebhookService;
import org.example.tomato.payment.PaymentWebhookVerifier;
import org.example.tomato.rider.Rider;
import org.example.tomato.rider.RiderRepository;
import org.example.tomato.user.UserRole;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * G1: Real multi-threaded concurrency & invariant integration tests against live MySQL + Redis + Kafka.
 * Run with: TOMATO_LIVE_TESTS=true ./mvnw -Dtest=LiveStackRaceIntegrationTest test
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named = "TOMATO_LIVE_TESTS", matches = "true")
class LiveStackRaceIntegrationTest {

    @Autowired private EvalActorService evalActorService;
    @Autowired private OrderService orderService;
    @Autowired private PaymentWebhookService webhookService;
    @Autowired private DispatchService dispatchService;
    @Autowired private OfferRepository offerRepository;
    @Autowired private AssignmentRepository assignmentRepository;
    @Autowired private RiderRepository riderRepository;

    @Value("${tomato.payment.webhook-secret}")
    private String webhookSecret;

    @Test
    void concurrentDuplicateOrderCreationProducesExactlyOneOrder() throws Exception {
        var actors = evalActorService.createActors(new EvalDtos.CreateActorsRequest(
                1, 1, 1, new LatLng(new BigDecimal("30.704600"), new BigDecimal("76.717900")), 2));
        AuthenticatedUser customer = new AuthenticatedUser(actors.customers().get(0).id(), "c@eval", UserRole.CUSTOMER);
        Long restaurantId = actors.restaurants().get(0).id();
        String idemKey = "race-" + UUID.randomUUID();
        var req = new OrderDtos.CreateOrderRequest(
                restaurantId, new BigDecimal("350.00"),
                new LatLng(new BigDecimal("30.714600"), new BigDecimal("76.727900")));

        int threads = 8;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<Long>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return orderService.createOrder(customer, idemKey, req).id();
            }));
        }
        start.countDown();
        Set<Long> ids = Collections.newSetFromMap(new java.util.concurrent.ConcurrentHashMap<>());
        for (Future<Long> f : futures) {
            ids.add(f.get());
        }
        pool.shutdown();
        assertThat(ids).hasSize(1);
    }

    @Test
    void singleRiderCapacity2NeverExceedsCapacityUnderConcurrentDispatch() throws Exception {
        var actors = evalActorService.createActors(new EvalDtos.CreateActorsRequest(
                1, 1, 3, new LatLng(new BigDecimal("30.704600"), new BigDecimal("76.717900")), 2));
        Long riderId = actors.riders().get(0).id();
        Long restaurantId = actors.restaurants().get(0).id();
        AuthenticatedUser restaurant = new AuthenticatedUser(restaurantId, "r@eval", UserRole.RESTAURANT);

        List<Long> orderIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            AuthenticatedUser customer = new AuthenticatedUser(actors.customers().get(i).id(), "c" + i + "@eval", UserRole.CUSTOMER);
            var order = orderService.createOrder(customer, "cap-" + UUID.randomUUID(),
                    new OrderDtos.CreateOrderRequest(restaurantId, new BigDecimal("200.00"),
                            new LatLng(new BigDecimal("30.710000"), new BigDecimal("76.720000"))));
            payOrder(order.id(), "200.00");
            orderService.updateStatus(restaurant, order.id(), new OrderDtos.UpdateOrderStatusRequest(OrderStatus.ACCEPTED, null));
            orderService.updateStatus(restaurant, order.id(), new OrderDtos.UpdateOrderStatusRequest(OrderStatus.READY, null));
            orderIds.add(order.id());
        }

        // Fire dispatch concurrently for all 3 orders against 1 rider with capacity 2
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(3);
        AtomicInteger offeredCount = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();
        for (Long oid : orderIds) {
            futures.add(pool.submit(() -> {
                start.await();
                if (dispatchService.attemptDispatchOrder(oid)) {
                    offeredCount.incrementAndGet();
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        Rider rider = riderRepository.findById(riderId).orElseThrow();
        assertThat(rider.getOccupiedCapacity() + rider.getReservedCapacity()).isLessThanOrEqualTo(2);
        assertThat(offeredCount.get()).isLessThanOrEqualTo(2);
        long pendingOffers = orderIds.stream()
                .filter(oid -> offerRepository.existsByOrderIdAndStatus(oid, OfferStatus.PENDING))
                .count();
        assertThat(pendingOffers).isEqualTo(offeredCount.get());
        assertThat(pendingOffers).isLessThanOrEqualTo(2);
        for (Long oid : orderIds) {
            boolean hasPending = offerRepository.existsByOrderIdAndStatus(oid, OfferStatus.PENDING);
            boolean hasActive = assignmentRepository.existsByOrderIdAndStatus(oid, AssignmentStatus.ACTIVE);
            assertThat(hasPending && hasActive).isFalse();
        }
    }

    private void payOrder(Long orderId, String amount) {
        byte[] body = ("{\"id\":\"evt_" + UUID.randomUUID() + "\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":" + orderId + ",\"amount\":" + amount + "}}")
                .getBytes(StandardCharsets.UTF_8);
        String sig = PaymentWebhookVerifier.signHeader(webhookSecret, Instant.now().getEpochSecond(), body);
        webhookService.processWebhook(sig, body);
    }
}
