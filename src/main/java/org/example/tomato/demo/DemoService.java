package org.example.tomato.demo;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.util.GeoMath;
import org.example.tomato.dispatch.NoRiderRefundService;
import org.example.tomato.dispatch.OfferRepository;
import org.example.tomato.dispatch.SurgeEvaluator;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.payment.PaymentWebhookVerifier;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.rider.RiderRepository;
import org.example.tomato.tracking.TrackingService;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs an interactive live demo against this server's REAL HTTP endpoints so every step
 * exercises JWT auth, raw-body HMAC webhook verification, Outbox -> Kafka -> Redis GEO dispatch,
 * route-aware batching, surge-aware assignment, atomic offer acceptance, moving GPS pings,
 * ETA calculation, and delivery.
 * Gated strictly by EVAL_ENABLED=true; never exposes the webhook secret to browsers.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DemoService {

    private static final double BASE_LAT = 30.7046;
    private static final double BASE_LNG = 76.7179;
    // Strict memory caps keep replay buffer compact even under large runs
    private static final int MAX_BUFFERED_LOGS = 500;
    private static final int MAX_BUFFERED_ORDERS = 500;
    private static final int MAX_BUFFERED_AI_HISTORY = 50;
    private static final int MAX_BUFFERED_CHECK_HISTORY = 50;
    private static final int MAX_HISTORY_PER_ORDER = 20;

    private final TomatoProperties properties;
    private final ObjectMapper objectMapper;
    private final Environment environment;
    private final SurgeEvaluator surgeEvaluator;
    private final RiderLocationService riderLocationService;
    private final OrderRepository orderRepository;
    private final OfferRepository offerRepository;
    private final RiderRepository riderRepository;
    private final TransactionTemplate transactionTemplate;
    private final Semaphore concurrencyGate = new Semaphore(1);
    private final AtomicReference<DemoSession> activeSession = new AtomicReference<>();
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public DemoStatus currentStatus() {
        DemoSession session = activeSession.get();
        if (session == null) {
            return new DemoStatus(false, false, null, 0);
        }
        return new DemoStatus(session.running.get(), true, session.runId, session.ordersCount);
    }

    public boolean stopActiveDemo() {
        DemoSession session = activeSession.get();
        if (session == null || !session.running.get()) {
            return false;
        }
        session.userStopped.set(true);
        session.stopThreads.set(true);
        publishEvent(session, "log", logLine("INFO",
                "Stop requested — retiring demo riders and cancelling unfinished orders from this run..."));
        return true;
    }

    public SseEmitter attachToActiveStream() {
        DemoSession session = activeSession.get();
        if (session == null) {
            SseEmitter emitter = new SseEmitter(10_000L);
            sendOne(emitter, "error", Map.of("message", "No active demo run to attach to."));
            emitter.complete();
            return emitter;
        }
        long sseTimeoutMs = Math.max(600_000L, session.sseTimeoutMs);
        SseEmitter emitter = new SseEmitter(sseTimeoutMs);
        attachSubscriber(session, emitter);
        return emitter;
    }

    public SseEmitter startDemoStream(int requestedOrders,
                                      int requestedRiders,
                                      int requestedRestaurants,
                                      int requestedCapacity,
                                      int requestedDurationSeconds,
                                      boolean simulateCancellations,
                                      boolean simulateSecurityChecks,
                                      boolean simulateAiSupport) {
        int ordersCount = Math.max(1, requestedOrders);
        int ridersCount = Math.max(0, requestedRiders);
        int capacity = Math.max(1, requestedCapacity);
        int restaurantsCount = requestedRestaurants > 0
                ? Math.max(1, requestedRestaurants)
                : Math.max(1, (ordersCount + 2) / 3);
        int durationSeconds = Math.max(0, requestedDurationSeconds);
        int customersCount = ordersCount;

        long sseTimeoutMs = Math.max(600_000L, (durationSeconds * 1000L) + 300_000L);
        SseEmitter emitter = new SseEmitter(sseTimeoutMs);
        if (!concurrencyGate.tryAcquire()) {
            sendOne(emitter, "error", Map.of(
                    "message", "Another demo run is already in progress. Reattaching or wait for it to finish."));
            emitter.complete();
            return emitter;
        }

        DemoSession session = new DemoSession(UUID.randomUUID().toString().substring(0, 8), ordersCount, sseTimeoutMs);
        activeSession.set(session);
        attachSubscriber(session, emitter);

        String port = environment.getProperty("local.server.port", environment.getProperty("server.port", "8080"));
        String baseUrl = "http://127.0.0.1:" + port;

        executor.submit(() -> {
            try {
                runDemoFlow(session, baseUrl, ordersCount, ridersCount, restaurantsCount,
                        customersCount, capacity, durationSeconds,
                        simulateCancellations, simulateSecurityChecks, simulateAiSupport);
            } catch (Exception ex) {
                log.warn("Live demo error: {}", ex.getMessage());
                publishEvent(session, "log", logLine("ERROR", "Demo stopped: " + ex.getMessage()));
            } finally {
                session.stopThreads.set(true);
                session.running.set(false);
                concurrencyGate.release();
                completeSubscribers(session);
            }
        });
        return emitter;
    }

    private void runDemoFlow(DemoSession session,
                             String baseUrl,
                             int ordersCount,
                             int ridersCount,
                             int restaurantsCount,
                             int customersCount,
                             int capacity,
                             int durationSeconds,
                             boolean simulateCancellations,
                             boolean simulateSecurityChecks,
                             boolean simulateAiSupport) throws Exception {
        publishEvent(session, "demo_started", Map.of(
                "run_id", session.runId,
                "orders", ordersCount,
                "riders", ridersCount,
                "restaurants", restaurantsCount,
                "capacity", capacity,
                "duration_seconds", durationSeconds,
                "timestamp", Instant.now().toString()
        ));
        publishEvent(session, "log", logLine("INFO", "Calling POST /api/eval/actors to provision "
                + ridersCount + " riders (cap " + capacity + "), " + restaurantsCount + " restaurants, "
                + customersCount + " customers..."));

        String actorsReq = objectMapper.writeValueAsString(Map.of(
                "riders", ridersCount,
                "restaurants", restaurantsCount,
                "customers", customersCount,
                "near", Map.of("lat", BASE_LAT, "lng", BASE_LNG),
                "rider_capacity", capacity
        ));
        HttpResponse<String> actorsResp = sendJson("POST", baseUrl + "/api/eval/actors", actorsReq, Map.of());
        if (actorsResp.statusCode() < 200 || actorsResp.statusCode() >= 300) {
            throw new IllegalStateException("eval/actors returned HTTP " + actorsResp.statusCode() + ": " + actorsResp.body());
        }
        JsonNode actorsJson = objectMapper.readTree(actorsResp.body());
        List<Actor> riders = parseActors(actorsJson.get("riders"));
        List<Actor> restaurants = parseActors(actorsJson.get("restaurants"));
        List<Actor> customers = parseActors(actorsJson.get("customers"));

        publishEvent(session, "actors_created", Map.of(
                "riders", riders.size(),
                "restaurants", restaurants.size(),
                "customers", customers.size()
        ));
        if (riders.isEmpty()) {
            publishEvent(session, "log", logLine("INFO",
                    "0 riders mode: orders will wait in READY/WAITING, then auto-cancel & refund after "
                            + properties.getDispatch().getNoRiderCancelSeconds() + "s."));
        } else {
            publishEvent(session, "log", logLine("OK",
                    "Actors created & riders seeded into Redis GEO. Starting concurrent rider workers..."));
        }

        AtomicInteger created = new AtomicInteger();
        AtomicInteger paid = new AtomicInteger();
        AtomicInteger ready = new AtomicInteger();
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();
        AtomicInteger cancelled = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger capacityViolations = new AtomicInteger();
        List<Long> offerLatenciesMs = Collections.synchronizedList(new ArrayList<>());
        ConcurrentHashMap<Long, Long> readyTimeMs = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, double[]> orderDeliveryTarget = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, double[]> orderPickupTarget = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Set<Long>> orderAssignedRiders = new ConcurrentHashMap<>();
        Set<Long> thisRunOrders = ConcurrentHashMap.newKeySet();
        Set<Long> deliveredThisRun = ConcurrentHashMap.newKeySet();
        AtomicBoolean cancelledAiAsked = new AtomicBoolean(false);
        ConcurrentHashMap<Long, AtomicInteger> riderActiveCount = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, RiderLiveState> riderLiveStates = new ConcurrentHashMap<>();
        for (int ri = 0; ri < riders.size(); ri++) {
            Actor r = riders.get(ri);
            riderActiveCount.put(r.id(), new AtomicInteger(0));
            double[] startPos = initialRiderCoords(ri);
            riderLiveStates.put(r.id(), new RiderLiveState(r.id(), startPos[0], startPos[1], capacity));
        }

        // Start background Surge monitor streaming real demand/supply every 1s
        AtomicBoolean stopRiders = session.stopThreads;
        executor.submit(() -> {
            while (!stopRiders.get()) {
                try {
                    publishEvent(session, "surge_update", surgeEvaluator.evaluateCurrent());
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception ignored) {
                }
            }
        });

        // Broadcast all riders (idle + busy) in one compact batch every 1.2s so idle riders stay visible on the map
        executor.submit(() -> {
            while (!stopRiders.get()) {
                try {
                    publishRiderLocations(session, riderLiveStates);
                    Thread.sleep(1200);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception ignored) {
                }
            }
        });
        publishRiderLocations(session, riderLiveStates);

        // Start rider workers in PARALLEL with staggered polling so big fleets don't spike 200 req/s at t=0
        long pollSleepMs = Math.max(500L, Math.min(4000L, riders.size() * 40L));
        CountDownLatch ridersDone = new CountDownLatch(riders.size());
        for (int ri = 0; ri < riders.size(); ri++) {
            final int riderIndex = ri;
            final Actor rider = riders.get(ri);
            executor.submit(() -> {
                try {
                    runRiderWorker(session, baseUrl, rider, riderIndex, capacity, pollSleepMs,
                            stopRiders, accepted, delivered, errors, capacityViolations,
                            offerLatenciesMs, readyTimeMs, orderPickupTarget, orderDeliveryTarget,
                            orderAssignedRiders, riderActiveCount, riderLiveStates,
                            thisRunOrders, deliveredThisRun);
                } finally {
                    ridersDone.countDown();
                }
            });
        }

        // Place orders, pay via signed HMAC webhook, accept, mark READY concurrently with active riders
        String secret = properties.getPayment().getWebhookSecret();
        ExecutorService orderPool = Executors.newFixedThreadPool(Math.min(6, ordersCount));
        CountDownLatch ordersDone = new CountDownLatch(ordersCount);
        for (int i = 0; i < ordersCount; i++) {
            if (session.userStopped.get()) {
                ordersDone.countDown();
                continue;
            }
            final int idx = i;
            orderPool.submit(() -> {
                try {
                    if (session.userStopped.get()) {
                        return;
                    }
                    Actor cust = customers.get(idx % customers.size());
                    Actor rest = restaurants.get(idx % restaurants.size());
                    // Spread delivery points across a ~2.0 to ~5.5 km city radius (~11 km diameter) for realistic city-wide routes & ETAs
                    double angle = idx * 2.399963229728653;
                    double distDeg = 0.018 + (0.032 * Math.sqrt((idx + 1.0) / ordersCount));
                    double delLat = round6(BASE_LAT + distDeg * Math.sin(angle));
                    double delLng = round6(BASE_LNG + distDeg * Math.cos(angle));
                    double total = 199.0 + ((idx % 10) * 35.0);

                    String idemKey = "demo-" + UUID.randomUUID();
                    String createBody = objectMapper.writeValueAsString(Map.of(
                            "restaurant_id", rest.id(),
                            "total", total,
                            "delivery_location", Map.of("lat", delLat, "lng", delLng)
                    ));
                    HttpResponse<String> createResp = sendJson("POST", baseUrl + "/api/orders", createBody, Map.of(
                            "Authorization", "Bearer " + cust.token(),
                            "Idempotency-Key", idemKey
                    ));
                    if (createResp.statusCode() < 200 || createResp.statusCode() >= 300) {
                        errors.incrementAndGet();
                        publishEvent(session, "log", logLine("ERROR",
                                "Create order failed: HTTP " + createResp.statusCode()));
                        return;
                    }
                    JsonNode orderJson = objectMapper.readTree(createResp.body());
                    long orderId = orderJson.get("id").asLong();
                    thisRunOrders.add(orderId);
                    orderDeliveryTarget.put(orderId, new double[]{delLat, delLng});
                    orderPickupTarget.put(orderId, new double[]{
                            orderJson.get("pickup_location").get("lat").asDouble(),
                            orderJson.get("pickup_location").get("lng").asDouble()
                    });
                    created.incrementAndGet();
                    double pickLat = orderJson.get("pickup_location").get("lat").asDouble();
                    double pickLng = orderJson.get("pickup_location").get("lng").asDouble();
                    Map<String, Object> placedEvt = new LinkedHashMap<>();
                    placedEvt.put("order_id", orderId);
                    placedEvt.put("restaurant_id", rest.id());
                    placedEvt.put("customer_id", cust.id());
                    placedEvt.put("stage", "PLACED");
                    placedEvt.put("status", "PLACED");
                    placedEvt.put("dispatch_state", "NOT_READY");
                    placedEvt.put("actor_label", "Customer #" + cust.id());
                    placedEvt.put("pickup_lat", pickLat);
                    placedEvt.put("pickup_lng", pickLng);
                    placedEvt.put("drop_lat", delLat);
                    placedEvt.put("drop_lng", delLng);
                    placedEvt.put("detail", "Total ₹" + (int) total + " at Restaurant #" + rest.id());
                    placedEvt.put("timestamp", Instant.now().toString());
                    publishEvent(session, "order_update", placedEvt);
                    publishEvent(session, "log", taggedLog("PLACED", orderId,
                            "Order #" + orderId + " placed (₹" + (int) total + ") by Customer #" + cust.id() + " at Restaurant #" + rest.id() + " — waiting for payment"));

                    // Edge-case check #1: Idempotency retry with identical Idempotency-Key returns same order ID
                    if (simulateSecurityChecks && idx == 0) {
                        HttpResponse<String> dupResp = sendJson("POST", baseUrl + "/api/orders", createBody, Map.of(
                                "Authorization", "Bearer " + cust.token(),
                                "Idempotency-Key", idemKey
                        ));
                        long dupOrderId = (dupResp.statusCode() >= 200 && dupResp.statusCode() < 300)
                                ? objectMapper.readTree(dupResp.body()).get("id").asLong() : -1L;
                        boolean pass = dupOrderId == orderId;
                        Map<String, Object> ck = new LinkedHashMap<>();
                        ck.put("name", "idempotency_retry");
                        ck.put("label", "Duplicate Order Retry (Idempotency-Key)");
                        ck.put("order_id", orderId);
                        ck.put("http_status", dupResp.statusCode());
                        ck.put("expected", "Same Order #" + orderId);
                        ck.put("passed", pass);
                        ck.put("detail", pass ? "Same Order #" + orderId + " returned (0 duplicates)" : "Unexpected ID: " + dupOrderId);
                        ck.put("timestamp", Instant.now().toString());
                        publishEvent(session, "check_result", ck);
                        publishEvent(session, "log", taggedLog(pass ? "OK" : "ERROR", orderId,
                                "Idempotency check: retried Order #" + orderId + " -> got #" + dupOrderId));
                    }

                    if (session.userStopped.get()) {
                        return;
                    }

                    // Realistic scenario: customer cancels in PLACED (~8% when ordersCount >= 4)
                    if (simulateCancellations && ordersCount >= 4 && idx % 13 == 3) {
                        HttpResponse<String> cancelResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                "{\"status\":\"CANCELLED\",\"reason\":\"Customer changed mind\"}",
                                Map.of("Authorization", "Bearer " + cust.token()));
                        if (cancelResp.statusCode() == 200) {
                            cancelled.incrementAndGet();
                            emitOrderUpdate(session, orderId, "CANCELLED", "CANCELLED", "CLOSED",
                                    null, null, null, null, "Cancelled by Customer #" + cust.id() + " before payment",
                                    "Customer #" + cust.id());
                            publishEvent(session, "log", taggedLog("CANCELLED", orderId,
                                    "Order #" + orderId + " cancelled by Customer #" + cust.id() + " (PLACED)"));
                            if (simulateAiSupport && cancelledAiAsked.compareAndSet(false, true)) {
                                askAiSupport(session, baseUrl, orderId, cust.token(), "CANCELLED",
                                        "Why was my order cancelled and what about my payment?", null);
                            }
                            return;
                        }
                    }

                    String eventId = "demo_evt_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
                    byte[] whRaw = objectMapper.writeValueAsString(Map.of(
                            "id", eventId,
                            "type", "payment.succeeded",
                            "data", Map.of("order_id", orderId, "amount", total)
                    )).getBytes(StandardCharsets.UTF_8);

                    // Edge-case check #2: Forged HMAC signature MUST be rejected with 401
                    if (simulateSecurityChecks && idx == 0) {
                        String badSig = PaymentWebhookVerifier.signHeader("wrong_forged_secret", Instant.now().getEpochSecond(), whRaw);
                        HttpResponse<String> forgedResp = sendRaw("POST", baseUrl + "/api/payments/webhook", whRaw, Map.of(
                                "Content-Type", "application/json",
                                "X-Signature", badSig
                        ));
                        boolean pass = forgedResp.statusCode() == 401;
                        Map<String, Object> ck = new LinkedHashMap<>();
                        ck.put("name", "forged_webhook");
                        ck.put("label", "Forged Payment Webhook Rejected");
                        ck.put("order_id", orderId);
                        ck.put("http_status", forgedResp.statusCode());
                        ck.put("expected", "HTTP 401 Unauthorized");
                        ck.put("passed", pass);
                        ck.put("detail", "HTTP " + forgedResp.statusCode() + (pass ? " Unauthorized (blocked)" : " unexpected"));
                        ck.put("timestamp", Instant.now().toString());
                        publishEvent(session, "check_result", ck);
                        publishEvent(session, "log", taggedLog(pass ? "OK" : "ERROR", orderId,
                                "Security check: forged HMAC webhook returned HTTP " + forgedResp.statusCode()));
                    }

                    String sig = PaymentWebhookVerifier.signHeader(secret, Instant.now().getEpochSecond(), whRaw);
                    HttpResponse<String> whResp = sendRaw("POST", baseUrl + "/api/payments/webhook", whRaw, Map.of(
                            "Content-Type", "application/json",
                            "X-Signature", sig
                    ));
                    if (whResp.statusCode() != 200) {
                        errors.incrementAndGet();
                        publishEvent(session, "log", taggedLog("ERROR", orderId,
                                "Order #" + orderId + " payment webhook failed (HTTP " + whResp.statusCode() + ")"));
                        return;
                    }
                    paid.incrementAndGet();
                    emitOrderUpdate(session, orderId, "PAID", "PLACED", "NOT_READY",
                            null, null, null, null, "Payment confirmed (HMAC verified)",
                            "Payment Webhook");
                    publishEvent(session, "log", taggedLog("PAID", orderId,
                            "Order #" + orderId + " payment confirmed"));

                    // Edge-case check #3: Replayed webhook event ID MUST be rejected with 409
                    if (simulateSecurityChecks && idx == 0) {
                        HttpResponse<String> replayResp = sendRaw("POST", baseUrl + "/api/payments/webhook", whRaw, Map.of(
                                "Content-Type", "application/json",
                                "X-Signature", sig
                        ));
                        boolean pass = replayResp.statusCode() == 409;
                        Map<String, Object> ck = new LinkedHashMap<>();
                        ck.put("name", "replay_webhook");
                        ck.put("label", "Replayed Payment Webhook Rejected");
                        ck.put("order_id", orderId);
                        ck.put("http_status", replayResp.statusCode());
                        ck.put("expected", "HTTP 409 Conflict");
                        ck.put("passed", pass);
                        ck.put("detail", "HTTP " + replayResp.statusCode() + (pass ? " Conflict (deduplicated)" : " unexpected"));
                        ck.put("timestamp", Instant.now().toString());
                        publishEvent(session, "check_result", ck);
                        publishEvent(session, "log", taggedLog(pass ? "OK" : "ERROR", orderId,
                                "Security check: replayed webhook event returned HTTP " + replayResp.statusCode()));
                    }

                    if (session.userStopped.get()) {
                        return;
                    }

                    HttpResponse<String> accResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                            "{\"status\":\"ACCEPTED\"}", Map.of("Authorization", "Bearer " + rest.token()));
                    if (accResp.statusCode() == 200) {
                        emitOrderUpdate(session, orderId, "ACCEPTED", "ACCEPTED", "NOT_READY",
                                null, null, null, null, "Restaurant #" + rest.id() + " started preparing",
                                "Restaurant #" + rest.id());
                        publishEvent(session, "log", taggedLog("ACCEPTED", orderId,
                                "Order #" + orderId + " accepted by Restaurant #" + rest.id() + " (preparing food)"));
                    }

                    // Realistic scenario: restaurant cancels in ACCEPTED (~8% when ordersCount >= 6)
                    if (simulateCancellations && ordersCount >= 6 && idx % 13 == 6) {
                        HttpResponse<String> cancelResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                "{\"status\":\"CANCELLED\",\"reason\":\"Restaurant out of stock\"}",
                                Map.of("Authorization", "Bearer " + rest.token()));
                        if (cancelResp.statusCode() == 200) {
                            cancelled.incrementAndGet();
                            emitOrderUpdate(session, orderId, "CANCELLED", "CANCELLED", "CLOSED",
                                    null, null, null, null, "Cancelled by Restaurant #" + rest.id() + " (out of stock)",
                                    "Restaurant #" + rest.id());
                            publishEvent(session, "log", taggedLog("CANCELLED", orderId,
                                    "Order #" + orderId + " cancelled by Restaurant #" + rest.id() + " (out of stock)"));
                            if (simulateAiSupport && cancelledAiAsked.compareAndSet(false, true)) {
                                askAiSupport(session, baseUrl, orderId, cust.token(), "CANCELLED",
                                        "Why was my order cancelled by the restaurant?", null);
                            }
                            return;
                        }
                    }

                    if (session.userStopped.get()) {
                        return;
                    }

                    HttpResponse<String> rdyResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                            "{\"status\":\"READY\"}", Map.of("Authorization", "Bearer " + rest.token()));
                    if (rdyResp.statusCode() == 200) {
                        ready.incrementAndGet();
                        readyTimeMs.put(orderId, System.currentTimeMillis());
                        emitOrderUpdate(session, orderId, "READY", "READY", "WAITING",
                                null, null, null, null, "Food ready at Restaurant #" + rest.id() + " — searching nearby rider",
                                "Restaurant #" + rest.id());
                        publishEvent(session, "log", taggedLog("READY", orderId,
                                "Order #" + orderId + " is ready — queued via Kafka to find nearest rider"));

                        // Remember customer token for post-pickup ETA AI support check on first orders
                        if (simulateAiSupport && (idx == 0 || (ordersCount >= 3 && idx == 1))) {
                            session.orderCustomerTokens.put(orderId, cust.token());
                        }

                        // Live AI Support tool-calling check #1: right at READY (pre-assignment search / delay reason)
                        if (simulateAiSupport && idx == 0) {
                            askAiSupport(session, baseUrl, orderId, cust.token(), "READY",
                                    "Where is my order and why might it be delayed?", null);
                        }
                    } else {
                        errors.incrementAndGet();
                        publishEvent(session, "log", taggedLog("ERROR", orderId,
                                "Order #" + orderId + " failed to mark READY (HTTP " + rdyResp.statusCode() + ")"));
                    }
                } catch (Exception ex) {
                    errors.incrementAndGet();
                    publishEvent(session, "log", logLine("ERROR", "Order flow error: " + ex.getMessage()));
                } finally {
                    ordersDone.countDown();
                }
            });
            long delayBetweenMs = durationSeconds > 0
                    ? Math.max(20L, (durationSeconds * 1000L) / Math.max(1, ordersCount))
                    : 60L;
            if (!session.userStopped.get()) {
                Thread.sleep(delayBetweenMs); // stagger orders across chosen duration (or fast burst when 0s)
            }
        }
        ordersDone.await();
        orderPool.shutdown();

        if (!session.userStopped.get()) {
            if (riders.isEmpty()) {
                publishEvent(session, "log", logLine("INFO",
                        ready.get() + " orders marked READY with 0 riders. Watching for auto-cancel & refund after "
                                + properties.getDispatch().getNoRiderCancelSeconds() + "s..."));
            } else {
                publishEvent(session, "log", logLine("INFO",
                        ready.get() + " orders marked READY. Waiting for all deliveries to finish..."));
            }
        }

        // Wait until all ready orders are delivered (or auto-cancelled when riders=0, or user clicks Stop Demo)
        List<Long> riderIds = riders.stream().map(Actor::id).toList();
        Set<Long> autoRefundedThisRun = ConcurrentHashMap.newKeySet();
        ConcurrentHashMap<Long, Long> lastDemoNoticeMs = new ConcurrentHashMap<>();
        try {
            long estTravelMs = (ordersCount * 10_000L) / Math.max(1, ridersCount);
            long cancelWaitMs = riders.isEmpty() ? (properties.getDispatch().getNoRiderCancelSeconds() * 1000L) + 45_000L : 0L;
            long drainBufferMs = Math.max(Math.max(180_000L, cancelWaitMs), estTravelMs + 120_000L);
            long deadlineMs = System.currentTimeMillis() + (durationSeconds * 1000L) + drainBufferMs;
            long lastDbPollMs = 0L;
            long cancelAfterSec = properties.getDispatch().getNoRiderCancelSeconds();
            double maxRadiusKm = Math.max(properties.getSurge().getMaxRadiusKm(), 10.0);
            while (!session.userStopped.get()
                    && (delivered.get() + autoRefundedThisRun.size()) < ready.get()
                    && System.currentTimeMillis() < deadlineMs) {
                long now = System.currentTimeMillis();
                if (riders.isEmpty() && !thisRunOrders.isEmpty() && now - lastDbPollMs >= 2000L) {
                    lastDbPollMs = now;
                    List<Order> dbOrders = orderRepository.findAllById(thisRunOrders);
                    for (Order o : dbOrders) {
                        if (o.getStatus() == OrderStatus.CANCELLED
                                && NoRiderRefundService.CANCELLATION_REASON.equals(o.getCancellationReason())
                                && autoRefundedThisRun.add(o.getId())) {
                            cancelled.incrementAndGet();
                            emitOrderUpdate(session, o.getId(), "CANCELLED", "CANCELLED", "CLOSED",
                                    null, null, null, null,
                                    "No rider available after " + cancelAfterSec
                                            + "s — auto-cancelled & payment refunded",
                                    "Auto-Refund Sweeper");
                            publishEvent(session, "log", taggedLog("CANCELLED", o.getId(),
                                    "Order #" + o.getId() + " auto-cancelled & refunded (no rider available)"));
                            String aiCustToken = session.orderCustomerTokens.remove(o.getId());
                            if (aiCustToken != null) {
                                askAiSupport(session, baseUrl, o.getId(), aiCustToken, "CANCELLED",
                                        "Why was my order cancelled and has my payment been refunded?", null);
                            }
                        } else if (o.getStatus() == OrderStatus.READY && o.getReadyAt() != null) {
                            long waitSec = Math.max(0L, Duration.between(o.getReadyAt(), Instant.now()).getSeconds());
                            Long prevNotice = lastDemoNoticeMs.get(o.getId());
                            if (waitSec >= 20 && cancelAfterSec > waitSec && (prevNotice == null || now - prevNotice >= 15_000L)) {
                                lastDemoNoticeMs.put(o.getId(), now);
                                long remainingSec = cancelAfterSec - waitSec;
                                String notice = TrackingService.formatSearchingNotice(maxRadiusKm, remainingSec);
                                Map<String, Object> noticeEvt = new LinkedHashMap<>();
                                noticeEvt.put("order_id", o.getId());
                                noticeEvt.put("stage", "READY");
                                noticeEvt.put("status", "READY");
                                noticeEvt.put("dispatch_state", "WAITING");
                                noticeEvt.put("actor_label", "Dispatch Search");
                                noticeEvt.put("notice", notice);
                                noticeEvt.put("search_radius_km", maxRadiusKm);
                                noticeEvt.put("auto_refund_in_seconds", remainingSec);
                                noticeEvt.put("detail", notice);
                                noticeEvt.put("timestamp", Instant.now().toString());
                                publishEvent(session, "order_update", noticeEvt);
                                publishEvent(session, "log", taggedLog("READY", o.getId(),
                                        "Order #" + o.getId() + " — " + notice));
                            }
                        }
                    }
                }
                Thread.sleep(250);
            }
        } finally {
            stopRiders.set(true);
            ridersDone.await();
            // Immediately retire this demo run's riders from Redis GEO so the next demo run
            // never offers new orders to dead worker threads from this run (which would wait 30s to expire).
            if (!riderIds.isEmpty()) {
                riderLocationService.removeRiders(riderIds);
            }
            if (session.userStopped.get()) {
                int cleaned = cleanupStoppedRun(thisRunOrders, riderIds);
                cancelled.addAndGet(cleaned);
            }
        }

        long duplicateAssignments = orderAssignedRiders.values().stream().filter(s -> s.size() > 1).count();
        double avgOfferMs = offerLatenciesMs.stream().mapToLong(Long::longValue).average().orElse(0.0);

        String finishPrefix = session.userStopped.get() ? "Demo stopped & cleaned up: " : "Demo completed: ";
        publishEvent(session, "log", logLine("OK", finishPrefix + delivered.get() + "/" + ready.get()
                + " delivered | cancelled=" + cancelled.get()
                + " | avg offer→accept=" + Math.round(avgOfferMs) + " ms | duplicates=" + duplicateAssignments
                + " | capacity_violations=" + capacityViolations.get()));

        publishEvent(session, "surge_update", surgeEvaluator.evaluateCurrent());
        publishRiderLocations(session, riderLiveStates);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("created", created.get());
        summary.put("paid", paid.get());
        summary.put("ready", ready.get());
        summary.put("accepted", accepted.get());
        summary.put("delivered", delivered.get());
        summary.put("cancelled", cancelled.get());
        summary.put("errors", errors.get());
        summary.put("avg_offer_ms", Math.round(avgOfferMs));
        summary.put("duplicate_assignments", duplicateAssignments);
        summary.put("capacity_violations", capacityViolations.get());
        summary.put("stopped", session.userStopped.get());
        publishEvent(session, "demo_completed", summary);
    }

    private int cleanupStoppedRun(Set<Long> orderIds, List<Long> riderIds) {
        try {
            Instant now = Instant.now();
            Integer cleaned = transactionTemplate.execute(status -> {
                int cancelledOrders = 0;
                if (orderIds != null && !orderIds.isEmpty()) {
                    offerRepository.cancelPendingOffersForOrders(orderIds, now);
                    cancelledOrders = orderRepository.cancelUnfinishedDemoOrders(orderIds, now);
                }
                if (riderIds != null && !riderIds.isEmpty()) {
                    riderRepository.resetCapacities(riderIds);
                }
                return cancelledOrders;
            });
            return cleaned == null ? 0 : cleaned;
        } catch (Exception ex) {
            log.warn("Failed to clean up stopped demo run: {}", ex.getMessage());
            return 0;
        }
    }

    private void runRiderWorker(DemoSession session,
                                String baseUrl,
                                Actor rider,
                                int riderIndex,
                                int capacity,
                                long pollSleepMs,
                                AtomicBoolean stop,
                                AtomicInteger accepted,
                                AtomicInteger delivered,
                                AtomicInteger errors,
                                AtomicInteger capacityViolations,
                                List<Long> offerLatenciesMs,
                                ConcurrentHashMap<Long, Long> readyTimeMs,
                                ConcurrentHashMap<Long, double[]> orderPickupTarget,
                                ConcurrentHashMap<Long, double[]> orderDeliveryTarget,
                                ConcurrentHashMap<Long, Set<Long>> orderAssignedRiders,
                                ConcurrentHashMap<Long, AtomicInteger> riderActiveCount,
                                ConcurrentHashMap<Long, RiderLiveState> riderLiveStates,
                                Set<Long> thisRunOrders,
                                Set<Long> deliveredThisRun) {
        // EvalActorService already seeded every rider in Redis GEO at t=0; stagger 5s pings & initial offer polls
        // across the window so 100 riders don't fire a thundering-herd spike of 200 requests simultaneously.
        long lastPingMs = System.currentTimeMillis() - ((riderIndex % 5) * 1000L);
        try {
            long startJitterMs = Math.min(4000L, riderIndex * 40L);
            if (startJitterMs > 0L) {
                Thread.sleep(startJitterMs);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return;
        }
        // Spread riders across a ~3.4 km diameter matching the restaurant sectors (safely within 2 km initial dispatch radius)
        double[] startPos = initialRiderCoords(riderIndex);
        double currLat = startPos[0];
        double currLng = startPos[1];
        RiderLiveState liveState = riderLiveStates.get(rider.id());
        while (!stop.get()) {
            try {
                long now = System.currentTimeMillis();
                if (now - lastPingMs >= 5000L) {
                    if (sendLocation(baseUrl, rider, currLat, currLng, session)) {
                        lastPingMs = now;
                        if (liveState != null) {
                            liveState.lat = currLat;
                            liveState.lng = currLng;
                        }
                    }
                }

                HttpResponse<String> offersResp = sendJson("GET", baseUrl + "/api/riders/" + rider.id() + "/offers",
                        null, Map.of("Authorization", "Bearer " + rider.token()));
                if (offersResp.statusCode() == 200) {
                    JsonNode offers = objectMapper.readTree(offersResp.body()).get("offers");
                    if (offers != null && offers.isArray()) {
                        for (JsonNode off : offers) {
                            if (stop.get()) {
                                return;
                            }
                            long offerId = off.get("offer_id").asLong();
                            long orderId = off.get("order_id").asLong();
                            // Ignore stray offers belonging to orders created outside this demo run
                            if (!thisRunOrders.contains(orderId)) {
                                continue;
                            }
                            emitOrderUpdate(session, orderId, "OFFERED", "READY", "OFFERED",
                                    rider.id(), null, null, null, "Offered to Rider #" + rider.id(),
                                    "Dispatch -> Rider #" + rider.id());
                            publishEvent(session, "log", taggedLog("OFFERED", orderId,
                                    "Order #" + orderId + " offered to Delivery Partner #" + rider.id()));

                            HttpResponse<String> acceptResp = sendJson("POST",
                                    baseUrl + "/api/riders/" + rider.id() + "/offers/" + offerId + "/accept",
                                    "", Map.of("Authorization", "Bearer " + rider.token()));
                            if (acceptResp.statusCode() != 200) {
                                errors.incrementAndGet();
                                continue;
                            }
                            accepted.incrementAndGet();
                            orderAssignedRiders.computeIfAbsent(orderId, k -> ConcurrentHashMap.newKeySet()).add(rider.id());
                            int load = riderActiveCount.get(rider.id()).incrementAndGet();
                            if (liveState != null) {
                                liveState.activeOrders = load;
                                liveState.currentOrderId = orderId;
                            }
                            if (load > capacity) {
                                capacityViolations.incrementAndGet();
                            }
                            Long readyAt = readyTimeMs.get(orderId);
                            if (readyAt != null) {
                                offerLatenciesMs.add(System.currentTimeMillis() - readyAt);
                            }
                            emitOrderUpdate(session, orderId, "ASSIGNED", "READY", "ASSIGNED",
                                    rider.id(), null, null, null, "Assigned to Rider #" + rider.id() + " (load " + load + "/" + capacity + ")",
                                    "Rider #" + rider.id());
                            publishEvent(session, "log", taggedLog("ASSIGNED", orderId,
                                    "Order #" + orderId + " assigned to Rider #" + rider.id() + " (carrying " + load + "/" + capacity + ")"));

                            double[] pickup = orderPickupTarget.getOrDefault(orderId, new double[]{BASE_LAT, BASE_LNG});
                            double[] drop = orderDeliveryTarget.getOrDefault(orderId, new double[]{BASE_LAT + 0.02, BASE_LNG + 0.02});

                            // Leg 1: move step-by-step from current position -> restaurant (pickup)
                            int toPickupSteps = 2;
                            double startLat = currLat;
                            double startLng = currLng;
                            for (int step = 1; step <= toPickupSteps; step++) {
                                if (stop.get()) {
                                    return;
                                }
                                double frac = (double) step / toPickupSteps;
                                currLat = round6(startLat + (pickup[0] - startLat) * frac);
                                currLng = round6(startLng + (pickup[1] - startLng) * frac);
                                sendLocation(baseUrl, rider, currLat, currLng, session);
                                if (liveState != null) {
                                    liveState.lat = currLat;
                                    liveState.lng = currLng;
                                }
                                double legKm = GeoMath.haversineKm(currLat, currLng, pickup[0], pickup[1])
                                        + GeoMath.haversineKm(pickup[0], pickup[1], drop[0], drop[1]);
                                long etaPre = GeoMath.estimateEtaSeconds(legKm,
                                        properties.getTracking().getRoadDistanceFactor(),
                                        properties.getTracking().getAvgSpeedKmh());
                                emitOrderUpdate(session, orderId, "ASSIGNED", "READY", "ASSIGNED",
                                        rider.id(), currLat, currLng, etaPre,
                                        "Rider #" + rider.id() + " heading to restaurant (ETA " + etaPre + "s)",
                                        "Rider #" + rider.id());
                                Thread.sleep(1100);
                            }

                            HttpResponse<String> pickResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                    "{\"status\":\"PICKED_UP\"}", Map.of("Authorization", "Bearer " + rider.token()));
                            if (pickResp.statusCode() == 200) {
                                long etaStart = GeoMath.estimateEtaSeconds(
                                        GeoMath.haversineKm(pickup[0], pickup[1], drop[0], drop[1]),
                                        properties.getTracking().getRoadDistanceFactor(),
                                        properties.getTracking().getAvgSpeedKmh());
                                emitOrderUpdate(session, orderId, "PICKED_UP", "PICKED_UP", "ASSIGNED",
                                        rider.id(), round6(pickup[0]), round6(pickup[1]), etaStart,
                                        "Rider #" + rider.id() + " picked up food — heading to customer",
                                        "Rider #" + rider.id());
                                publishEvent(session, "log", taggedLog("PICKED_UP", orderId,
                                        "Order #" + orderId + " picked up by Rider #" + rider.id() + " (ETA " + etaStart + "s)"));

                                // Live AI Support check #2: right after PICKED_UP so real Rider # & live Haversine ETA are included!
                                String aiCustToken = session.orderCustomerTokens.remove(orderId);
                                if (aiCustToken != null) {
                                    askAiSupport(session, baseUrl, orderId, aiCustToken, "PICKED_UP",
                                            "Where is my order now and what is the estimated ETA?", etaStart);
                                }

                                // Leg 2: move smoothly from restaurant -> customer in 4 GPS pings (~4.8s)
                                int toDropSteps = 4;
                                for (int step = 1; step <= toDropSteps; step++) {
                                    Thread.sleep(1200);
                                    double frac = (double) step / toDropSteps;
                                    currLat = round6(pickup[0] + (drop[0] - pickup[0]) * frac);
                                    currLng = round6(pickup[1] + (drop[1] - pickup[1]) * frac);
                                    sendLocation(baseUrl, rider, currLat, currLng, session);
                                    if (liveState != null) {
                                        liveState.lat = currLat;
                                        liveState.lng = currLng;
                                    }
                                    if (step < toDropSteps) {
                                        double remKm = GeoMath.haversineKm(currLat, currLng, drop[0], drop[1]);
                                        long etaRem = GeoMath.estimateEtaSeconds(remKm,
                                                properties.getTracking().getRoadDistanceFactor(),
                                                properties.getTracking().getAvgSpeedKmh());
                                        emitOrderUpdate(session, orderId, "IN_TRANSIT", "PICKED_UP", "ASSIGNED",
                                                rider.id(), currLat, currLng, etaRem,
                                                "Rider #" + rider.id() + " moving closer (" + Math.round(frac * 100) + "%, ETA " + etaRem + "s)",
                                                "Rider #" + rider.id());
                                    }
                                }

                                HttpResponse<String> delResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                        "{\"status\":\"DELIVERED\"}", Map.of("Authorization", "Bearer " + rider.token()));
                                if (delResp.statusCode() == 200) {
                                    if (deliveredThisRun.add(orderId)) {
                                        delivered.incrementAndGet();
                                    }
                                    int remainingLoad = Math.max(0, riderActiveCount.get(rider.id()).decrementAndGet());
                                    if (liveState != null) {
                                        liveState.activeOrders = remainingLoad;
                                        liveState.currentOrderId = remainingLoad == 0 ? null : liveState.currentOrderId;
                                    }
                                    emitOrderUpdate(session, orderId, "DELIVERED", "DELIVERED", "CLOSED",
                                            rider.id(), round6(drop[0]), round6(drop[1]), 0L,
                                            "Delivered by Rider #" + rider.id() + " — slot freed",
                                            "Rider #" + rider.id());
                                    publishEvent(session, "log", taggedLog("DELIVERED", orderId,
                                            "Order #" + orderId + " delivered by Rider #" + rider.id() + " ✓"));
                                } else {
                                    errors.incrementAndGet();
                                }
                            } else {
                                errors.incrementAndGet();
                            }
                        }
                    }
                }
                Thread.sleep(pollSleepMs); // scales gently with rider count so cloud DB/0.1 CPU stays responsive
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception ignored) {
            }
        }
    }

    private boolean sendLocation(String baseUrl, Actor rider, double lat, double lng, DemoSession session) {
        try {
            String body = objectMapper.writeValueAsString(Map.of("lat", round6(lat), "lng", round6(lng)));
            HttpResponse<String> resp = sendJson("POST", baseUrl + "/api/riders/" + rider.id() + "/location", body,
                    Map.of("Authorization", "Bearer " + rider.token()));
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                return true;
            }
            publishEvent(session, "log", logLine("WARN",
                    "Rider #" + rider.id() + " location ping returned HTTP " + resp.statusCode()));
            return false;
        } catch (Exception ex) {
            publishEvent(session, "log", logLine("WARN",
                    "Rider #" + rider.id() + " location ping failed: " + ex.getMessage()));
            return false;
        }
    }

    private void emitOrderUpdate(DemoSession session, Long orderId, String stage, String status,
                                 String dispatchState, Long riderId, Double lat, Double lng,
                                 Long etaSeconds, String detail, String actorLabel) {
        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("order_id", orderId);
        evt.put("stage", stage);
        evt.put("status", status);
        evt.put("dispatch_state", dispatchState);
        if (actorLabel != null) evt.put("actor_label", actorLabel);
        if (riderId != null) evt.put("rider_id", riderId);
        if (lat != null) evt.put("lat", lat);
        if (lng != null) evt.put("lng", lng);
        if (etaSeconds != null) evt.put("eta_seconds", etaSeconds);
        evt.put("detail", detail);
        evt.put("timestamp", Instant.now().toString());
        publishEvent(session, "order_update", evt);
    }

    private double[] initialRiderCoords(int riderIndex) {
        double rAngle = riderIndex * 2.399963229728653 + 0.7;
        double rDist = Math.min(0.015, 0.004 * Math.sqrt(riderIndex + 1.0));
        return new double[]{
                round6(BASE_LAT + rDist * Math.sin(rAngle)),
                round6(BASE_LNG + rDist * Math.cos(rAngle))
        };
    }

    private void publishRiderLocations(DemoSession session, ConcurrentHashMap<Long, RiderLiveState> riderLiveStates) {
        List<Map<String, Object>> snapshot = new ArrayList<>(riderLiveStates.size());
        for (RiderLiveState rs : riderLiveStates.values()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("rider_id", rs.riderId);
            item.put("lat", rs.lat);
            item.put("lng", rs.lng);
            item.put("active", rs.activeOrders);
            item.put("capacity", rs.capacity);
            item.put("idle", rs.activeOrders == 0);
            if (rs.currentOrderId != null) {
                item.put("order_id", rs.currentOrderId);
            }
            snapshot.add(item);
        }
        publishEvent(session, "rider_locations", Map.of(
                "riders", snapshot,
                "timestamp", Instant.now().toString()
        ));
    }

    private void askAiSupport(DemoSession session, String baseUrl, long orderId, String custToken,
                              String stageLabel, String question, Long knownEtaSeconds) {
        try {
            String askBody = objectMapper.writeValueAsString(Map.of(
                    "order_id", orderId,
                    "question", question
            ));
            HttpResponse<String> aiResp = sendJson("POST", baseUrl + "/api/support/ask",
                    askBody, Map.of("Authorization", "Bearer " + custToken));
            if (aiResp.statusCode() == 200) {
                JsonNode aiJson = objectMapper.readTree(aiResp.body());
                Map<String, Object> payload = new LinkedHashMap<>();
                payload.put("order_id", orderId);
                payload.put("stage", stageLabel);
                payload.put("question", question);
                payload.put("source", aiJson.path("source").asString("UNKNOWN"));
                payload.put("delay_reason", aiJson.path("delayReason").asString("UNKNOWN"));
                payload.put("tools_used", objectMapper.treeToValue(aiJson.path("tools_used"), List.class));
                payload.put("answer", aiJson.path("answer").asString(""));
                if (knownEtaSeconds != null) {
                    payload.put("eta_seconds", knownEtaSeconds);
                }
                payload.put("timestamp", Instant.now().toString());
                publishEvent(session, "ai_support_result", payload);
                publishEvent(session, "log", taggedLog("OK", orderId,
                        "AI Support (" + aiJson.path("source").asString() + ") answered for Order #" + orderId + " [" + stageLabel + "]"));
            }
        } catch (Exception aiEx) {
            publishEvent(session, "log", taggedLog("INFO", orderId,
                    "AI Support check skipped: " + aiEx.getMessage()));
        }
    }

    private void attachSubscriber(DemoSession session, SseEmitter emitter) {
        emitter.onCompletion(() -> session.subscribers.remove(emitter));
        emitter.onTimeout(() -> {
            session.subscribers.remove(emitter);
            emitter.complete();
        });
        emitter.onError(ex -> session.subscribers.remove(emitter));

        List<BufferedEvent> replay;
        boolean stillRunning;
        synchronized (session.lock) {
            replay = session.buildReplaySnapshot(objectMapper);
            stillRunning = session.running.get();
            if (stillRunning) {
                session.subscribers.add(emitter);
            }
        }
        for (BufferedEvent evt : replay) {
            if (!sendSerialized(emitter, evt.name(), evt.json())) {
                session.subscribers.remove(emitter);
                return;
            }
        }
        if (!stillRunning) {
            try {
                emitter.complete();
            } catch (Exception ignored) {
            }
        }
    }

    private void publishEvent(DemoSession session, String name, Object payload) {
        String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (Exception ex) {
            return;
        }
        synchronized (session.lock) {
            session.record(name, payload, json);
        }
        for (SseEmitter sub : session.subscribers) {
            if (!sendSerialized(sub, name, json)) {
                session.subscribers.remove(sub);
            }
        }
    }

    private void completeSubscribers(DemoSession session) {
        List<SseEmitter> subs = new ArrayList<>(session.subscribers);
        session.subscribers.clear();
        for (SseEmitter sub : subs) {
            try {
                sub.complete();
            } catch (Exception ignored) {
            }
        }
    }

    private void sendOne(SseEmitter emitter, String name, Object payload) {
        try {
            sendSerialized(emitter, name, objectMapper.writeValueAsString(payload));
        } catch (Exception ignored) {
        }
    }

    private boolean sendSerialized(SseEmitter emitter, String name, String json) {
        synchronized (emitter) {
            try {
                emitter.send(SseEmitter.event().name(name).data(json));
                return true;
            } catch (Exception ex) {
                return false;
            }
        }
    }

    private Map<String, Object> logLine(String level, String message) {
        return Map.of("level", level, "message", message, "timestamp", Instant.now().toString());
    }

    private Map<String, Object> taggedLog(String stage, Long orderId, String message) {
        return Map.of("level", stage, "order_id", orderId, "message", message, "timestamp", Instant.now().toString());
    }

    private List<Actor> parseActors(JsonNode arr) {
        List<Actor> list = new ArrayList<>();
        if (arr != null && arr.isArray()) {
            for (JsonNode n : arr) {
                list.add(new Actor(n.get("id").asLong(), n.get("token").asString()));
            }
        }
        return list;
    }

    private HttpResponse<String> sendJson(String method, String url, String body, Map<String, String> headers) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(30));
        headers.forEach(b::header);
        if (body != null && ("POST".equals(method) || "PUT".equals(method))) {
            b.header("Content-Type", "application/json");
            b.method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> sendRaw(String method, String url, byte[] body, Map<String, String> headers) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(30));
        headers.forEach(b::header);
        b.method(method, HttpRequest.BodyPublishers.ofByteArray(body));
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private double round6(double v) {
        return Math.round(v * 1_000_000.0) / 1_000_000.0;
    }

    public record DemoStatus(boolean running, boolean hasHistory, String runId, int ordersCount) {
    }

    private record BufferedEvent(String name, String json) {
    }

    private static final class RiderLiveState {
        final long riderId;
        final int capacity;
        volatile double lat;
        volatile double lng;
        volatile int activeOrders;
        volatile Long currentOrderId;

        RiderLiveState(long riderId, double lat, double lng, int capacity) {
            this.riderId = riderId;
            this.lat = lat;
            this.lng = lng;
            this.capacity = capacity;
        }
    }

    private static final class DemoSession {
        final String runId;
        final int ordersCount;
        final long sseTimeoutMs;
        final Object lock = new Object();
        final AtomicBoolean running = new AtomicBoolean(true);
        final AtomicBoolean stopThreads = new AtomicBoolean(false);
        final AtomicBoolean userStopped = new AtomicBoolean(false);
        final CopyOnWriteArrayList<SseEmitter> subscribers = new CopyOnWriteArrayList<>();
        final ConcurrentHashMap<Long, String> orderCustomerTokens = new ConcurrentHashMap<>();

        String startedJson;
        String actorsJson;
        String lastSurgeJson;
        String lastRiderLocationsJson;
        String summaryJson;
        final List<String> checkHistory = new ArrayList<>();
        final List<String> aiSupportHistory = new ArrayList<>();
        final Map<Long, Map<String, Object>> orderSnapshots = new LinkedHashMap<>();
        final Map<Long, List<Map<String, Object>>> orderHistories = new LinkedHashMap<>();
        final Deque<BufferedEvent> logBuffer = new ArrayDeque<>(MAX_BUFFERED_LOGS);

        DemoSession(String runId, int ordersCount, long sseTimeoutMs) {
            this.runId = runId;
            this.ordersCount = ordersCount;
            this.sseTimeoutMs = sseTimeoutMs;
        }

        @SuppressWarnings("unchecked")
        void record(String name, Object payload, String json) {
            switch (name) {
                case "demo_started" -> startedJson = json;
                case "actors_created" -> actorsJson = json;
                case "surge_update" -> lastSurgeJson = json;
                case "rider_locations" -> lastRiderLocationsJson = json;
                case "demo_completed" -> summaryJson = json;
                case "ai_support_result" -> {
                    if (aiSupportHistory.size() >= MAX_BUFFERED_AI_HISTORY) {
                        aiSupportHistory.remove(0);
                    }
                    aiSupportHistory.add(json);
                }
                case "check_result" -> {
                    if (checkHistory.size() >= MAX_BUFFERED_CHECK_HISTORY) {
                        checkHistory.remove(0);
                    }
                    checkHistory.add(json);
                }
                case "order_update" -> {
                    if (payload instanceof Map<?, ?> raw && raw.get("order_id") instanceof Number oidNum) {
                        long oid = oidNum.longValue();
                        Map<String, Object> merged = orderSnapshots.computeIfAbsent(oid, k -> new LinkedHashMap<>());
                        merged.putAll((Map<String, Object>) raw);

                        List<Map<String, Object>> hist = orderHistories.computeIfAbsent(oid, k -> new ArrayList<>());
                        String stage = String.valueOf(raw.get("stage"));
                        Map<String, Object> lastStep = hist.isEmpty() ? null : hist.get(hist.size() - 1);
                        // Avoid flooding duplicate IN_TRANSIT or repeated READY waiting notices while keeping the latest update
                        if (lastStep != null && "IN_TRANSIT".equals(stage) && "IN_TRANSIT".equals(lastStep.get("stage"))) {
                            hist.set(hist.size() - 1, compactHistoryStep(raw));
                        } else if (lastStep != null && "READY".equals(stage) && "READY".equals(lastStep.get("stage"))
                                && raw.get("notice") != null && lastStep.get("notice") != null) {
                            hist.set(hist.size() - 1, compactHistoryStep(raw));
                        } else if (hist.size() < MAX_HISTORY_PER_ORDER) {
                            hist.add(compactHistoryStep(raw));
                        }

                        if (orderSnapshots.size() > MAX_BUFFERED_ORDERS) {
                            Long eldest = orderSnapshots.keySet().iterator().next();
                            orderSnapshots.remove(eldest);
                            orderHistories.remove(eldest);
                        }
                    }
                }
                case "log" -> {
                    if (logBuffer.size() >= MAX_BUFFERED_LOGS) {
                        logBuffer.removeFirst();
                    }
                    logBuffer.addLast(new BufferedEvent(name, json));
                }
                default -> {
                }
            }
        }

        private Map<String, Object> compactHistoryStep(Map<?, ?> raw) {
            Map<String, Object> step = new LinkedHashMap<>();
            if (raw.get("stage") != null) step.put("stage", raw.get("stage"));
            if (raw.get("status") != null) step.put("status", raw.get("status"));
            if (raw.get("actor_label") != null) step.put("actor_label", raw.get("actor_label"));
            if (raw.get("rider_id") != null) step.put("rider_id", raw.get("rider_id"));
            if (raw.get("lat") != null) step.put("lat", raw.get("lat"));
            if (raw.get("lng") != null) step.put("lng", raw.get("lng"));
            if (raw.get("eta_seconds") != null) step.put("eta_seconds", raw.get("eta_seconds"));
            if (raw.get("notice") != null) step.put("notice", raw.get("notice"));
            if (raw.get("search_radius_km") != null) step.put("search_radius_km", raw.get("search_radius_km"));
            if (raw.get("auto_refund_in_seconds") != null) step.put("auto_refund_in_seconds", raw.get("auto_refund_in_seconds"));
            if (raw.get("detail") != null) step.put("detail", raw.get("detail"));
            if (raw.get("timestamp") != null) step.put("timestamp", raw.get("timestamp"));
            return step;
        }

        List<BufferedEvent> buildReplaySnapshot(ObjectMapper mapper) {
            List<BufferedEvent> out = new ArrayList<>();
            if (startedJson != null) out.add(new BufferedEvent("demo_started", startedJson));
            if (actorsJson != null) out.add(new BufferedEvent("actors_created", actorsJson));
            if (lastSurgeJson != null) out.add(new BufferedEvent("surge_update", lastSurgeJson));
            if (lastRiderLocationsJson != null) out.add(new BufferedEvent("rider_locations", lastRiderLocationsJson));
            for (String cj : checkHistory) out.add(new BufferedEvent("check_result", cj));
            for (String aj : aiSupportHistory) out.add(new BufferedEvent("ai_support_result", aj));
            for (Map.Entry<Long, Map<String, Object>> entry : orderSnapshots.entrySet()) {
                try {
                    Map<String, Object> enriched = new LinkedHashMap<>(entry.getValue());
                    List<Map<String, Object>> hist = orderHistories.get(entry.getKey());
                    if (hist != null) enriched.put("history", hist);
                    out.add(new BufferedEvent("order_update", mapper.writeValueAsString(enriched)));
                } catch (Exception ignored) {
                }
            }
            out.addAll(logBuffer);
            if (summaryJson != null) out.add(new BufferedEvent("demo_completed", summaryJson));
            return out;
        }
    }

    private record Actor(Long id, String token) {
    }
}
