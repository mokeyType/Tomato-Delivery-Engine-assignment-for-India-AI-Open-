package org.example.tomato.demo;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.util.GeoMath;
import org.example.tomato.dispatch.SurgeEvaluator;
import org.example.tomato.payment.PaymentWebhookVerifier;
import org.example.tomato.rider.RiderLocationService;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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

    private final TomatoProperties properties;
    private final ObjectMapper objectMapper;
    private final Environment environment;
    private final SurgeEvaluator surgeEvaluator;
    private final RiderLocationService riderLocationService;
    private final Semaphore concurrencyGate = new Semaphore(2);
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public SseEmitter startDemoStream(int requestedOrders,
                                      int requestedRiders,
                                      int requestedRestaurants,
                                      int requestedCapacity,
                                      int requestedDurationSeconds,
                                      boolean simulateCancellations,
                                      boolean simulateSecurityChecks,
                                      boolean simulateAiSupport) {
        int ordersCount = Math.max(1, requestedOrders);
        int ridersCount = Math.max(1, requestedRiders);
        int capacity = Math.max(1, requestedCapacity);
        int restaurantsCount = requestedRestaurants > 0
                ? Math.max(1, requestedRestaurants)
                : Math.max(1, (ordersCount + 2) / 3);
        int durationSeconds = Math.max(0, requestedDurationSeconds);
        int customersCount = ordersCount;

        long sseTimeoutMs = Math.max(600_000L, (durationSeconds * 1000L) + 300_000L);
        SseEmitter emitter = new SseEmitter(sseTimeoutMs);
        Object emitterLock = new Object();
        if (!concurrencyGate.tryAcquire()) {
            sendEvent(emitter, emitterLock, "error", Map.of(
                    "message", "Another demo run is already in progress. Please wait a few seconds and retry."));
            emitter.complete();
            return emitter;
        }

        String port = environment.getProperty("local.server.port", environment.getProperty("server.port", "8080"));
        String baseUrl = "http://127.0.0.1:" + port;

        executor.submit(() -> {
            try {
                runDemoFlow(emitter, emitterLock, baseUrl, ordersCount, ridersCount, restaurantsCount,
                        customersCount, capacity, durationSeconds,
                        simulateCancellations, simulateSecurityChecks, simulateAiSupport);
            } catch (Exception ex) {
                log.warn("Live demo error: {}", ex.getMessage());
                sendEvent(emitter, emitterLock, "log", logLine("ERROR", "Demo stopped: " + ex.getMessage()));
            } finally {
                concurrencyGate.release();
                try {
                    emitter.complete();
                } catch (Exception ignored) {
                }
            }
        });
        return emitter;
    }

    private void runDemoFlow(SseEmitter emitter,
                             Object emitterLock,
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
        sendEvent(emitter, emitterLock, "demo_started", Map.of(
                "orders", ordersCount,
                "riders", ridersCount,
                "restaurants", restaurantsCount,
                "capacity", capacity,
                "duration_seconds", durationSeconds,
                "timestamp", Instant.now().toString()
        ));
        sendEvent(emitter, emitterLock, "log", logLine("INFO", "Calling POST /api/eval/actors to provision "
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

        sendEvent(emitter, emitterLock, "actors_created", Map.of(
                "riders", riders.size(),
                "restaurants", restaurants.size(),
                "customers", customers.size()
        ));
        sendEvent(emitter, emitterLock, "log", logLine("OK",
                "Actors created & riders seeded into Redis GEO. Starting concurrent rider workers..."));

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
        ConcurrentHashMap<Long, AtomicInteger> riderActiveCount = new ConcurrentHashMap<>();
        for (Actor r : riders) {
            riderActiveCount.put(r.id(), new AtomicInteger(0));
        }

        // Start background Surge monitor streaming real demand/supply every 1s
        AtomicBoolean stopRiders = new AtomicBoolean(false);
        executor.submit(() -> {
            while (!stopRiders.get()) {
                try {
                    sendEvent(emitter, emitterLock, "surge_update", surgeEvaluator.evaluateCurrent());
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception ignored) {
                }
            }
        });

        // Start rider workers in PARALLEL so orders get offered, accepted, and delivered concurrently
        CountDownLatch ridersDone = new CountDownLatch(riders.size());
        for (int ri = 0; ri < riders.size(); ri++) {
            final int riderIndex = ri;
            final Actor rider = riders.get(ri);
            executor.submit(() -> {
                try {
                    runRiderWorker(emitter, emitterLock, baseUrl, rider, riderIndex, capacity,
                            stopRiders, accepted, delivered, errors, capacityViolations,
                            offerLatenciesMs, readyTimeMs, orderPickupTarget, orderDeliveryTarget,
                            orderAssignedRiders, riderActiveCount, thisRunOrders, deliveredThisRun);
                } finally {
                    ridersDone.countDown();
                }
            });
        }

        // Place orders, pay via signed HMAC webhook, accept, mark READY concurrently with active riders
        String secret = properties.getPayment().getWebhookSecret();
        ExecutorService orderPool = Executors.newFixedThreadPool(Math.min(8, ordersCount));
        CountDownLatch ordersDone = new CountDownLatch(ordersCount);
        for (int i = 0; i < ordersCount; i++) {
            final int idx = i;
            orderPool.submit(() -> {
                try {
                    Actor cust = customers.get(idx % customers.size());
                    Actor rest = restaurants.get(idx % restaurants.size());
                    // Spread delivery points across a ~1.2 to ~3.2 km city radius so every order has a distinct route & ETA
                    double angle = idx * 2.399963229728653;
                    double distDeg = 0.011 + (0.018 * Math.sqrt((idx + 1.0) / ordersCount));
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
                        sendEvent(emitter, emitterLock, "log", logLine("ERROR",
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
                    placedEvt.put("stage", "PLACED");
                    placedEvt.put("status", "PLACED");
                    placedEvt.put("dispatch_state", "NOT_READY");
                    placedEvt.put("pickup_lat", pickLat);
                    placedEvt.put("pickup_lng", pickLng);
                    placedEvt.put("drop_lat", delLat);
                    placedEvt.put("drop_lng", delLng);
                    placedEvt.put("detail", "Total ₹" + (int) total);
                    placedEvt.put("timestamp", Instant.now().toString());
                    sendEvent(emitter, emitterLock, "order_update", placedEvt);
                    sendEvent(emitter, emitterLock, "log", taggedLog("PLACED", orderId,
                            "Order #" + orderId + " placed (₹" + (int) total + ") — waiting for payment"));

                    // Edge-case check #1: Idempotency retry with identical Idempotency-Key returns same order ID
                    if (simulateSecurityChecks && idx == 0) {
                        HttpResponse<String> dupResp = sendJson("POST", baseUrl + "/api/orders", createBody, Map.of(
                                "Authorization", "Bearer " + cust.token(),
                                "Idempotency-Key", idemKey
                        ));
                        long dupOrderId = (dupResp.statusCode() >= 200 && dupResp.statusCode() < 300)
                                ? objectMapper.readTree(dupResp.body()).get("id").asLong() : -1L;
                        boolean pass = dupOrderId == orderId;
                        sendEvent(emitter, emitterLock, "check_result", Map.of(
                                "name", "idempotency_retry",
                                "label", "Duplicate Order Retry (Idempotency-Key)",
                                "passed", pass,
                                "detail", pass ? "Same Order #" + orderId + " returned (0 duplicates)" : "Unexpected ID: " + dupOrderId
                        ));
                        sendEvent(emitter, emitterLock, "log", taggedLog(pass ? "OK" : "ERROR", orderId,
                                "Idempotency check: retried Order #" + orderId + " -> got #" + dupOrderId));
                    }

                    // Realistic scenario: customer cancels in PLACED (~8% when ordersCount >= 4)
                    if (simulateCancellations && ordersCount >= 4 && idx % 13 == 3) {
                        HttpResponse<String> cancelResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                "{\"status\":\"CANCELLED\",\"reason\":\"Customer changed mind\"}",
                                Map.of("Authorization", "Bearer " + cust.token()));
                        if (cancelResp.statusCode() == 200) {
                            cancelled.incrementAndGet();
                            emitOrderUpdate(emitter, emitterLock, orderId, "CANCELLED", "CANCELLED", "CLOSED",
                                    null, null, null, null, "Cancelled by customer before payment");
                            sendEvent(emitter, emitterLock, "log", taggedLog("CANCELLED", orderId,
                                    "Order #" + orderId + " cancelled by customer (PLACED)"));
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
                        sendEvent(emitter, emitterLock, "check_result", Map.of(
                                "name", "forged_webhook",
                                "label", "Forged Payment Webhook Rejected",
                                "passed", pass,
                                "detail", "HTTP " + forgedResp.statusCode() + (pass ? " Unauthorized (blocked)" : " unexpected")
                        ));
                        sendEvent(emitter, emitterLock, "log", taggedLog(pass ? "OK" : "ERROR", orderId,
                                "Security check: forged HMAC webhook returned HTTP " + forgedResp.statusCode()));
                    }

                    String sig = PaymentWebhookVerifier.signHeader(secret, Instant.now().getEpochSecond(), whRaw);
                    HttpResponse<String> whResp = sendRaw("POST", baseUrl + "/api/payments/webhook", whRaw, Map.of(
                            "Content-Type", "application/json",
                            "X-Signature", sig
                    ));
                    if (whResp.statusCode() != 200) {
                        errors.incrementAndGet();
                        sendEvent(emitter, emitterLock, "log", taggedLog("ERROR", orderId,
                                "Order #" + orderId + " payment webhook failed (HTTP " + whResp.statusCode() + ")"));
                        return;
                    }
                    paid.incrementAndGet();
                    emitOrderUpdate(emitter, emitterLock, orderId, "PAID", "PLACED", "NOT_READY",
                            null, null, null, null, "Payment confirmed (HMAC verified)");
                    sendEvent(emitter, emitterLock, "log", taggedLog("PAID", orderId,
                            "Order #" + orderId + " payment confirmed"));

                    // Edge-case check #3: Replayed webhook event ID MUST be rejected with 409
                    if (simulateSecurityChecks && idx == 0) {
                        HttpResponse<String> replayResp = sendRaw("POST", baseUrl + "/api/payments/webhook", whRaw, Map.of(
                                "Content-Type", "application/json",
                                "X-Signature", sig
                        ));
                        boolean pass = replayResp.statusCode() == 409;
                        sendEvent(emitter, emitterLock, "check_result", Map.of(
                                "name", "replay_webhook",
                                "label", "Replayed Payment Webhook Rejected",
                                "passed", pass,
                                "detail", "HTTP " + replayResp.statusCode() + (pass ? " Conflict (deduplicated)" : " unexpected")
                        ));
                        sendEvent(emitter, emitterLock, "log", taggedLog(pass ? "OK" : "ERROR", orderId,
                                "Security check: replayed webhook event returned HTTP " + replayResp.statusCode()));
                    }

                    HttpResponse<String> accResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                            "{\"status\":\"ACCEPTED\"}", Map.of("Authorization", "Bearer " + rest.token()));
                    if (accResp.statusCode() == 200) {
                        emitOrderUpdate(emitter, emitterLock, orderId, "ACCEPTED", "ACCEPTED", "NOT_READY",
                                null, null, null, null, "Restaurant #" + rest.id() + " started preparing");
                        sendEvent(emitter, emitterLock, "log", taggedLog("ACCEPTED", orderId,
                                "Order #" + orderId + " accepted by Restaurant #" + rest.id() + " (preparing food)"));
                    }

                    // Realistic scenario: restaurant cancels in ACCEPTED (~8% when ordersCount >= 6)
                    if (simulateCancellations && ordersCount >= 6 && idx % 13 == 6) {
                        HttpResponse<String> cancelResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                "{\"status\":\"CANCELLED\",\"reason\":\"Restaurant out of stock\"}",
                                Map.of("Authorization", "Bearer " + rest.token()));
                        if (cancelResp.statusCode() == 200) {
                            cancelled.incrementAndGet();
                            emitOrderUpdate(emitter, emitterLock, orderId, "CANCELLED", "CANCELLED", "CLOSED",
                                    null, null, null, null, "Cancelled by restaurant (out of stock)");
                            sendEvent(emitter, emitterLock, "log", taggedLog("CANCELLED", orderId,
                                    "Order #" + orderId + " cancelled by Restaurant #" + rest.id() + " (out of stock)"));
                            return;
                        }
                    }

                    HttpResponse<String> rdyResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                            "{\"status\":\"READY\"}", Map.of("Authorization", "Bearer " + rest.token()));
                    if (rdyResp.statusCode() == 200) {
                        ready.incrementAndGet();
                        readyTimeMs.put(orderId, System.currentTimeMillis());
                        emitOrderUpdate(emitter, emitterLock, orderId, "READY", "READY", "WAITING",
                                null, null, null, null, "Food ready — searching nearby rider");
                        sendEvent(emitter, emitterLock, "log", taggedLog("READY", orderId,
                                "Order #" + orderId + " is ready — queued via Kafka to find nearest rider"));

                        // Live AI Support tool-calling check on order #1
                        if (simulateAiSupport && idx == 0) {
                            try {
                                String askBody = objectMapper.writeValueAsString(Map.of(
                                        "order_id", orderId,
                                        "question", "Where is my order and why might it be delayed?"
                                ));
                                HttpResponse<String> aiResp = sendJson("POST", baseUrl + "/api/support/ask",
                                        askBody, Map.of("Authorization", "Bearer " + cust.token()));
                                if (aiResp.statusCode() == 200) {
                                    JsonNode aiJson = objectMapper.readTree(aiResp.body());
                                    sendEvent(emitter, emitterLock, "ai_support_result", Map.of(
                                            "order_id", orderId,
                                            "source", aiJson.path("source").asString("UNKNOWN"),
                                            "delay_reason", aiJson.path("delayReason").asString("UNKNOWN"),
                                            "tools_used", objectMapper.treeToValue(aiJson.path("tools_used"), List.class),
                                            "answer", aiJson.path("answer").asString("")
                                    ));
                                    sendEvent(emitter, emitterLock, "log", taggedLog("OK", orderId,
                                            "AI Support (" + aiJson.path("source").asString() + ") answered for Order #" + orderId));
                                }
                            } catch (Exception aiEx) {
                                sendEvent(emitter, emitterLock, "log", taggedLog("INFO", orderId,
                                        "AI Support check skipped: " + aiEx.getMessage()));
                            }
                        }
                    } else {
                        errors.incrementAndGet();
                        sendEvent(emitter, emitterLock, "log", taggedLog("ERROR", orderId,
                                "Order #" + orderId + " failed to mark READY (HTTP " + rdyResp.statusCode() + ")"));
                    }
                } catch (Exception ex) {
                    errors.incrementAndGet();
                    sendEvent(emitter, emitterLock, "log", logLine("ERROR", "Order flow error: " + ex.getMessage()));
                } finally {
                    ordersDone.countDown();
                }
            });
            long delayBetweenMs = durationSeconds > 0
                    ? Math.max(20L, (durationSeconds * 1000L) / Math.max(1, ordersCount))
                    : 60L;
            Thread.sleep(delayBetweenMs); // stagger orders across chosen duration (or fast burst when 0s)
        }
        ordersDone.await();
        orderPool.shutdown();

        sendEvent(emitter, emitterLock, "log", logLine("INFO",
                ready.get() + " orders marked READY. Waiting for all deliveries to finish..."));

        // Wait until all ready orders are delivered (accounts for realistic multi-step travel time)
        try {
            long estTravelMs = (ordersCount * 8_000L) / Math.max(1, ridersCount);
            long drainBufferMs = Math.max(120_000L, estTravelMs + 90_000L);
            long deadlineMs = System.currentTimeMillis() + (durationSeconds * 1000L) + drainBufferMs;
            while (delivered.get() < ready.get() && System.currentTimeMillis() < deadlineMs) {
                Thread.sleep(250);
            }
        } finally {
            stopRiders.set(true);
            ridersDone.await();
            // Immediately retire this demo run's riders from Redis GEO so the next demo run
            // never offers new orders to dead worker threads from this run (which would wait 30s to expire).
            riderLocationService.removeRiders(riders.stream().map(Actor::id).toList());
        }

        long duplicateAssignments = orderAssignedRiders.values().stream().filter(s -> s.size() > 1).count();
        double avgOfferMs = offerLatenciesMs.stream().mapToLong(Long::longValue).average().orElse(0.0);

        sendEvent(emitter, emitterLock, "log", logLine("OK", "Demo completed: " + delivered.get() + "/" + ready.get()
                + " delivered | cancelled=" + cancelled.get()
                + " | avg offer→accept=" + Math.round(avgOfferMs) + " ms | duplicates=" + duplicateAssignments
                + " | capacity_violations=" + capacityViolations.get()));

        sendEvent(emitter, emitterLock, "surge_update", surgeEvaluator.evaluateCurrent());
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
        sendEvent(emitter, emitterLock, "demo_completed", summary);
    }

    private void runRiderWorker(SseEmitter emitter,
                                Object emitterLock,
                                String baseUrl,
                                Actor rider,
                                int riderIndex,
                                int capacity,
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
                                Set<Long> thisRunOrders,
                                Set<Long> deliveredThisRun) {
        long lastPingMs = 0L;
        double currLat = round6(BASE_LAT + ((riderIndex % 10) * 0.0012) - 0.004);
        double currLng = round6(BASE_LNG + ((riderIndex / 10) * 0.0012) - 0.004);
        while (!stop.get()) {
            try {
                long now = System.currentTimeMillis();
                if (now - lastPingMs >= 5000L) {
                    if (sendLocation(baseUrl, rider, currLat, currLng, emitter, emitterLock)) {
                        lastPingMs = now;
                    }
                }

                HttpResponse<String> offersResp = sendJson("GET", baseUrl + "/api/riders/" + rider.id() + "/offers",
                        null, Map.of("Authorization", "Bearer " + rider.token()));
                if (offersResp.statusCode() == 200) {
                    JsonNode offers = objectMapper.readTree(offersResp.body()).get("offers");
                    if (offers != null && offers.isArray()) {
                        for (JsonNode off : offers) {
                            long offerId = off.get("offer_id").asLong();
                            long orderId = off.get("order_id").asLong();
                            // Ignore stray offers belonging to orders created outside this demo run
                            if (!thisRunOrders.contains(orderId)) {
                                continue;
                            }
                            emitOrderUpdate(emitter, emitterLock, orderId, "OFFERED", "READY", "OFFERED",
                                    rider.id(), null, null, null, "Offered to Rider #" + rider.id());
                            sendEvent(emitter, emitterLock, "log", taggedLog("OFFERED", orderId,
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
                            if (load > capacity) {
                                capacityViolations.incrementAndGet();
                            }
                            Long readyAt = readyTimeMs.get(orderId);
                            if (readyAt != null) {
                                offerLatenciesMs.add(System.currentTimeMillis() - readyAt);
                            }
                            emitOrderUpdate(emitter, emitterLock, orderId, "ASSIGNED", "READY", "ASSIGNED",
                                    rider.id(), null, null, null, "Assigned to Rider #" + rider.id() + " (load " + load + "/" + capacity + ")");
                            sendEvent(emitter, emitterLock, "log", taggedLog("ASSIGNED", orderId,
                                    "Order #" + orderId + " assigned to Rider #" + rider.id() + " (carrying " + load + "/" + capacity + ")"));

                            double[] pickup = orderPickupTarget.getOrDefault(orderId, new double[]{BASE_LAT, BASE_LNG});
                            double[] drop = orderDeliveryTarget.getOrDefault(orderId, new double[]{BASE_LAT + 0.02, BASE_LNG + 0.02});

                            // Leg 1: move step-by-step from current position -> restaurant (pickup)
                            int toPickupSteps = 2;
                            double startLat = currLat;
                            double startLng = currLng;
                            for (int step = 1; step <= toPickupSteps; step++) {
                                double frac = (double) step / toPickupSteps;
                                currLat = round6(startLat + (pickup[0] - startLat) * frac);
                                currLng = round6(startLng + (pickup[1] - startLng) * frac);
                                sendLocation(baseUrl, rider, currLat, currLng, emitter, emitterLock);
                                double legKm = GeoMath.haversineKm(currLat, currLng, pickup[0], pickup[1])
                                        + GeoMath.haversineKm(pickup[0], pickup[1], drop[0], drop[1]);
                                long etaPre = GeoMath.estimateEtaSeconds(legKm,
                                        properties.getTracking().getRoadDistanceFactor(),
                                        properties.getTracking().getAvgSpeedKmh());
                                emitOrderUpdate(emitter, emitterLock, orderId, "ASSIGNED", "READY", "ASSIGNED",
                                        rider.id(), currLat, currLng, etaPre,
                                        "Rider #" + rider.id() + " heading to restaurant (ETA " + etaPre + "s)");
                                Thread.sleep(1100);
                            }

                            HttpResponse<String> pickResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                    "{\"status\":\"PICKED_UP\"}", Map.of("Authorization", "Bearer " + rider.token()));
                            if (pickResp.statusCode() == 200) {
                                long etaStart = GeoMath.estimateEtaSeconds(
                                        GeoMath.haversineKm(pickup[0], pickup[1], drop[0], drop[1]),
                                        properties.getTracking().getRoadDistanceFactor(),
                                        properties.getTracking().getAvgSpeedKmh());
                                emitOrderUpdate(emitter, emitterLock, orderId, "PICKED_UP", "PICKED_UP", "ASSIGNED",
                                        rider.id(), round6(pickup[0]), round6(pickup[1]), etaStart,
                                        "Rider #" + rider.id() + " picked up food — heading to customer");
                                sendEvent(emitter, emitterLock, "log", taggedLog("PICKED_UP", orderId,
                                        "Order #" + orderId + " picked up by Rider #" + rider.id() + " (ETA " + etaStart + "s)"));

                                // Leg 2: move smoothly from restaurant -> customer in 4 GPS pings (~4.8s)
                                int toDropSteps = 4;
                                for (int step = 1; step <= toDropSteps; step++) {
                                    Thread.sleep(1200);
                                    double frac = (double) step / toDropSteps;
                                    currLat = round6(pickup[0] + (drop[0] - pickup[0]) * frac);
                                    currLng = round6(pickup[1] + (drop[1] - pickup[1]) * frac);
                                    sendLocation(baseUrl, rider, currLat, currLng, emitter, emitterLock);
                                    if (step < toDropSteps) {
                                        double remKm = GeoMath.haversineKm(currLat, currLng, drop[0], drop[1]);
                                        long etaRem = GeoMath.estimateEtaSeconds(remKm,
                                                properties.getTracking().getRoadDistanceFactor(),
                                                properties.getTracking().getAvgSpeedKmh());
                                        emitOrderUpdate(emitter, emitterLock, orderId, "IN_TRANSIT", "PICKED_UP", "ASSIGNED",
                                                rider.id(), currLat, currLng, etaRem,
                                                "Rider #" + rider.id() + " moving closer (" + Math.round(frac * 100) + "%, ETA " + etaRem + "s)");
                                    }
                                }

                                HttpResponse<String> delResp = sendJson("POST", baseUrl + "/api/orders/" + orderId + "/status",
                                        "{\"status\":\"DELIVERED\"}", Map.of("Authorization", "Bearer " + rider.token()));
                                if (delResp.statusCode() == 200) {
                                    if (deliveredThisRun.add(orderId)) {
                                        delivered.incrementAndGet();
                                    }
                                    riderActiveCount.get(rider.id()).decrementAndGet();
                                    emitOrderUpdate(emitter, emitterLock, orderId, "DELIVERED", "DELIVERED", "CLOSED",
                                            rider.id(), round6(drop[0]), round6(drop[1]), 0L,
                                            "Delivered by Rider #" + rider.id() + " — slot freed");
                                    sendEvent(emitter, emitterLock, "log", taggedLog("DELIVERED", orderId,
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
                Thread.sleep(500); // 2 polls/sec keeps per-actor rate comfortably under 240 req/min limit
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception ignored) {
            }
        }
    }

    private boolean sendLocation(String baseUrl, Actor rider, double lat, double lng,
                                 SseEmitter emitter, Object emitterLock) {
        try {
            String body = objectMapper.writeValueAsString(Map.of("lat", round6(lat), "lng", round6(lng)));
            HttpResponse<String> resp = sendJson("POST", baseUrl + "/api/riders/" + rider.id() + "/location", body,
                    Map.of("Authorization", "Bearer " + rider.token()));
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                return true;
            }
            sendEvent(emitter, emitterLock, "log", logLine("WARN",
                    "Rider #" + rider.id() + " location ping returned HTTP " + resp.statusCode()));
            return false;
        } catch (Exception ex) {
            sendEvent(emitter, emitterLock, "log", logLine("WARN",
                    "Rider #" + rider.id() + " location ping failed: " + ex.getMessage()));
            return false;
        }
    }

    private void emitOrderUpdate(SseEmitter emitter, Object lock, Long orderId, String stage, String status,
                                 String dispatchState, Long riderId, Double lat, Double lng,
                                 Long etaSeconds, String detail) {
        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("order_id", orderId);
        evt.put("stage", stage);
        evt.put("status", status);
        evt.put("dispatch_state", dispatchState);
        if (riderId != null) evt.put("rider_id", riderId);
        if (lat != null) evt.put("lat", lat);
        if (lng != null) evt.put("lng", lng);
        if (etaSeconds != null) evt.put("eta_seconds", etaSeconds);
        evt.put("detail", detail);
        evt.put("timestamp", Instant.now().toString());
        sendEvent(emitter, lock, "order_update", evt);
    }

    private void sendEvent(SseEmitter emitter, Object lock, String name, Object payload) {
        synchronized (lock) {
            try {
                emitter.send(SseEmitter.event().name(name).data(objectMapper.writeValueAsString(payload)));
            } catch (Exception ignored) {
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
        HttpRequest.Builder b = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(10));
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
        HttpRequest.Builder b = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(10));
        headers.forEach(b::header);
        b.method(method, HttpRequest.BodyPublishers.ofByteArray(body));
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private double round6(double v) {
        return Math.round(v * 1_000_000.0) / 1_000_000.0;
    }

    private record Actor(Long id, String token) {
    }
}
