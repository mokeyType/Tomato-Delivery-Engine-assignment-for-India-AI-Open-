package org.example.tomato.support;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.order.OrderDtos;
import org.example.tomato.tracking.TrackingDtos;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Grounded AI support using OpenAI/Gemini-compatible tool calling.
 * Ownership is ALWAYS enforced inside the Java tools (never delegated to the prompt),
 * and the requested orderId is always pinned so the model cannot query another customer's order.
 * Falls back deterministically to the same verified tool outputs if the LLM is disabled or fails.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SupportService {

    private static final List<String> ALL_TOOLS = List.of("getOrderStatus", "getTrackingSnapshot", "getDelayReason");

    private final SupportTools supportTools;
    private final TomatoProperties properties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    public SupportDtos.SupportAskResponse ask(AuthenticatedUser actor, SupportDtos.SupportAskRequest request) {
        if (request == null || request.orderId() == null) {
            throw ApiException.badRequest("ORDER_ID_REQUIRED", "order_id is required.");
        }
        Long orderId = request.orderId();
        String question = request.question() == null ? "Where is my order?" : request.question().trim();

        // Enforce ownership immediately before any AI provider call
        OrderDtos.OrderResponse verifiedOrder = supportTools.getOrderStatus(actor, orderId);
        Instant now = Instant.now();

        if (isAiConfigured()) {
            try {
                ToolCallResult result = callModelWithTools(actor, orderId, question);
                if (result != null && StringUtils.hasText(result.answer())) {
                    SupportDtos.DelayClassification delay = supportTools.getDelayReason(actor, orderId);
                    List<String> used = result.toolsUsed().isEmpty() ? ALL_TOOLS : result.toolsUsed();
                    return new SupportDtos.SupportAskResponse(
                            orderId, result.answer(), true, result.source(), delay.reason(), used, now);
                }
            } catch (Exception ex) {
                log.warn("AI provider unavailable for order {}, using deterministic grounded fallback: {}",
                        orderId, ex.getMessage());
            }
        }

        // Deterministic grounded fallback using the exact same authorized read-only tools
        TrackingDtos.TrackingEvent tracking = supportTools.getTrackingSnapshot(actor, orderId);
        SupportDtos.DelayClassification delay = supportTools.getDelayReason(actor, orderId);
        String fallback = buildDeterministicAnswer(verifiedOrder, tracking, delay);
        return new SupportDtos.SupportAskResponse(
                orderId, fallback, true, "DETERMINISTIC_FALLBACK", delay.reason(), ALL_TOOLS, now);
    }

    private boolean isAiConfigured() {
        return properties.getAi().isEnabled()
                && StringUtils.hasText(properties.getAi().getApiKey())
                && StringUtils.hasText(properties.getAi().getBaseUrl())
                && StringUtils.hasText(properties.getAi().getModel());
    }

    private ToolCallResult callModelWithTools(AuthenticatedUser actor, Long orderId, String question) throws Exception {
        String systemPrompt = "You are Tomato delivery support. You MUST call the provided read-only tools "
                + "(getOrderStatus, getTrackingSnapshot, getDelayReason) to retrieve live facts for order #" + orderId + ". "
                + "Answer ONLY from tool results. Never invent order status, rider location, ETA, traffic, or delay causes. "
                + "Whenever eta_seconds is present (non-null) in getTrackingSnapshot, ALWAYS include the estimated ETA clearly "
                + "(in minutes and seconds if 60s or more, otherwise in seconds). "
                + "If payment_status is REFUNDED, clearly confirm the payment was refunded. "
                + "During high demand or NO_RIDER_AVAILABLE, orders stay accepted while dispatch widens its search radius; "
                + "if no rider is found within " + properties.getDispatch().getNoRiderCancelSeconds()
                + " seconds, the order is automatically cancelled and refunded. "
                + "If data is unavailable or delay reason is UNKNOWN, say so plainly. "
                + "Write in plain natural sentences without wrapping words, statuses, or sentences in quotation marks (\") or markdown formatting.";

        List<Map<String, Object>> messages = new ArrayList<>();
        messages.add(Map.of("role", "system", "content", systemPrompt));
        messages.add(Map.of("role", "user", "content", "Order ID: " + orderId + "\nCustomer question: " + question));

        List<Map<String, Object>> toolDefs = buildToolDefinitions();
        Set<String> toolsInvoked = new LinkedHashSet<>();

        // Allow up to 2 tool-calling rounds before collecting the grounded final answer
        for (int round = 0; round < 3; round++) {
            Map<String, Object> reqBody = new LinkedHashMap<>();
            reqBody.put("model", properties.getAi().getModel());
            reqBody.put("messages", messages);
            reqBody.put("tools", toolDefs);
            reqBody.put("temperature", 0.0);
            if (round == 0) {
                reqBody.put("tool_choice", "auto");
            }

            JsonNode root = postChatCompletion(reqBody);
            JsonNode msg = root.path("choices").path(0).path("message");
            JsonNode toolCalls = msg.path("tool_calls");

            if (toolCalls.isArray() && !toolCalls.isEmpty()) {
                // Append assistant message containing tool_calls
                Map<String, Object> assistantMsg = new LinkedHashMap<>();
                assistantMsg.put("role", "assistant");
                JsonNode contentNode = msg.path("content");
                String assistantContent = (contentNode.isMissingNode() || contentNode.isNull()) ? "" : contentNode.asString();
                assistantMsg.put("content", assistantContent);
                assistantMsg.put("tool_calls", objectMapper.treeToValue(toolCalls, List.class));
                messages.add(assistantMsg);

                // Execute every requested tool strictly pinned to authenticated actor + requested orderId
                for (JsonNode tc : toolCalls) {
                    String callId = tc.path("id").asString("call_" + toolsInvoked.size());
                    String fnName = tc.path("function").path("name").asString("");
                    String toolResultJson = executeAuthorizedTool(actor, orderId, fnName);
                    toolsInvoked.add(fnName);

                    Map<String, Object> toolMsg = new LinkedHashMap<>();
                    toolMsg.put("role", "tool");
                    toolMsg.put("tool_call_id", callId);
                    toolMsg.put("content", toolResultJson);
                    messages.add(toolMsg);
                }
                continue;
            }

            JsonNode content = msg.path("content");
            if (!content.isMissingNode() && !content.isNull() && StringUtils.hasText(content.asString())) {
                String source = toolsInvoked.isEmpty() ? "AI_MODEL" : "AI_TOOL_CALL";
                if (toolsInvoked.isEmpty()) {
                    // Model answered without issuing a tool call — fall back so we never return ungrounded text
                    return null;
                }
                return new ToolCallResult(cleanAnswer(content.asString()), source, new ArrayList<>(toolsInvoked));
            }
        }
        return null;
    }

    private String executeAuthorizedTool(AuthenticatedUser actor, Long pinnedOrderId, String toolName) {
        Object result = switch (toolName) {
            case "getOrderStatus" -> supportTools.getOrderStatus(actor, pinnedOrderId);
            case "getTrackingSnapshot" -> supportTools.getTrackingSnapshot(actor, pinnedOrderId);
            case "getDelayReason" -> supportTools.getDelayReason(actor, pinnedOrderId);
            default -> Map.of("error", "Unknown tool: " + toolName);
        };
        return objectMapper.writeValueAsString(result);
    }

    private List<Map<String, Object>> buildToolDefinitions() {
        Map<String, Object> orderIdParam = Map.of(
                "type", "object",
                "properties", Map.of("order_id", Map.of("type", "integer", "description", "The order ID to inspect")),
                "required", List.of("order_id")
        );
        return List.of(
                Map.of("type", "function", "function", Map.of(
                        "name", "getOrderStatus",
                        "description", "Read authoritative order status, payment state, dispatch state, and timestamps.",
                        "parameters", orderIdParam)),
                Map.of("type", "function", "function", Map.of(
                        "name", "getTrackingSnapshot",
                        "description", "Read current rider location (if online) and Haversine ETA for the order.",
                        "parameters", orderIdParam)),
                Map.of("type", "function", "function", Map.of(
                        "name", "getDelayReason",
                        "description", "Classify any observed delay reason with concrete evidence (no fabricated causes).",
                        "parameters", orderIdParam))
        );
    }

    private JsonNode postChatCompletion(Map<String, Object> reqBody) throws Exception {
        String body = objectMapper.writeValueAsString(reqBody);
        HttpRequest httpRequest = HttpRequest.newBuilder()
                .uri(URI.create(properties.getAi().getBaseUrl()))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + properties.getAi().getApiKey())
                .timeout(Duration.ofSeconds(12))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        HttpResponse<String> response = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException("AI HTTP " + response.statusCode());
        }
        return objectMapper.readTree(response.body());
    }

    private String buildDeterministicAnswer(OrderDtos.OrderResponse order,
                                            TrackingDtos.TrackingEvent tracking,
                                            SupportDtos.DelayClassification delay) {
        StringBuilder sb = new StringBuilder();
        sb.append("Order #").append(order.id())
                .append(" is currently ").append(order.status())
                .append(" (payment: ").append(order.paymentStatus())
                .append(", dispatch: ").append(order.dispatchState()).append(").");

        if (tracking.assignedRiderId() != null) {
            sb.append(" Assigned rider: #").append(tracking.assignedRiderId()).append(".");
        }
        if (tracking.riderLocation() != null) {
            sb.append(" Latest rider location: (")
                    .append(tracking.riderLocation().lat()).append(", ")
                    .append(tracking.riderLocation().lng()).append(").");
        } else if (tracking.assignedRiderId() != null && !order.status().isTerminal()) {
            sb.append(" Live rider location is currently unavailable.");
        }
        if (tracking.etaSeconds() != null) {
            sb.append(" Estimated ETA: ").append(formatEta(tracking.etaSeconds())).append(".");
        } else if (!order.status().isTerminal()) {
            sb.append(" ETA is currently unavailable.");
        }

        if (order.paymentStatus() == org.example.tomato.payment.PaymentStatus.REFUNDED) {
            sb.append(" Payment of ").append(order.total()).append(" has been refunded.");
        }
        if (delay.delayed()) {
            sb.append(" Observed delay reason: ").append(delay.reason()).append(".");
            if (delay.reason() == DelayReason.NO_RIDER_AVAILABLE && !order.status().isTerminal()) {
                sb.append(" Your order remains accepted while we widen the search radius; if no rider is found within ")
                        .append(properties.getDispatch().getNoRiderCancelSeconds())
                        .append(" seconds, it will be auto-cancelled and refunded.");
            }
        } else if (delay.reason() == DelayReason.UNKNOWN) {
            sb.append(" No delay cause is currently recorded.");
        }
        return cleanAnswer(sb.toString());
    }

    private String formatEta(long etaSeconds) {
        if (etaSeconds >= 60) {
            long mins = etaSeconds / 60;
            long secs = etaSeconds % 60;
            return secs == 0 ? mins + " min (" + etaSeconds + "s)" : mins + " min " + secs + "s (" + etaSeconds + "s)";
        }
        return etaSeconds + " seconds";
    }

    private String cleanAnswer(String raw) {
        if (raw == null) {
            return "";
        }
        String cleaned = raw.trim()
                .replace("\u201C", "")
                .replace("\u201D", "")
                .replace("\"", "")
                .replace("`", "")
                .replaceAll("[ ]{2,}", " ")
                .trim();
        return cleaned;
    }

    private record ToolCallResult(String answer, String source, List<String> toolsUsed) {
    }
}
