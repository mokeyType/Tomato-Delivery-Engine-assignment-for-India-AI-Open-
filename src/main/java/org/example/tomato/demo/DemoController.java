package org.example.tomato.demo;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/demo")
@RequiredArgsConstructor
@Tag(name = "Demo")
public class DemoController {

    private final TomatoProperties properties;
    private final DemoService demoService;

    @GetMapping("/status")
    @Operation(summary = "Check whether the live interactive demo runner is enabled and whether a run is active")
    public ResponseEntity<Map<String, Object>> status() {
        boolean enabled = properties.getEval().isEnabled();
        DemoService.DemoStatus active = demoService.currentStatus();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("enabled", enabled);
        body.put("running", active.running());
        body.put("has_history", active.hasHistory());
        if (active.runId() != null) {
            body.put("run_id", active.runId());
        }
        body.put("orders_count", active.ordersCount());
        body.put("message", enabled
                ? (active.running() ? "Live demo is currently running." : "Live demo is enabled.")
                : "Set EVAL_ENABLED=true on the server to run the live demo.");
        return ResponseEntity.ok(body);
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "Run or reattach to the live order->payment->dispatch->tracking->delivery demo over SSE")
    public SseEmitter streamDemo(
            @RequestParam(defaultValue = "10") int orders,
            @RequestParam(defaultValue = "5") int riders,
            @RequestParam(defaultValue = "0") int restaurants,
            @RequestParam(defaultValue = "2") int capacity,
            @RequestParam(defaultValue = "0") int durationSeconds,
            @RequestParam(defaultValue = "true") boolean simulateCancellations,
            @RequestParam(defaultValue = "true") boolean simulateSecurityChecks,
            @RequestParam(defaultValue = "true") boolean simulateAiSupport,
            @RequestParam(defaultValue = "false") boolean attach,
            HttpServletResponse response) {
        if (!properties.getEval().isEnabled()) {
            throw ApiException.notFound("DEMO_DISABLED", "Live demo requires EVAL_ENABLED=true.");
        }
        response.setHeader("X-Accel-Buffering", "no");
        response.setHeader("Cache-Control", "no-cache");
        if (attach) {
            return demoService.attachToActiveStream();
        }
        return demoService.startDemoStream(orders, riders, restaurants, capacity, durationSeconds,
                simulateCancellations, simulateSecurityChecks, simulateAiSupport);
    }

    @PostMapping("/stop")
    @Operation(summary = "Stop the active demo run and clean up its riders and unfinished orders")
    public ResponseEntity<Map<String, Object>> stopDemo() {
        if (!properties.getEval().isEnabled()) {
            throw ApiException.notFound("DEMO_DISABLED", "Live demo requires EVAL_ENABLED=true.");
        }
        boolean stopped = demoService.stopActiveDemo();
        return ResponseEntity.ok(Map.of(
                "stopped", stopped,
                "message", stopped
                        ? "Stop requested — retiring demo riders and cancelling unfinished orders."
                        : "No demo run is currently active."
        ));
    }
}
