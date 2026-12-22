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
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;

@RestController
@RequestMapping("/api/demo")
@RequiredArgsConstructor
@Tag(name = "Demo")
public class DemoController {

    private final TomatoProperties properties;
    private final DemoService demoService;

    @GetMapping("/status")
    @Operation(summary = "Check whether the live interactive demo runner is enabled")
    public ResponseEntity<Map<String, Object>> status() {
        boolean enabled = properties.getEval().isEnabled();
        return ResponseEntity.ok(Map.of(
                "enabled", enabled,
                "message", enabled
                        ? "Live demo is enabled."
                        : "Set EVAL_ENABLED=true on the server to run the live demo."
        ));
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "Run the full live order->payment->dispatch->tracking->delivery demo over SSE")
    public SseEmitter streamDemo(
            @RequestParam(defaultValue = "10") int orders,
            @RequestParam(defaultValue = "5") int riders,
            @RequestParam(defaultValue = "0") int restaurants,
            @RequestParam(defaultValue = "2") int capacity,
            @RequestParam(defaultValue = "0") int durationSeconds,
            @RequestParam(defaultValue = "true") boolean simulateCancellations,
            @RequestParam(defaultValue = "true") boolean simulateSecurityChecks,
            @RequestParam(defaultValue = "true") boolean simulateAiSupport,
            HttpServletResponse response) {
        if (!properties.getEval().isEnabled()) {
            throw ApiException.notFound("DEMO_DISABLED", "Live demo requires EVAL_ENABLED=true.");
        }
        response.setHeader("X-Accel-Buffering", "no");
        response.setHeader("Cache-Control", "no-cache");
        return demoService.startDemoStream(orders, riders, restaurants, capacity, durationSeconds,
                simulateCancellations, simulateSecurityChecks, simulateAiSupport);
    }
}
