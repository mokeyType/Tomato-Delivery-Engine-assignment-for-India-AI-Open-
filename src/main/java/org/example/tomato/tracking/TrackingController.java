package org.example.tomato.tracking;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.example.tomato.auth.SecurityUtils;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Tag(name = "Tracking")
public class TrackingController {

    private final TrackingService trackingService;
    private final SseTrackingGateway sseTrackingGateway;

    @GetMapping(value = "/{id}/track", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @Operation(summary = "Live order tracking via SSE (status, rider location, ETA)")
    public SseEmitter trackOrder(@PathVariable Long id, HttpServletResponse response) {
        // Authorize and fetch snapshot BEFORE opening stream so DB connection is released immediately
        TrackingDtos.TrackingEvent snapshot = trackingService.getAuthorizedSnapshot(SecurityUtils.currentUser(), id);
        // Disable proxy buffering for real-time SSE delivery (nginx / reverse proxies)
        response.setHeader("X-Accel-Buffering", "no");
        response.setHeader("Cache-Control", "no-cache");
        return sseTrackingGateway.subscribe(id, snapshot);
    }
}
