package org.example.tomato.payment;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/payments")
@RequiredArgsConstructor
@Tag(name = "Payments")
public class PaymentWebhookController {

    private final PaymentWebhookService webhookService;

    @PostMapping(value = "/webhook", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Signed payment webhook (verifies raw-body HMAC-SHA256 via X-Signature)")
    public ResponseEntity<Map<String, Object>> handleWebhook(
            @RequestHeader(value = "X-Signature", required = false) String signature,
            @RequestBody byte[] rawBody) {
        return ResponseEntity.ok(webhookService.processWebhook(signature, rawBody));
    }
}
