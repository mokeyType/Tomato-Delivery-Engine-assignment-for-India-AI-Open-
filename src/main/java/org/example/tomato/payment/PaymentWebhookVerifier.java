package org.example.tomato.payment;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;

@Component
public class PaymentWebhookVerifier {

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();

    private final TomatoProperties properties;

    public PaymentWebhookVerifier(TomatoProperties properties) {
        this.properties = properties;
    }

    /**
     * Parses X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
     * Rejects malformed or stale/future timestamps with 400, forged signatures with 401.
     */
    public long verify(String signatureHeader, byte[] rawBody) {
        if (signatureHeader == null || signatureHeader.isBlank()) {
            throw ApiException.badRequest("INVALID_SIGNATURE_HEADER", "Missing X-Signature header.");
        }
        String secret = properties.getPayment().getWebhookSecret();
        if (secret == null || secret.isBlank()) {
            throw ApiException.serviceUnavailable("WEBHOOK_SECRET_NOT_CONFIGURED", "Payment webhook secret is not configured.");
        }

        String timestampStr = null;
        String v1Hex = null;
        for (String part : signatureHeader.split(",")) {
            String trimmed = part.trim();
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                continue;
            }
            String k = trimmed.substring(0, eq).trim();
            String v = trimmed.substring(eq + 1).trim();
            if ("t".equals(k)) {
                timestampStr = v;
            } else if ("v1".equals(k)) {
                v1Hex = v;
            }
        }

        if (timestampStr == null || v1Hex == null) {
            throw ApiException.badRequest("INVALID_SIGNATURE_HEADER",
                    "X-Signature must contain t=<unix seconds> and v1=<hex hmac>.");
        }

        long timestamp;
        try {
            timestamp = Long.parseLong(timestampStr);
        } catch (NumberFormatException ex) {
            throw ApiException.badRequest("INVALID_SIGNATURE_TIMESTAMP", "Invalid webhook signature timestamp.");
        }

        long tolerance = properties.getPayment().getToleranceSeconds();
        long nowSeconds = Instant.now().getEpochSecond();
        if (Math.abs(nowSeconds - timestamp) > tolerance) {
            throw ApiException.badRequest("STALE_WEBHOOK_TIMESTAMP",
                    "Webhook signature timestamp is outside the allowed tolerance window.");
        }

        byte[] providedSig;
        try {
            providedSig = HEX.parseHex(v1Hex);
        } catch (IllegalArgumentException ex) {
            throw ApiException.badRequest("INVALID_SIGNATURE_FORMAT", "Webhook v1 signature must be valid hex.");
        }

        byte[] expectedSig = computeHmac(secret, timestampStr, rawBody);
        if (!MessageDigest.isEqual(expectedSig, providedSig)) {
            throw ApiException.unauthorized("INVALID_WEBHOOK_SIGNATURE", "Webhook signature verification failed.");
        }

        return timestamp;
    }

    public static byte[] computeHmac(String secret, String timestampStr, byte[] rawBody) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM));
            mac.update((timestampStr + ".").getBytes(StandardCharsets.UTF_8));
            mac.update(rawBody);
            return mac.doFinal();
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", ex);
        }
    }

    public static String signHeader(String secret, long timestampSeconds, byte[] rawBody) {
        String ts = String.valueOf(timestampSeconds);
        return "t=" + ts + ",v1=" + HEX.formatHex(computeHmac(secret, ts, rawBody));
    }
}
