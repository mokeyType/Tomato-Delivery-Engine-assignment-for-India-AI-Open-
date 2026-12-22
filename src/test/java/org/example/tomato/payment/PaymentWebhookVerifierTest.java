package org.example.tomato.payment;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentWebhookVerifierTest {

    private static final String SECRET = "whsec_aiopen_r2_test";
    private PaymentWebhookVerifier verifier;

    @BeforeEach
    void setUp() {
        TomatoProperties props = new TomatoProperties();
        props.getPayment().setWebhookSecret(SECRET);
        props.getPayment().setToleranceSeconds(300);
        verifier = new PaymentWebhookVerifier(props);
    }

    @Test
    void acceptsValidSignatureAndRawBody() {
        byte[] body = "{\"id\":\"evt_1\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":1,\"amount\":500}}".getBytes(StandardCharsets.UTF_8);
        long now = Instant.now().getEpochSecond();
        String header = PaymentWebhookVerifier.signHeader(SECRET, now, body);

        long verifiedTs = verifier.verify(header, body);
        assertThat(verifiedTs).isEqualTo(now);
    }

    @Test
    void rejectsForgedSignatureWith401() {
        byte[] body = "{\"id\":\"evt_1\"}".getBytes(StandardCharsets.UTF_8);
        long now = Instant.now().getEpochSecond();
        String header = PaymentWebhookVerifier.signHeader("wrong_secret", now, body);

        assertThatThrownBy(() -> verifier.verify(header, body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED));
    }

    @Test
    void rejectsModifiedRawBodyWith401() {
        byte[] original = "{\"id\":\"evt_1\",\"amount\":100}".getBytes(StandardCharsets.UTF_8);
        byte[] tampered = "{\"id\":\"evt_1\", \"amount\":100}".getBytes(StandardCharsets.UTF_8);
        long now = Instant.now().getEpochSecond();
        String header = PaymentWebhookVerifier.signHeader(SECRET, now, original);

        assertThatThrownBy(() -> verifier.verify(header, tampered))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.UNAUTHORIZED));
    }

    @Test
    void rejectsStaleTimestampWith400() {
        byte[] body = "{\"id\":\"evt_1\"}".getBytes(StandardCharsets.UTF_8);
        long stale = Instant.now().getEpochSecond() - 600;
        String header = PaymentWebhookVerifier.signHeader(SECRET, stale, body);

        assertThatThrownBy(() -> verifier.verify(header, body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));
    }

    @Test
    void rejectsFutureTimestampBeyondToleranceWith400() {
        byte[] body = "{\"id\":\"evt_1\"}".getBytes(StandardCharsets.UTF_8);
        long future = Instant.now().getEpochSecond() + 600;
        String header = PaymentWebhookVerifier.signHeader(SECRET, future, body);

        assertThatThrownBy(() -> verifier.verify(header, body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));
    }

    @Test
    void rejectsMissingAndMalformedHeadersWith400() {
        byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> verifier.verify(null, body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));
        assertThatThrownBy(() -> verifier.verify("bad-header", body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));
        assertThatThrownBy(() -> verifier.verify("t=" + Instant.now().getEpochSecond() + ",v1=zzzz", body))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));
    }
}
