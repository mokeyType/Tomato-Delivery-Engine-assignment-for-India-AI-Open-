package org.example.tomato.common.error;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ApiErrorEnvelopeTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void serializesCanonicalErrorEnvelopeFields() {
        ApiErrorResponse error = ApiErrorResponse.of(
                "OFFER_EXPIRED", "The offer has expired.", "req-abc123", Map.of("offer_id", 501));

        JsonNode node = objectMapper.readTree(objectMapper.writeValueAsString(error));
        assertThat(node.get("code").asString()).isEqualTo("OFFER_EXPIRED");
        assertThat(node.get("message").asString()).isEqualTo("The offer has expired.");
        assertThat(node.get("request_id").asString()).isEqualTo("req-abc123");
        assertThat(node.has("timestamp")).isTrue();
        assertThat(node.get("details").get("offer_id").asLong()).isEqualTo(501L);
    }
}
