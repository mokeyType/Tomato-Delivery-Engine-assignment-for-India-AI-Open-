package org.example.tomato.payment;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

@Entity
@Table(name = "payment_events")
@Getter
@Setter
@NoArgsConstructor
public class PaymentEvent {

    @Id
    @Column(name = "event_id", length = 191)
    private String eventId;

    @Column(name = "payment_id", nullable = false)
    private Long paymentId;

    @Column(name = "event_type", nullable = false, length = 80)
    private String eventType;

    @Column(name = "payload_hash", nullable = false, length = 64, columnDefinition = "CHAR(64)")
    private String payloadHash;

    @Column(name = "signature_timestamp", nullable = false)
    private long signatureTimestamp;

    @Column(name = "processed_at", nullable = false, updatable = false, insertable = false)
    private Instant processedAt;

    public PaymentEvent(String eventId, Long paymentId, String eventType, String payloadHash, long signatureTimestamp) {
        this.eventId = eventId;
        this.paymentId = paymentId;
        this.eventType = eventType;
        this.payloadHash = payloadHash;
        this.signatureTimestamp = signatureTimestamp;
    }
}
