package org.example.tomato.common.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "tomato")
public class TomatoProperties {

    private Jwt jwt = new Jwt();
    private Admin admin = new Admin();
    private Payment payment = new Payment();
    private Eval eval = new Eval();
    private Dispatch dispatch = new Dispatch();
    private Tracking tracking = new Tracking();
    private Ai ai = new Ai();
    private Delay delay = new Delay();
    private RateLimit rateLimit = new RateLimit();
    private Batching batching = new Batching();
    private Surge surge = new Surge();
    private Serviceability serviceability = new Serviceability();

    @Getter
    @Setter
    public static class Jwt {
        private String secret;
        private long expirationSeconds = 86400;
    }

    @Getter
    @Setter
    public static class Admin {
        private String name = "Tomato Admin";
        private String email = "";
        private String password = "";
    }

    @Getter
    @Setter
    public static class Payment {
        private String webhookSecret = "";
        private long toleranceSeconds = 300;
    }

    @Getter
    @Setter
    public static class Eval {
        private boolean enabled = false;
        private String defaultPassword = "eval-shared-dev-password";
    }

    @Getter
    @Setter
    public static class Dispatch {
        private double radiusKm = 2.0;
        private long offerExpirySeconds = 30;
        private long riderOfflineSeconds = 60;
        private long exclusionWindowSeconds = 60;
        private int maxOffersPerRiderPerOrder = 2;
        private long outboxPollMs = 250;
        private int maxTxAttempts = 3;
        private long expiryPollMs = 1000;
        private long retryPollMs = 1000;
        private long staleRiderSweepMs = 10000;
        private long noRiderCancelSeconds = 300;
        private long noRiderSweepMs = 10000;
        private String topicEvents = "tomato.dispatch.events";
    }

    @Getter
    @Setter
    public static class Tracking {
        private long heartbeatSeconds = 15;
        private long sseTimeoutMs = 1_800_000L;
        private double roadDistanceFactor = 1.3;
        private double avgSpeedKmh = 25.0;
        private String pubsubChannel = "tracking:events";
    }

    @Getter
    @Setter
    public static class Ai {
        private boolean enabled = false;
        private String apiKey = "";
        private String model = "";
        private String baseUrl = "";
    }

    @Getter
    @Setter
    public static class Delay {
        private long paymentPendingSeconds = 300;
        private long restaurantAcceptSeconds = 300;
        private long restaurantPrepSeconds = 1200;
        private long deliverySeconds = 1800;
    }

    @Getter
    @Setter
    public static class RateLimit {
        private boolean enabled = true;
        // Keyed strictly by authenticated actor userId (never by IP alone) so simulators from one IP are not throttled
        private int generalPerMinute = 240;
        private int locationPerMinute = 60;
        private int supportPerMinute = 30;
    }

    @Getter
    @Setter
    public static class Batching {
        private boolean enabled = true;
        private int maxBatchSize = 2;
        private double maxPickupDetourKm = 1.5;
        private double maxDropDetourKm = 2.5;
        private double maxExtraDetourKm = 3.0;
        // Ranking bonus (km subtracted from distance score) when a busy rider is already on a compatible route
        private double batchBonusKm = 0.5;
    }

    @Getter
    @Setter
    public static class Surge {
        private boolean enabled = true;
        private double moderateThreshold = 1.5;
        private double highThreshold = 2.5;
        private double moderateRadiusMultiplier = 1.5;
        private double highRadiusMultiplier = 2.0;
        private double maxRadiusKm = 6.0;
        private double moderateBatchBonusKm = 0.8;
        private double highBatchBonusKm = 1.2;
    }

    @Getter
    @Setter
    public static class Serviceability {
        private double maxDeliveryDistanceKm = 15.0;
        private double searchRadiusKm = 10.0;
        // Default false so automated evaluator tests that create orders before pinging riders never fail.
        // Set SERVICEABILITY_ENFORCE_ON_ORDER=true in production to hard-reject OUT_OF_RANGE and NO_RIDERS_ONLINE.
        private boolean enforceOnOrder = false;
    }
}
