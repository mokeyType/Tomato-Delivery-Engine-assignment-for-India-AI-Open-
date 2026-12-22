package org.example.tomato.dispatch;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.order.Order;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RouteBatchingEvaluatorTest {

    private TomatoProperties props;
    private RouteBatchingEvaluator evaluator;

    @BeforeEach
    void setUp() {
        props = new TomatoProperties();
        props.getBatching().setEnabled(true);
        props.getBatching().setMaxBatchSize(2);
        props.getBatching().setMaxPickupDetourKm(1.5);
        props.getBatching().setMaxDropDetourKm(2.5);
        props.getBatching().setMaxExtraDetourKm(3.0);
        props.getBatching().setBatchBonusKm(0.5);
        evaluator = new RouteBatchingEvaluator(props);
    }

    @Test
    void idleRiderIsEligibleWithoutBatching() {
        Order next = order(2L, 30.7050, 76.7180, 30.7200, 76.7300);
        var decision = evaluator.evaluate(next, List.of(), 0.8);

        assertThat(decision.eligible()).isTrue();
        assertThat(decision.batched()).isFalse();
        assertThat(decision.batchOrderId()).isNull();
        assertThat(decision.rankingScore()).isEqualTo(0.8);
    }

    @Test
    void compatibleOrderNearSameRouteGetsBatchedWithRankingBonus() {
        Order active = order(1L, 30.7046, 76.7179, 30.7200, 76.7300);
        Order next = order(2L, 30.7060, 76.7190, 30.7230, 76.7320); // ~0.2 km pickup, ~0.4 km drop

        var decision = evaluator.evaluate(next, List.of(active), 0.9);
        assertThat(decision.eligible()).isTrue();
        assertThat(decision.batched()).isTrue();
        assertThat(decision.batchOrderId()).isEqualTo(1L);
        assertThat(decision.extraDetourKm()).isLessThan(1.0);
        // 0.9 - 0.5 bonus = 0.4 -> beats an equally-close idle rider at 0.9!
        assertThat(decision.rankingScore()).isCloseTo(0.4, org.assertj.core.data.Offset.offset(0.001));
    }

    @Test
    void rejectsWhenNewDropLocationIsTooFarFromActiveDrop() {
        Order active = order(1L, 30.7046, 76.7179, 30.7200, 76.7300);
        Order farDrop = order(2L, 30.7050, 76.7185, 30.7700, 76.7800); // ~7 km away

        var decision = evaluator.evaluate(farDrop, List.of(active), 0.3);
        assertThat(decision.eligible()).isFalse();
        assertThat(decision.reason()).isEqualTo("DROP_LOCATION_TOO_FAR");
    }

    @Test
    void rejectsWhenNewPickupIsTooFarFromActiveRoute() {
        Order active = order(1L, 30.7046, 76.7179, 30.7200, 76.7300);
        Order farPickup = order(2L, 30.7500, 76.7600, 30.7210, 76.7310);

        var decision = evaluator.evaluate(farPickup, List.of(active), 0.4);
        assertThat(decision.eligible()).isFalse();
        assertThat(decision.reason()).isEqualTo("PICKUP_TOO_FAR_FROM_ROUTE");
    }

    @Test
    void rejectsWhenRiderAlreadyAtMaxBatchSize() {
        Order active1 = order(1L, 30.7046, 76.7179, 30.7200, 76.7300);
        Order active2 = order(2L, 30.7050, 76.7180, 30.7210, 76.7310);
        Order third = order(3L, 30.7052, 76.7182, 30.7215, 76.7315);

        var decision = evaluator.evaluate(third, List.of(active1, active2), 0.2);
        assertThat(decision.eligible()).isFalse();
        assertThat(decision.reason()).isEqualTo("MAX_BATCH_SIZE_REACHED");
    }

    @Test
    void rejectsBatchingWhenFeatureFlagDisabled() {
        props.getBatching().setEnabled(false);
        Order active = order(1L, 30.7046, 76.7179, 30.7200, 76.7300);
        Order next = order(2L, 30.7050, 76.7180, 30.7210, 76.7310);

        var decision = evaluator.evaluate(next, List.of(active), 0.2);
        assertThat(decision.eligible()).isFalse();
        assertThat(decision.reason()).isEqualTo("BATCHING_DISABLED");
    }

    private Order order(Long id, double pLat, double pLng, double dLat, double dLng) {
        Order o = new Order();
        o.setId(id);
        o.setPickupLatitude(BigDecimal.valueOf(pLat));
        o.setPickupLongitude(BigDecimal.valueOf(pLng));
        o.setDeliveryLatitude(BigDecimal.valueOf(dLat));
        o.setDeliveryLongitude(BigDecimal.valueOf(dLng));
        return o;
    }
}
