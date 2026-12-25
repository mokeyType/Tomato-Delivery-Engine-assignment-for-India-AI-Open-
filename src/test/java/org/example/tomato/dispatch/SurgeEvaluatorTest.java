package org.example.tomato.dispatch;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.rider.RiderLocationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(MockitoExtension.class)
class SurgeEvaluatorTest {

    @Mock private OrderRepository orderRepository;
    @Mock private RiderLocationService riderLocationService;

    private TomatoProperties props;
    private SurgeEvaluator evaluator;

    @BeforeEach
    void setUp() {
        props = new TomatoProperties();
        props.getDispatch().setRadiusKm(2.0);
        props.getBatching().setBatchBonusKm(0.5);
        props.getSurge().setEnabled(true);
        props.getSurge().setModerateThreshold(1.5);
        props.getSurge().setHighThreshold(2.5);
        props.getSurge().setModerateRadiusMultiplier(1.5);
        props.getSurge().setHighRadiusMultiplier(2.0);
        props.getSurge().setMaxRadiusKm(6.0);
        props.getSurge().setModerateBatchBonusKm(0.8);
        props.getSurge().setHighBatchBonusKm(1.2);
        evaluator = new SurgeEvaluator(orderRepository, riderLocationService, props);
    }

    @Test
    void normalSurgeWhenSupplyMeetsDemand() {
        var snap = evaluator.calculate(5, 10);
        assertThat(snap.surgeLevel()).isEqualTo(SurgeEvaluator.SurgeLevel.NORMAL);
        assertThat(snap.surgeRatio()).isEqualTo(0.5);
        assertThat(snap.effectiveRadiusKm()).isEqualTo(2.0);
        assertThat(snap.effectiveBatchBonusKm()).isEqualTo(0.5);
    }

    @Test
    void moderateSurgeExpandsRadiusAndBatchBonus() {
        var snap = evaluator.calculate(18, 10); // ratio 1.8
        assertThat(snap.surgeLevel()).isEqualTo(SurgeEvaluator.SurgeLevel.MODERATE);
        assertThat(snap.surgeRatio()).isEqualTo(1.8);
        assertThat(snap.effectiveRadiusKm()).isEqualTo(3.0);
        assertThat(snap.effectiveBatchBonusKm()).isEqualTo(0.8);
    }

    @Test
    void highSurgeUsesHighRadiusAndBatchBonus() {
        var snap = evaluator.calculate(30, 10); // ratio 3.0
        assertThat(snap.surgeLevel()).isEqualTo(SurgeEvaluator.SurgeLevel.HIGH);
        assertThat(snap.effectiveRadiusKm()).isEqualTo(4.0);
        assertThat(snap.effectiveBatchBonusKm()).isEqualTo(1.2);
        assertThat(snap.estimatedExtraWaitSeconds()).isEqualTo(600L);
        assertThat(snap.delayNotice()).contains("Very high surge").contains("accepted");
    }

    @Test
    void capsRadiusAtConfiguredMaxRadius() {
        props.getDispatch().setRadiusKm(5.0);
        var snap = evaluator.calculate(20, 5); // 5.0 * 2.0 = 10 -> capped at 6.0
        assertThat(snap.effectiveRadiusKm()).isEqualTo(6.0);
    }

    @Test
    void zeroOnlineRidersWithWaitingOrdersTriggersHighSurge() {
        var snap = evaluator.calculate(4, 0);
        assertThat(snap.surgeLevel()).isEqualTo(SurgeEvaluator.SurgeLevel.HIGH);
        assertThat(snap.effectiveRadiusKm()).isEqualTo(4.0);
    }

    @Test
    void zeroWaitingOrdersAlwaysNormal() {
        var snap = evaluator.calculate(0, 0);
        assertThat(snap.surgeLevel()).isEqualTo(SurgeEvaluator.SurgeLevel.NORMAL);
        assertThat(snap.surgeRatio()).isEqualTo(0.0);
        assertThat(snap.effectiveRadiusKm()).isEqualTo(2.0);
    }

    @Test
    void disabledSurgeFlagKeepsBaseSettings() {
        props.getSurge().setEnabled(false);
        var snap = evaluator.calculate(50, 2);
        assertThat(snap.surgeLevel()).isEqualTo(SurgeEvaluator.SurgeLevel.NORMAL);
        assertThat(snap.effectiveRadiusKm()).isEqualTo(2.0);
        assertThat(snap.effectiveBatchBonusKm()).isEqualTo(0.5);
    }
}
