package org.example.tomato.order;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.dispatch.SurgeEvaluator;
import org.example.tomato.restaurant.Restaurant;
import org.example.tomato.restaurant.RestaurantRepository;
import org.example.tomato.rider.RiderLocationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ServiceabilityServiceTest {

    @Mock private RestaurantRepository restaurantRepository;
    @Mock private RiderLocationService riderLocationService;
    @Mock private SurgeEvaluator surgeEvaluator;

    private TomatoProperties props;
    private ServiceabilityService service;

    @BeforeEach
    void setUp() {
        props = new TomatoProperties();
        props.getServiceability().setMaxDeliveryDistanceKm(15.0);
        props.getServiceability().setSearchRadiusKm(10.0);
        props.getServiceability().setEnforceOnOrder(false);
        service = new ServiceabilityService(restaurantRepository, riderLocationService, surgeEvaluator, props);
    }

    @Test
    void outOfRangeRestaurantIsNotServiceable() {
        when(restaurantRepository.findById(1L)).thenReturn(Optional.of(restaurant(1L, 30.7046, 76.7179)));
        when(surgeEvaluator.evaluateCurrent()).thenReturn(surge(0, 5, SurgeEvaluator.SurgeLevel.NORMAL, 0L, null));

        // ~35 km north of anchor
        var res = service.check(1L, 31.0200, 76.7179);

        assertThat(res.serviceable()).isFalse();
        assertThat(res.availability()).isEqualTo(ServiceabilityService.Availability.OUT_OF_RANGE);
        assertThat(res.distanceKm()).isGreaterThan(15.0);
        assertThat(res.estimatedEtaSeconds()).isNull();
    }

    @Test
    void zeroOnlineRidersMarksNotServiceable() {
        when(restaurantRepository.findById(1L)).thenReturn(Optional.of(restaurant(1L, 30.7046, 76.7179)));
        when(surgeEvaluator.evaluateCurrent()).thenReturn(surge(0, 0, SurgeEvaluator.SurgeLevel.NORMAL, 0L, null));

        var res = service.check(1L, 30.7200, 76.7300);

        assertThat(res.serviceable()).isFalse();
        assertThat(res.availability()).isEqualTo(ServiceabilityService.Availability.NO_RIDERS_ONLINE);
    }

    @Test
    void allRidersBusyStillServiceableWithEtaAndNotice() {
        when(restaurantRepository.findById(1L)).thenReturn(Optional.of(restaurant(1L, 30.7046, 76.7179)));
        when(surgeEvaluator.evaluateCurrent()).thenReturn(surge(10, 4, SurgeEvaluator.SurgeLevel.HIGH, 600L,
                "Very high surge — orders remain accepted and queued."));
        when(riderLocationService.findNearestEligibleRiders(anyDouble(), anyDouble(), anyDouble(), anyInt()))
                .thenReturn(List.of());

        var res = service.check(1L, 30.7200, 76.7300);

        assertThat(res.serviceable()).isTrue();
        assertThat(res.availability()).isEqualTo(ServiceabilityService.Availability.HIGH_DEMAND_BUSY);
        assertThat(res.estimatedEtaSeconds()).isNotNull().isGreaterThan(1200L);
        assertThat(res.message()).contains("accepted");
    }

    @Test
    void enforcesRejectionOnlyWhenFlagIsEnabled() {
        props.getServiceability().setEnforceOnOrder(true);
        when(restaurantRepository.findById(1L)).thenReturn(Optional.of(restaurant(1L, 30.7046, 76.7179)));
        when(surgeEvaluator.evaluateCurrent()).thenReturn(surge(0, 0, SurgeEvaluator.SurgeLevel.NORMAL, 0L, null));

        assertThatThrownBy(() -> service.assertServiceableIfEnforced(1L, 30.7200, 76.7300))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getCode()).isEqualTo("NO_RIDERS_AVAILABLE"));
    }

    private Restaurant restaurant(Long id, double lat, double lng) {
        Restaurant r = new Restaurant();
        r.setId(id);
        r.setLatitude(BigDecimal.valueOf(lat));
        r.setLongitude(BigDecimal.valueOf(lng));
        return r;
    }

    private SurgeEvaluator.SurgeSnapshot surge(long waiting, long riders, SurgeEvaluator.SurgeLevel level,
                                               long extraWait, String notice) {
        return new SurgeEvaluator.SurgeSnapshot(waiting, riders, riders > 0 ? (double) waiting / riders : 0.0,
                level, 2.0, 0.5, extraWait, notice, Instant.now());
    }
}
