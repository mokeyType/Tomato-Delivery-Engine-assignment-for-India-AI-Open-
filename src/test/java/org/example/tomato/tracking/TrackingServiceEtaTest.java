package org.example.tomato.tracking;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.rider.RiderLocationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(MockitoExtension.class)
class TrackingServiceEtaTest {

    @Mock
    private OrderRepository orderRepository;
    @Mock
    private AssignmentRepository assignmentRepository;
    @Mock
    private RiderLocationService riderLocationService;
    @Mock
    private TransactionTemplate transactionTemplate;

    private TrackingService trackingService;

    @BeforeEach
    void setUp() {
        TomatoProperties props = new TomatoProperties();
        props.getTracking().setRoadDistanceFactor(1.3);
        props.getTracking().setAvgSpeedKmh(25.0);
        trackingService = new TrackingService(orderRepository, assignmentRepository, riderLocationService, transactionTemplate, props);
    }

    @Test
    void beforePickupEtaIsLongerThanAfterPickupWhenRiderHasNotPassedRestaurant() {
        Order order = new Order();
        order.setPickupLatitude(new BigDecimal("30.710000"));
        order.setPickupLongitude(new BigDecimal("76.720000"));
        order.setDeliveryLatitude(new BigDecimal("30.730000"));
        order.setDeliveryLongitude(new BigDecimal("76.740000"));
        LatLng riderLoc = new LatLng(new BigDecimal("30.700000"), new BigDecimal("76.710000"));

        order.setStatus(OrderStatus.READY);
        Long prePickupEta = trackingService.computeEtaSeconds(order, riderLoc);

        order.setStatus(OrderStatus.PICKED_UP);
        Long postPickupEta = trackingService.computeEtaSeconds(order, riderLoc);

        assertThat(prePickupEta).isNotNull().isPositive();
        assertThat(postPickupEta).isNotNull().isPositive();
        assertThat(prePickupEta).isGreaterThanOrEqualTo(postPickupEta);
    }

    @Test
    void returnsNullEtaWhenLocationMissingOrOrderTerminal() {
        Order order = new Order();
        order.setStatus(OrderStatus.PICKED_UP);
        assertThat(trackingService.computeEtaSeconds(order, null)).isNull();

        order.setStatus(OrderStatus.DELIVERED);
        assertThat(trackingService.computeEtaSeconds(order,
                new LatLng(new BigDecimal("30.700000"), new BigDecimal("76.710000")))).isNull();
    }
}
