package org.example.tomato.order;

import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.common.tx.TransactionRetryExecutor;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.dispatch.AssignmentStatus;
import org.example.tomato.dispatch.OfferRepository;
import org.example.tomato.event.OutboxService;
import org.example.tomato.payment.Payment;
import org.example.tomato.payment.PaymentRepository;
import org.example.tomato.payment.PaymentStatus;
import org.example.tomato.restaurant.Restaurant;
import org.example.tomato.restaurant.RestaurantRepository;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.rider.RiderRepository;
import org.example.tomato.user.UserRole;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceRaceTest {

    @Mock private OrderRepository orderRepository;
    @Mock private RestaurantRepository restaurantRepository;
    @Mock private PaymentRepository paymentRepository;
    @Mock private OfferRepository offerRepository;
    @Mock private AssignmentRepository assignmentRepository;
    @Mock private RiderRepository riderRepository;
    @Mock private RiderLocationService riderLocationService;
    @Mock private OutboxService outboxService;
    @Mock private TransactionTemplate transactionTemplate;

    private OrderService orderService;
    private AuthenticatedUser customer;
    private AuthenticatedUser restaurantActor;

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(new SimpleTransactionStatus());
        });
        TomatoProperties props = new TomatoProperties();
        TransactionRetryExecutor retry = new TransactionRetryExecutor(transactionTemplate, props);
        orderService = new OrderService(
                orderRepository, restaurantRepository, paymentRepository, offerRepository,
                assignmentRepository, riderRepository, riderLocationService, outboxService,
                transactionTemplate, retry
        );
        customer = new AuthenticatedUser(10L, "cust@test.local", UserRole.CUSTOMER);
        restaurantActor = new AuthenticatedUser(20L, "rest@test.local", UserRole.RESTAURANT);
    }

    @Test
    void concurrentDuplicateCreateReturnsWinningOrderOnUniqueConstraintConflict() {
        Restaurant restaurant = new Restaurant();
        restaurant.setId(20L);
        restaurant.setLatitude(new BigDecimal("30.704600"));
        restaurant.setLongitude(new BigDecimal("76.717900"));

        var req = new OrderDtos.CreateOrderRequest(
                20L, new BigDecimal("500.00"),
                new LatLng(new BigDecimal("30.710000"), new BigDecimal("76.720000")));
        String hash = OrderService.canonicalOrderHash(
                20L, new BigDecimal("500.00"), new BigDecimal("30.710000"), new BigDecimal("76.720000"));

        Order winner = new Order();
        winner.setId(999L);
        winner.setCustomerId(10L);
        winner.setRestaurantId(20L);
        winner.setTotal(new BigDecimal("500.00"));
        winner.setStatus(OrderStatus.PLACED);
        winner.setDispatchState(DispatchState.NOT_READY);
        winner.setRequestHash(hash);
        winner.setPickupLatitude(restaurant.getLatitude());
        winner.setPickupLongitude(restaurant.getLongitude());
        winner.setDeliveryLatitude(new BigDecimal("30.710000"));
        winner.setDeliveryLongitude(new BigDecimal("76.720000"));

        when(restaurantRepository.findById(20L)).thenReturn(Optional.of(restaurant));
        when(orderRepository.saveAndFlush(any(Order.class))).thenThrow(new DataIntegrityViolationException("uk_order_idempotency"));
        when(orderRepository.findByCustomerIdAndIdempotencyKey(10L, "idem-1")).thenReturn(Optional.of(winner));
        when(paymentRepository.findByOrderId(999L)).thenReturn(Optional.of(new Payment(999L, new BigDecimal("500.00"))));
        when(assignmentRepository.findByOrderIdAndStatus(999L, AssignmentStatus.ACTIVE)).thenReturn(Optional.empty());

        var res = orderService.createOrder(customer, "idem-1", req);
        assertThat(res.id()).isEqualTo(999L);
        assertThat(res.status()).isEqualTo(OrderStatus.PLACED);
        assertThat(res.total()).isEqualByComparingTo("500.00");
        assertThat(res.paymentStatus()).isEqualTo(PaymentStatus.PENDING);
    }

    @Test
    void reusedIdempotencyKeyWithDifferentPayloadReturns409() {
        Restaurant restaurant = new Restaurant();
        restaurant.setId(20L);
        restaurant.setLatitude(new BigDecimal("30.704600"));
        restaurant.setLongitude(new BigDecimal("76.717900"));

        var req = new OrderDtos.CreateOrderRequest(
                20L, new BigDecimal("750.00"),
                new LatLng(new BigDecimal("30.710000"), new BigDecimal("76.720000")));

        Order winner = new Order();
        winner.setId(999L);
        winner.setRequestHash("different-hash");

        when(restaurantRepository.findById(20L)).thenReturn(Optional.of(restaurant));
        when(orderRepository.saveAndFlush(any(Order.class))).thenThrow(new DataIntegrityViolationException("uk_order_idempotency"));
        when(orderRepository.findByCustomerIdAndIdempotencyKey(10L, "idem-1")).thenReturn(Optional.of(winner));

        assertThatThrownBy(() -> orderService.createOrder(customer, "idem-1", req))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> {
                    assertThat(((ApiException) ex).getStatus()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(((ApiException) ex).getCode()).isEqualTo("IDEMPOTENCY_CONFLICT");
                });
    }

    @Test
    void restaurantCannotAcceptUnpaidOrder() {
        Order order = new Order();
        order.setId(1L);
        order.setCustomerId(10L);
        order.setRestaurantId(20L);
        order.setStatus(OrderStatus.PLACED);
        order.setDispatchState(DispatchState.NOT_READY);

        when(orderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(Instant.now());
        when(paymentRepository.findByOrderId(1L)).thenReturn(Optional.of(new Payment(1L, new BigDecimal("100.00"))));

        assertThatThrownBy(() -> orderService.updateStatus(
                restaurantActor, 1L, new OrderDtos.UpdateOrderStatusRequest(OrderStatus.ACCEPTED, null)))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getCode()).isEqualTo("PAYMENT_REQUIRED"));

        verify(orderRepository, never()).save(any());
    }

    @Test
    void cannotCancelOrderAfterPickup() {
        Order order = new Order();
        order.setId(1L);
        order.setCustomerId(10L);
        order.setRestaurantId(20L);
        order.setStatus(OrderStatus.PICKED_UP);

        when(orderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(Instant.now());
        when(paymentRepository.findByOrderId(1L)).thenReturn(Optional.of(new Payment(1L, new BigDecimal("100.00"))));

        assertThatThrownBy(() -> orderService.updateStatus(
                restaurantActor, 1L, new OrderDtos.UpdateOrderStatusRequest(OrderStatus.CANCELLED, "too late")))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getCode()).isEqualTo("CANNOT_CANCEL_AFTER_PICKUP"));
    }

    @Test
    void customerCannotCancelAcceptedOrder() {
        Order order = new Order();
        order.setId(1L);
        order.setCustomerId(10L);
        order.setRestaurantId(20L);
        order.setStatus(OrderStatus.ACCEPTED);

        when(orderRepository.findByIdForUpdate(1L)).thenReturn(Optional.of(order));
        when(orderRepository.currentDatabaseTime()).thenReturn(Instant.now());
        when(paymentRepository.findByOrderId(1L)).thenReturn(Optional.of(new Payment(1L, new BigDecimal("100.00"))));

        assertThatThrownBy(() -> orderService.updateStatus(
                customer, 1L, new OrderDtos.UpdateOrderStatusRequest(OrderStatus.CANCELLED, "changed mind")))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getCode()).isEqualTo("CANNOT_CANCEL_ORDER"));
    }
}
