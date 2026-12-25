package org.example.tomato.order;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<Order, Long> {

    Optional<Order> findByCustomerIdAndIdempotencyKey(Long customerId, String idempotencyKey);

    // Native SQL avoids Hibernate 7's `FOR UPDATE OF <alias>` syntax which TiDB misparses as a table name.
    @Query(value = "SELECT * FROM orders WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Order> findByIdForUpdate(@Param("id") Long id);

    @Query("""
            SELECT o.id FROM Order o
            WHERE o.dispatchState = 'WAITING'
              AND o.status = 'READY'
              AND (o.nextDispatchAt IS NULL OR o.nextDispatchAt <= :now)
            ORDER BY o.readyAt ASC, o.id ASC
            """)
    List<Long> findDueWaitingOrderIds(@Param("now") Instant now, Pageable pageable);

    @Query("""
            SELECT o.id FROM Order o
            WHERE o.dispatchState = 'WAITING'
              AND o.status = 'READY'
            ORDER BY o.readyAt ASC, o.id ASC
            """)
    List<Long> findOldestWaitingOrderIds(Pageable pageable);

    @Query("""
            SELECT COUNT(o) FROM Order o
            WHERE o.dispatchState = 'WAITING'
              AND o.status = 'READY'
            """)
    long countWaitingOrders();

    Page<Order> findByStatusInOrderByCreatedAtAsc(Collection<OrderStatus> statuses, Pageable pageable);

    @Query(value = "SELECT UTC_TIMESTAMP(6)", nativeQuery = true)
    LocalDateTime rawCurrentUtcDateTime();

    default Instant currentDatabaseTime() {
        return rawCurrentUtcDateTime().toInstant(ZoneOffset.UTC);
    }

    @Query("""
            SELECT o.id FROM Order o
            WHERE o.dispatchState = 'WAITING'
              AND o.status = 'READY'
              AND o.readyAt IS NOT NULL
              AND o.readyAt <= :readyBefore
            ORDER BY o.readyAt ASC, o.id ASC
            """)
    List<Long> findTimedOutWaitingOrderIds(@Param("readyBefore") Instant readyBefore, Pageable pageable);

    @Modifying
    @Query("""
            UPDATE Order o
            SET o.status = 'CANCELLED',
                o.dispatchState = 'CLOSED',
                o.cancelledAt = :now,
                o.cancellationReason = 'DEMO_STOPPED'
            WHERE o.id IN :orderIds
              AND o.status IN ('PLACED', 'ACCEPTED', 'READY')
            """)
    int cancelUnfinishedDemoOrders(@Param("orderIds") Collection<Long> orderIds, @Param("now") Instant now);
}
