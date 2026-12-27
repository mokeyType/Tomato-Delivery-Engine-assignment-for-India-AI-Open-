package org.example.tomato.dispatch;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public interface OfferRepository extends JpaRepository<Offer, Long> {

    // Native SQL avoids Hibernate 7's `FOR UPDATE OF <alias>` syntax which TiDB misparses as a table name.
    @Query(value = "SELECT * FROM offers WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Offer> findByIdForUpdate(@Param("id") Long id);

    @Query(value = "SELECT * FROM offers WHERE order_id = :orderId AND status = 'PENDING' FOR UPDATE", nativeQuery = true)
    Optional<Offer> findPendingByOrderIdForUpdate(@Param("orderId") Long orderId);

    Optional<Offer> findByOrderIdAndStatus(Long orderId, OfferStatus status);

    @Query("""
            SELECT o FROM Offer o
            WHERE o.riderId = :riderId
              AND o.status = 'PENDING'
              AND o.expiresAt > :now
            ORDER BY o.createdAt ASC, o.id ASC
            """)
    List<Offer> findActivePendingByRiderId(@Param("riderId") Long riderId, @Param("now") Instant now);

    @Query("""
            SELECT o.id, o.orderId FROM Offer o
            WHERE o.status = 'PENDING'
              AND o.expiresAt <= :now
            ORDER BY o.expiresAt ASC, o.id ASC
            """)
    List<Object[]> findDueExpiredOffers(@Param("now") Instant now, Pageable pageable);

    @Query("""
            SELECT o.id, o.orderId FROM Offer o
            WHERE o.riderId = :riderId
              AND o.status = 'PENDING'
            """)
    List<Object[]> findPendingOfferIdsByRiderId(@Param("riderId") Long riderId);

    @Query("""
            SELECT o.riderId, COUNT(o), MAX(o.resolvedAt)
            FROM Offer o
            WHERE o.orderId = :orderId
            GROUP BY o.riderId
            """)
    List<Object[]> findAttemptStatsByOrderId(@Param("orderId") Long orderId);

    @Query("""
            SELECT COUNT(o), MAX(o.resolvedAt)
            FROM Offer o
            WHERE o.orderId = :orderId
              AND o.riderId = :riderId
            """)
    List<Object[]> findAttemptStatsForOrderAndRider(@Param("orderId") Long orderId, @Param("riderId") Long riderId);

    @Query("""
            SELECT DISTINCT o.riderId FROM Offer o
            WHERE o.orderId = :orderId
              AND o.status IN ('EXPIRED', 'CANCELLED')
              AND o.resolvedAt >= :since
            """)
    Set<Long> findRecentlyAttemptedRiderIds(@Param("orderId") Long orderId, @Param("since") Instant since);

    boolean existsByOrderIdAndStatus(Long orderId, OfferStatus status);

    List<Offer> findByOrderIdOrderByCreatedAtDesc(Long orderId);

    @Modifying
    @Query("""
            UPDATE Offer o
            SET o.status = 'CANCELLED',
                o.resolvedAt = :now,
                o.resolutionReason = 'DEMO_STOPPED'
            WHERE o.orderId IN :orderIds
              AND o.status = 'PENDING'
            """)
    int cancelPendingOffersForOrders(@Param("orderIds") Collection<Long> orderIds, @Param("now") Instant now);
}
