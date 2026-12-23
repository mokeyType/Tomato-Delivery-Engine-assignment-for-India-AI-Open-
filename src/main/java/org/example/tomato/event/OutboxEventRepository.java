package org.example.tomato.event;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * TiDB- and MySQL-compatible candidate lookup (avoids FOR UPDATE SKIP LOCKED which TiDB does not support).
     * Concurrent relay instances race safely via the atomic claimEvents() conditional UPDATE.
     */
    @Query("""
            SELECT e.id FROM OutboxEvent e
            WHERE (e.status = 'PENDING' AND e.availableAt <= :now)
               OR (e.status = 'PROCESSING' AND e.leaseUntil <= :now)
            ORDER BY e.id ASC
            """)
    List<Long> findClaimableEventIds(@Param("now") Instant now, Pageable pageable);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = 'PROCESSING',
                e.claimToken = :claimToken,
                e.leaseUntil = :leaseUntil,
                e.attempts = e.attempts + 1
            WHERE e.id IN :ids
              AND ((e.status = 'PENDING' AND e.availableAt <= :now)
                   OR (e.status = 'PROCESSING' AND e.leaseUntil <= :now))
            """)
    int claimEvents(@Param("ids") Collection<Long> ids,
                    @Param("claimToken") String claimToken,
                    @Param("leaseUntil") Instant leaseUntil,
                    @Param("now") Instant now);

    List<OutboxEvent> findByClaimTokenOrderByIdAsc(String claimToken);

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = 'PUBLISHED',
                e.publishedAt = :publishedAt,
                e.leaseUntil = NULL,
                e.lastError = NULL
            WHERE e.id IN :ids AND e.claimToken = :claimToken
            """)
    int markPublishedBatch(@Param("ids") Collection<Long> ids,
                           @Param("claimToken") String claimToken,
                           @Param("publishedAt") Instant publishedAt);

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = 'PENDING',
                e.availableAt = :nextAvailableAt,
                e.leaseUntil = NULL,
                e.claimToken = NULL,
                e.lastError = :error
            WHERE e.id = :id AND e.claimToken = :claimToken
            """)
    int markRetry(@Param("id") Long id,
                  @Param("claimToken") String claimToken,
                  @Param("nextAvailableAt") Instant nextAvailableAt,
                  @Param("error") String error);
}
