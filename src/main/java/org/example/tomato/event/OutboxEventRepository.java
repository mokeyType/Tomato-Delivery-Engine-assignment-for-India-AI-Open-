package org.example.tomato.event;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    @Query(value = """
            SELECT * FROM outbox_events
            WHERE (status = 'PENDING' AND available_at <= :now)
               OR (status = 'PROCESSING' AND lease_until <= :now)
            ORDER BY id ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockClaimableEvents(@Param("now") Instant now, @Param("limit") int limit);

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = 'PUBLISHED',
                e.publishedAt = :publishedAt,
                e.leaseUntil = NULL,
                e.lastError = NULL
            WHERE e.id = :id AND e.claimToken = :claimToken
            """)
    int markPublished(@Param("id") Long id,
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
