package org.example.tomato.dispatch;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface AssignmentRepository extends JpaRepository<Assignment, Long> {

    Optional<Assignment> findByOrderIdAndStatus(Long orderId, AssignmentStatus status);

    // Native SQL avoids Hibernate 7's `FOR UPDATE OF <alias>` syntax which TiDB misparses as a table name.
    @Query(value = "SELECT * FROM assignments WHERE order_id = :orderId AND status = 'ACTIVE' FOR UPDATE", nativeQuery = true)
    Optional<Assignment> findActiveByOrderIdForUpdate(@Param("orderId") Long orderId);

    List<Assignment> findByRiderIdAndStatus(Long riderId, AssignmentStatus status);

    @Query("SELECT a.orderId FROM Assignment a WHERE a.riderId = :riderId AND a.status = 'ACTIVE'")
    List<Long> findActiveOrderIdsByRiderId(@Param("riderId") Long riderId);

    @Query("SELECT a FROM Assignment a WHERE a.riderId IN :riderIds AND a.status = 'ACTIVE'")
    List<Assignment> findActiveByRiderIds(@Param("riderIds") Collection<Long> riderIds);

    Optional<Assignment> findByOfferId(Long offerId);

    boolean existsByOrderIdAndStatus(Long orderId, AssignmentStatus status);
}
