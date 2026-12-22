package org.example.tomato.dispatch;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface AssignmentRepository extends JpaRepository<Assignment, Long> {

    Optional<Assignment> findByOrderIdAndStatus(Long orderId, AssignmentStatus status);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM Assignment a WHERE a.orderId = :orderId AND a.status = 'ACTIVE'")
    Optional<Assignment> findActiveByOrderIdForUpdate(@Param("orderId") Long orderId);

    List<Assignment> findByRiderIdAndStatus(Long riderId, AssignmentStatus status);

    @Query("SELECT a.orderId FROM Assignment a WHERE a.riderId = :riderId AND a.status = 'ACTIVE'")
    List<Long> findActiveOrderIdsByRiderId(@Param("riderId") Long riderId);

    Optional<Assignment> findByOfferId(Long offerId);

    boolean existsByOrderIdAndStatus(Long orderId, AssignmentStatus status);
}
