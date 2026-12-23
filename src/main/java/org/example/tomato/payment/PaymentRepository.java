package org.example.tomato.payment;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface PaymentRepository extends JpaRepository<Payment, Long> {

    Optional<Payment> findByOrderId(Long orderId);

    // Native SQL avoids Hibernate 7's `FOR UPDATE OF <alias>` syntax which TiDB misparses as a table name.
    @Query(value = "SELECT * FROM payments WHERE order_id = :orderId FOR UPDATE", nativeQuery = true)
    Optional<Payment> findByOrderIdForUpdate(@Param("orderId") Long orderId);
}
