package org.example.tomato.rider;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.Optional;

public interface RiderRepository extends JpaRepository<Rider, Long> {

    // Native SQL avoids Hibernate 7's `FOR UPDATE OF <alias>` syntax which TiDB misparses as a table name.
    @Query(value = "SELECT * FROM riders WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Rider> findByIdForUpdate(@Param("id") Long id);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE Rider r
            SET r.reservedCapacity = r.reservedCapacity + 1
            WHERE r.id = :id
              AND (r.occupiedCapacity + r.reservedCapacity) < r.capacity
            """)
    int tryReserveSlot(@Param("id") Long id);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE Rider r
            SET r.reservedCapacity = r.reservedCapacity - 1
            WHERE r.id = :id
              AND r.reservedCapacity > 0
            """)
    int releaseReservedSlot(@Param("id") Long id);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE Rider r
            SET r.reservedCapacity = r.reservedCapacity - 1,
                r.occupiedCapacity = r.occupiedCapacity + 1
            WHERE r.id = :id
              AND r.reservedCapacity > 0
              AND (r.occupiedCapacity + r.reservedCapacity) <= r.capacity
            """)
    int convertReservedToOccupied(@Param("id") Long id);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE Rider r
            SET r.occupiedCapacity = r.occupiedCapacity - 1
            WHERE r.id = :id
              AND r.occupiedCapacity > 0
            """)
    int releaseOccupiedSlot(@Param("id") Long id);

    @Modifying
    @Query("""
            UPDATE Rider r
            SET r.reservedCapacity = 0,
                r.occupiedCapacity = 0
            WHERE r.id IN :riderIds
            """)
    int resetCapacities(@Param("riderIds") Collection<Long> riderIds);
}
