package org.example.tomato.rider;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.example.tomato.user.User;

import java.time.Instant;

@Entity
@Table(name = "riders")
@Getter
@Setter
@NoArgsConstructor
public class Rider {

    @Id
    private Long id;

    @OneToOne(fetch = FetchType.LAZY, optional = false)
    @MapsId
    @JoinColumn(name = "id")
    private User user;

    @Column(nullable = false)
    private int capacity = 2;

    @Column(name = "occupied_capacity", nullable = false)
    private int occupiedCapacity = 0;

    @Column(name = "reserved_capacity", nullable = false)
    private int reservedCapacity = 0;

    @Column(name = "created_at", nullable = false, updatable = false, insertable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;

    public Rider(User user, int capacity) {
        this.user = user;
        this.capacity = capacity;
        this.occupiedCapacity = 0;
        this.reservedCapacity = 0;
    }
}
