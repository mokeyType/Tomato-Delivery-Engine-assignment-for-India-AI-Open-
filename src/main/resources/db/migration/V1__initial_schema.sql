-- Tomato Backend — Initial Schema (MySQL 8.0.16+ InnoDB, UTC)
-- Authoritative 9 core tables from Tomato_Database_Schema_Final.md

CREATE TABLE users (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(255) NOT NULL UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    role VARCHAR(20) NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CHECK (role IN ('CUSTOMER','RESTAURANT','RIDER','ADMIN'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE restaurants (
    id BIGINT PRIMARY KEY,
    name VARCHAR(150) NOT NULL,
    latitude DECIMAL(9,6) NOT NULL,
    longitude DECIMAL(9,6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    FOREIGN KEY (id) REFERENCES users(id),
    CHECK (latitude BETWEEN -85.051128 AND 85.051128),
    CHECK (longitude BETWEEN -180 AND 180)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE riders (
    id BIGINT PRIMARY KEY,
    capacity INT NOT NULL DEFAULT 2,
    occupied_capacity INT NOT NULL DEFAULT 0,
    reserved_capacity INT NOT NULL DEFAULT 0,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    FOREIGN KEY (id) REFERENCES users(id),
    CHECK (capacity > 0 AND occupied_capacity >= 0 AND reserved_capacity >= 0
           AND occupied_capacity + reserved_capacity <= capacity)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE orders (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    restaurant_id BIGINT NOT NULL,
    total DECIMAL(12,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PLACED',
    delivery_latitude DECIMAL(9,6) NOT NULL,
    delivery_longitude DECIMAL(9,6) NOT NULL,
    pickup_latitude DECIMAL(9,6) NOT NULL,
    pickup_longitude DECIMAL(9,6) NOT NULL,
    idempotency_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    request_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    dispatch_state VARCHAR(20) NOT NULL DEFAULT 'NOT_READY',
    next_dispatch_at DATETIME(6) NULL,
    accepted_at DATETIME(6) NULL,
    ready_at DATETIME(6) NULL,
    picked_up_at DATETIME(6) NULL,
    delivered_at DATETIME(6) NULL,
    cancelled_at DATETIME(6) NULL,
    cancellation_reason VARCHAR(255) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    FOREIGN KEY (customer_id) REFERENCES users(id),
    FOREIGN KEY (restaurant_id) REFERENCES restaurants(id),
    UNIQUE KEY uk_order_idempotency (customer_id, idempotency_key),
    INDEX ix_customer_orders (customer_id, created_at),
    INDEX ix_restaurant_orders (restaurant_id, status, created_at),
    INDEX ix_dispatch_waiting (dispatch_state, status, next_dispatch_at, ready_at, id),
    INDEX ix_ready_fifo (dispatch_state, status, ready_at, id),
    CHECK (total > 0),
    CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
    CHECK (dispatch_state IN ('NOT_READY','WAITING','OFFERED','ASSIGNED','CLOSED')),
    CHECK (delivery_latitude BETWEEN -85.051128 AND 85.051128),
    CHECK (delivery_longitude BETWEEN -180 AND 180),
    CHECK (pickup_latitude BETWEEN -85.051128 AND 85.051128),
    CHECK (pickup_longitude BETWEEN -180 AND 180)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE payments (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL UNIQUE,
    amount DECIMAL(12,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    paid_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    FOREIGN KEY (order_id) REFERENCES orders(id),
    CHECK (amount > 0),
    CHECK (status IN ('PENDING','SUCCEEDED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE payment_events (
    event_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY,
    payment_id BIGINT NOT NULL,
    event_type VARCHAR(80) NOT NULL,
    payload_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    signature_timestamp BIGINT NOT NULL,
    processed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    FOREIGN KEY (payment_id) REFERENCES payments(id),
    INDEX ix_payment_events_payment (payment_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE offers (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    rider_id BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    expires_at DATETIME(6) NOT NULL,
    resolved_at DATETIME(6) NULL,
    resolution_reason VARCHAR(100) NULL,
    pending_order_id BIGINT GENERATED ALWAYS AS
        (CASE WHEN status='PENDING' THEN order_id ELSE NULL END) STORED,
    FOREIGN KEY (order_id) REFERENCES orders(id),
    FOREIGN KEY (rider_id) REFERENCES riders(id),
    UNIQUE KEY uk_pending_order (pending_order_id),
    INDEX ix_offer_expiry (status, expires_at, id),
    INDEX ix_rider_offers (rider_id, status, expires_at),
    INDEX ix_order_attempts (order_id, rider_id, created_at),
    CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','CANCELLED')),
    CHECK (expires_at > created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE assignments (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    rider_id BIGINT NOT NULL,
    offer_id BIGINT NOT NULL UNIQUE,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    assigned_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    ended_at DATETIME(6) NULL,
    end_reason VARCHAR(100) NULL,
    active_order_id BIGINT GENERATED ALWAYS AS
        (CASE WHEN status='ACTIVE' THEN order_id ELSE NULL END) STORED,
    FOREIGN KEY (order_id) REFERENCES orders(id),
    FOREIGN KEY (rider_id) REFERENCES riders(id),
    FOREIGN KEY (offer_id) REFERENCES offers(id),
    UNIQUE KEY uk_active_order (active_order_id),
    INDEX ix_rider_assignments (rider_id, status),
    INDEX ix_order_assignments (order_id, assigned_at),
    CHECK (status IN ('ACTIVE','COMPLETED','REVOKED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE outbox_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    aggregate_type VARCHAR(40) NOT NULL,
    aggregate_id BIGINT NOT NULL,
    event_type VARCHAR(80) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    attempts INT NOT NULL DEFAULT 0,
    available_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    claim_token CHAR(36) NULL,
    lease_until DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at DATETIME(6) NULL,
    last_error VARCHAR(500) NULL,
    INDEX ix_outbox_poll (status, available_at, id),
    INDEX ix_outbox_lease (status, lease_until),
    CHECK (status IN ('PENDING','PROCESSING','PUBLISHED')),
    CHECK (attempts >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
