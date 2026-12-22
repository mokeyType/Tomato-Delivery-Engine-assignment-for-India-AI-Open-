package org.example.tomato.auth;

import org.example.tomato.user.UserRole;

public record AuthenticatedUser(
        Long userId,
        String email,
        UserRole role
) {
    public boolean hasRole(UserRole expected) {
        return this.role == expected;
    }
}
