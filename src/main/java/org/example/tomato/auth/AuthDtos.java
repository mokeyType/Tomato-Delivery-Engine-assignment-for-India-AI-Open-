package org.example.tomato.auth;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.example.tomato.user.UserRole;

public final class AuthDtos {

    private AuthDtos() {
    }

    public record RegisterRequest(
            @NotBlank(message = "name is required")
            @Size(max = 100, message = "name must be at most 100 characters")
            String name,

            @NotBlank(message = "email is required")
            @Email(message = "email must be valid")
            @Size(max = 255, message = "email must be at most 255 characters")
            String email,

            @NotBlank(message = "password is required")
            @Size(min = 6, max = 128, message = "password must be between 6 and 128 characters")
            String password
    ) {
    }

    public record LoginRequest(
            @NotBlank(message = "email is required")
            @Email(message = "email must be valid")
            String email,

            @NotBlank(message = "password is required")
            String password
    ) {
    }

    public record AuthResponse(
            Long id,
            String name,
            String email,
            UserRole role,
            String token
    ) {
    }
}
