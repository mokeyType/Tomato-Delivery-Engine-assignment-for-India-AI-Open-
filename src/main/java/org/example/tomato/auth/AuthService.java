package org.example.tomato.auth;

import lombok.RequiredArgsConstructor;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.user.User;
import org.example.tomato.user.UserRepository;
import org.example.tomato.user.UserRole;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Locale;

@Service
@RequiredArgsConstructor
public class AuthService {

    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtService jwtService;

    @Transactional
    public AuthDtos.AuthResponse registerCustomer(AuthDtos.RegisterRequest request) {
        String email = normalizeEmail(request.email());
        if (userRepository.existsByEmailIgnoreCase(email)) {
            throw ApiException.conflict("EMAIL_ALREADY_EXISTS", "An account with this email already exists.");
        }
        String hash = passwordEncoder.encode(request.password());
        User user = new User(request.name().trim(), email, hash, UserRole.CUSTOMER);
        try {
            user = userRepository.saveAndFlush(user);
        } catch (DataIntegrityViolationException ex) {
            throw ApiException.conflict("EMAIL_ALREADY_EXISTS", "An account with this email already exists.");
        }
        String token = jwtService.issueToken(user.getId(), user.getEmail(), user.getRole());
        return new AuthDtos.AuthResponse(user.getId(), user.getName(), user.getEmail(), user.getRole(), token);
    }

    @Transactional(readOnly = true)
    public AuthDtos.AuthResponse login(AuthDtos.LoginRequest request) {
        String email = normalizeEmail(request.email());
        User user = userRepository.findByEmailIgnoreCase(email)
                .orElseThrow(() -> ApiException.unauthorized("INVALID_CREDENTIALS", "Invalid email or password."));
        if (!user.isActive() || !passwordEncoder.matches(request.password(), user.getPasswordHash())) {
            throw ApiException.unauthorized("INVALID_CREDENTIALS", "Invalid email or password.");
        }
        String token = jwtService.issueToken(user.getId(), user.getEmail(), user.getRole());
        return new AuthDtos.AuthResponse(user.getId(), user.getName(), user.getEmail(), user.getRole(), token);
    }

    public static String normalizeEmail(String email) {
        return email.trim().toLowerCase(Locale.ROOT);
    }
}
