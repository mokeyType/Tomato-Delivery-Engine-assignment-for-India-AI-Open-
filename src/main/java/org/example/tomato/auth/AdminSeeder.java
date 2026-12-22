package org.example.tomato.auth;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.user.User;
import org.example.tomato.user.UserRepository;
import org.example.tomato.user.UserRole;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

@Slf4j
@Component
@RequiredArgsConstructor
public class AdminSeeder implements ApplicationRunner {

    private final TomatoProperties properties;
    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;

    @Override
    @Transactional
    public void run(ApplicationArguments args) {
        String email = properties.getAdmin().getEmail();
        String password = properties.getAdmin().getPassword();
        if (!StringUtils.hasText(email) || !StringUtils.hasText(password)) {
            return;
        }
        String normalized = AuthService.normalizeEmail(email);
        if (userRepository.existsByEmailIgnoreCase(normalized)) {
            return;
        }
        User admin = new User(
                properties.getAdmin().getName(),
                normalized,
                passwordEncoder.encode(password),
                UserRole.ADMIN
        );
        userRepository.save(admin);
        log.info("Seeded ADMIN account for {}", normalized);
    }
}
