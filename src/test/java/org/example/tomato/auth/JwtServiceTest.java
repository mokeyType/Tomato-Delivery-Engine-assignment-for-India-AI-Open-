package org.example.tomato.auth;

import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.user.UserRole;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class JwtServiceTest {

    private JwtService jwtService;

    @BeforeEach
    void setUp() {
        TomatoProperties props = new TomatoProperties();
        props.getJwt().setSecret("unit-test-secret-that-is-well-over-32-bytes-long");
        props.getJwt().setExpirationSeconds(3600);
        jwtService = new JwtService(props);
    }

    @Test
    void issuesAndParsesValidToken() {
        String token = jwtService.issueToken(42L, "rider@tomato.test", UserRole.RIDER);
        Optional<AuthenticatedUser> parsed = jwtService.parseToken(token);

        assertThat(parsed).isPresent();
        assertThat(parsed.get().userId()).isEqualTo(42L);
        assertThat(parsed.get().email()).isEqualTo("rider@tomato.test");
        assertThat(parsed.get().role()).isEqualTo(UserRole.RIDER);
    }

    @Test
    void rejectsTamperedToken() {
        String token = jwtService.issueToken(42L, "rider@tomato.test", UserRole.RIDER);
        assertThat(jwtService.parseToken(token + "tampered")).isEmpty();
        assertThat(jwtService.parseToken("not.a.jwt")).isEmpty();
    }
}
