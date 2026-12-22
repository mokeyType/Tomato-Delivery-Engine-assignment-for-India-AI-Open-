package org.example.tomato.common.web;

import jakarta.servlet.FilterChain;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.user.UserRole;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import tools.jackson.databind.ObjectMapper;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class ActorRateLimitFilterTest {

    @AfterEach
    void clearSecurity() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void throttlesSingleActorIndependentlyOfOtherActorsOnSameIp() throws Exception {
        TomatoProperties props = new TomatoProperties();
        props.getRateLimit().setEnabled(true);
        props.getRateLimit().setLocationPerMinute(2);
        ActorRateLimitFilter filter = new ActorRateLimitFilter(props, new ObjectMapper());
        FilterChain chain = mock(FilterChain.class);

        authenticate(101L, UserRole.RIDER);
        for (int i = 0; i < 2; i++) {
            MockHttpServletRequest req = postLocation(101L, "10.0.0.1");
            MockHttpServletResponse res = new MockHttpServletResponse();
            filter.doFilter(req, res, chain);
            assertThat(res.getStatus()).isEqualTo(200);
        }

        // 3rd request from actor 101 exceeds limit -> 429
        MockHttpServletResponse limitedRes = new MockHttpServletResponse();
        filter.doFilter(postLocation(101L, "10.0.0.1"), limitedRes, chain);
        assertThat(limitedRes.getStatus()).isEqualTo(429);
        assertThat(limitedRes.getContentAsString()).contains("RATE_LIMIT_EXCEEDED");

        // Different actor 102 from the EXACT SAME IP is NOT throttled!
        authenticate(102L, UserRole.RIDER);
        MockHttpServletResponse otherActorRes = new MockHttpServletResponse();
        filter.doFilter(postLocation(102L, "10.0.0.1"), otherActorRes, chain);
        assertThat(otherActorRes.getStatus()).isEqualTo(200);

        verify(chain, times(3)).doFilter(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void doesNotRateLimitUnauthenticatedRequestsByIp() throws Exception {
        TomatoProperties props = new TomatoProperties();
        props.getRateLimit().setEnabled(true);
        props.getRateLimit().setGeneralPerMinute(1);
        ActorRateLimitFilter filter = new ActorRateLimitFilter(props, new ObjectMapper());
        FilterChain chain = mock(FilterChain.class);

        for (int i = 0; i < 5; i++) {
            MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/payments/webhook");
            req.setRemoteAddr("10.0.0.1");
            MockHttpServletResponse res = new MockHttpServletResponse();
            filter.doFilter(req, res, chain);
            assertThat(res.getStatus()).isEqualTo(200);
        }
        verify(chain, times(5)).doFilter(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    private void authenticate(Long userId, UserRole role) {
        AuthenticatedUser user = new AuthenticatedUser(userId, "u" + userId + "@test.local", role);
        SecurityContextHolder.getContext().setAuthentication(
                new UsernamePasswordAuthenticationToken(user, null, List.of()));
    }

    private MockHttpServletRequest postLocation(Long riderId, String ip) {
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/riders/" + riderId + "/location");
        req.setRemoteAddr(ip);
        return req;
    }
}
