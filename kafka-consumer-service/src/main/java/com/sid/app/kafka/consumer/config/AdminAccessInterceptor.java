package com.sid.app.kafka.consumer.config;

import com.sid.app.kafka.consumer.exception.AdminAccessException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Protects state-changing requests (anything except GET, HEAD, OPTIONS) with HTTP Basic credentials.
 *
 * <p>The consumer service has no Spring Security. This small interceptor guards only the listener
 * control API. Credentials are the same variables as the producer admin API
 * ({@code KAFKA_ADMIN_USERNAME}, {@code KAFKA_ADMIN_PASSWORD}). Without them every control call is
 * refused, so the endpoints are never open by accident. No {@code WWW-Authenticate} header is sent,
 * so browsers do not open a login popup.
 */
public class AdminAccessInterceptor implements HandlerInterceptor {

    private static final Set<String> SAFE_METHODS = Set.of("GET", "HEAD", "OPTIONS");

    private final byte[] username;
    private final byte[] password;

    public AdminAccessInterceptor(String username, String password) {
        this.username = username == null ? new byte[0] : username.getBytes(StandardCharsets.UTF_8);
        this.password = password == null ? new byte[0] : password.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (SAFE_METHODS.contains(request.getMethod())) {
            return true;
        }
        if (username.length == 0 || password.length == 0) {
            throw new AdminAccessException(HttpStatus.FORBIDDEN,
                    "Admin operations are disabled. Set KAFKA_ADMIN_USERNAME and KAFKA_ADMIN_PASSWORD "
                            + "on the consumer service to enable them.");
        }
        String header = request.getHeader("Authorization");
        if (header == null || !header.regionMatches(true, 0, "Basic ", 0, 6)) {
            throw new AdminAccessException(HttpStatus.UNAUTHORIZED, "Admin credentials are required.");
        }
        String[] credentials;
        try {
            String decoded = new String(Base64.getDecoder().decode(header.substring(6).trim()), StandardCharsets.UTF_8);
            credentials = decoded.split(":", 2);
        } catch (IllegalArgumentException e) {
            throw new AdminAccessException(HttpStatus.UNAUTHORIZED, "Malformed Authorization header.");
        }
        if (credentials.length != 2 || !matches(credentials[0], username) | !matches(credentials[1], password)) {
            throw new AdminAccessException(HttpStatus.UNAUTHORIZED, "Invalid admin credentials.");
        }
        return true;
    }

    /** Constant time comparison, so response timing does not reveal how much of a value matched. */
    private static boolean matches(String candidate, byte[] expected) {
        return MessageDigest.isEqual(candidate.getBytes(StandardCharsets.UTF_8), expected);
    }
}
