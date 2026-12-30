package com.sid.app.kafka.producer.config;

import com.sid.app.kafka.producer.constants.KafkaConstants;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Reads the {@code X-Correlation-Id} request header (or generates one), stores it in the
 * logging MDC and echoes it back to the caller.
 *
 * <p>The same id is written into the Kafka event and the Kafka headers, so one request can be
 * followed through both services in the logs.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CorrelationIdFilter extends OncePerRequestFilter {

    private static final int MAX_LENGTH = 64;
    private static final String ALLOWED_CHARACTERS = "[A-Za-z0-9._\\-]+";

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String correlationId = sanitize(request.getHeader(KafkaConstants.CORRELATION_ID_HEADER));

        MDC.put(KafkaConstants.MDC_CORRELATION_ID, correlationId);
        response.setHeader(KafkaConstants.CORRELATION_ID_HEADER, correlationId);
        try {
            filterChain.doFilter(request, response);
        } finally {
            // Always clean up: servlet threads are reused for other requests.
            MDC.remove(KafkaConstants.MDC_CORRELATION_ID);
        }
    }

    /**
     * Accepts the caller's id only if it is short and uses safe characters. Anything else is
     * replaced by a new UUID, which prevents log injection through the header.
     */
    private String sanitize(String candidate) {
        boolean usable = candidate != null
                && !candidate.isBlank()
                && candidate.length() <= MAX_LENGTH
                && candidate.matches(ALLOWED_CHARACTERS);
        return usable ? candidate : UUID.randomUUID().toString();
    }
}
