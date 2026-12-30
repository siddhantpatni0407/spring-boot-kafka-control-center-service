package com.sid.app.kafka.consumer.config;

import java.util.Arrays;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Web configuration for browser clients such as the React management UI.
 *
 * <ul>
 *   <li>CORS: allowed origins come from {@code app.cors.allowed-origins} (comma separated).</li>
 *   <li>Admin protection: state-changing requests under {@code /api/consumer/**} and {@code /api/events/**} (replay) need the admin
 *       credentials, see {@link AdminAccessInterceptor}. Read requests stay open.</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
public class CorsConfig {

    @Bean
    public WebMvcConfigurer webConfigurer(
            @Value("${app.cors.allowed-origins:http://localhost:5173,http://localhost:4173}") String allowedOrigins,
            @Value("${app.security.admin.username:}") String adminUsername,
            @Value("${app.security.admin.password:}") String adminPassword) {
        String[] origins = Arrays.stream(allowedOrigins.split(","))
                .map(String::trim)
                .filter(origin -> !origin.isEmpty())
                .toArray(String[]::new);
        return new WebMvcConfigurer() {
            @Override
            public void addCorsMappings(CorsRegistry registry) {
                registry.addMapping("/api/**")
                        .allowedOrigins(origins)
                        .allowedMethods("GET", "POST", "OPTIONS")
                        .allowedHeaders("Authorization", "Content-Type", "Accept", "X-Correlation-Id")
                        .exposedHeaders("X-Correlation-Id", "Content-Disposition")
                        .maxAge(3600);
            }

            @Override
            public void addInterceptors(InterceptorRegistry registry) {
                registry.addInterceptor(new AdminAccessInterceptor(adminUsername, adminPassword))
                        .addPathPatterns("/api/consumer/**", "/api/events/**");
            }
        };
    }
}
