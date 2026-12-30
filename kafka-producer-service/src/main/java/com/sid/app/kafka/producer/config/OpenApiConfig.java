package com.sid.app.kafka.producer.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Swagger / OpenAPI metadata. Declares HTTP Basic as the security scheme so the "Authorize"
 * button in Swagger UI can be used for the management API.
 */
@Configuration(proxyBeanMethods = false)
public class OpenApiConfig {

    private static final String BASIC_AUTH = "basicAuth";

    @Bean
    public OpenAPI openApi() {
        Info info = new Info()
                .title("Kafka Producer Service")
                .description("Publishes order events to Kafka and exposes a Kafka management API "
                        + "(/api/kafka/**, HTTP Basic protected).")
                .version("1.0.0");

        SecurityScheme basicScheme = new SecurityScheme()
                .type(SecurityScheme.Type.HTTP)
                .scheme("basic");

        return new OpenAPI()
                .info(info)
                .components(new Components().addSecuritySchemes(BASIC_AUTH, basicScheme))
                .addSecurityItem(new SecurityRequirement().addList(BASIC_AUTH));
    }
}
