# syntax=docker/dockerfile:1
# Build context is the repository root (see docker-compose.yml) because the services share the parent pom.

# ---- build stage -------------------------------------------------------------
FROM maven:3.9-eclipse-temurin-21-alpine AS build
WORKDIR /workspace
COPY pom.xml ./
COPY kafka-producer-service/pom.xml kafka-producer-service/pom.xml
COPY kafka-consumer-service/pom.xml kafka-consumer-service/pom.xml
COPY kafka-producer-service/src kafka-producer-service/src
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q -pl kafka-producer-service -DskipTests package

# ---- runtime stage -----------------------------------------------------------
FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app
COPY --from=build --chown=app:app /workspace/kafka-producer-service/target/kafka-producer-service.jar app.jar
USER app
EXPOSE 8081
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
HEALTHCHECK --interval=15s --timeout=5s --start-period=45s --retries=5 \
    CMD wget -q -O /dev/null http://localhost:8081/actuator/health || exit 1
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
