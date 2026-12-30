package com.sid.app.kafka.producer.exception;

import com.sid.app.kafka.producer.constants.KafkaConstants;
import jakarta.validation.ConstraintViolationException;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Central place that maps exceptions to RFC 7807 problem responses with consistent HTTP status
 * codes. Controllers therefore contain no try/catch blocks.
 *
 * <p>The base class already handles the standard Spring MVC exceptions (malformed JSON,
 * unsupported media type, ...) and returns a ProblemDetail for them.
 */
@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    /** Bean validation of a request body failed (400). Lists every failing field. */
    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
                                                                  HttpHeaders headers,
                                                                  HttpStatusCode status,
                                                                  WebRequest request) {
        List<String> errors = ex.getBindingResult().getFieldErrors().stream()
                .map(fieldError -> fieldError.getField() + ": " + fieldError.getDefaultMessage())
                .sorted()
                .toList();

        ProblemDetail problem = problem(HttpStatus.BAD_REQUEST, "Validation failed", "Request validation failed");
        problem.setProperty("errors", errors);
        log.warn("Request validation failed: {}", errors);
        return ResponseEntity.badRequest().body(problem);
    }

    /** Validation of path or query parameters failed (400). */
    @ExceptionHandler(ConstraintViolationException.class)
    public ProblemDetail handleConstraintViolation(ConstraintViolationException ex) {
        List<String> errors = ex.getConstraintViolations().stream()
                .map(violation -> violation.getPropertyPath() + ": " + violation.getMessage())
                .sorted()
                .toList();

        ProblemDetail problem = problem(HttpStatus.BAD_REQUEST, "Validation failed", "Request validation failed");
        problem.setProperty("errors", errors);
        return problem;
    }

    /** Kafka did not accept the record (503, the broker or topic is unavailable). */
    @ExceptionHandler(KafkaPublishException.class)
    public ProblemDetail handlePublishFailure(KafkaPublishException ex) {
        log.error("Kafka publish failed: {}", ex.getMessage(), ex);
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish failed", ex.getMessage());
    }

    /** An AdminClient call failed (502, the upstream system Kafka misbehaved). */
    @ExceptionHandler(KafkaAdminException.class)
    public ProblemDetail handleAdminFailure(KafkaAdminException ex) {
        log.error("Kafka admin operation failed: {}", ex.getMessage(), ex);
        return problem(HttpStatus.BAD_GATEWAY, "Kafka admin operation failed", ex.getMessage());
    }

    @ExceptionHandler(ResourceNotFoundException.class)
    public ProblemDetail handleNotFound(ResourceNotFoundException ex) {
        return problem(HttpStatus.NOT_FOUND, "Resource not found", ex.getMessage());
    }

    @ExceptionHandler(ResourceConflictException.class)
    public ProblemDetail handleConflict(ResourceConflictException ex) {
        return problem(HttpStatus.CONFLICT, "Conflict", ex.getMessage());
    }

    /** The operation is switched off by configuration (403). */
    @ExceptionHandler(OperationNotAllowedException.class)
    public ProblemDetail handleNotAllowed(OperationNotAllowedException ex) {
        return problem(HttpStatus.FORBIDDEN, "Operation disabled", ex.getMessage());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ProblemDetail handleIllegalArgument(IllegalArgumentException ex) {
        return problem(HttpStatus.BAD_REQUEST, "Invalid request", ex.getMessage());
    }

    /** Last resort. The details are logged, the client only gets a generic message. */
    @ExceptionHandler(Exception.class)
    public ProblemDetail handleUnexpected(Exception ex) {
        log.error("Unexpected error", ex);
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, "Internal error",
                "Unexpected error. See logs for correlationId.");
    }

    /** Builds a problem response and adds timestamp and correlation id. */
    private ProblemDetail problem(HttpStatus status, String title, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setTitle(title);
        problem.setType(URI.create("about:blank"));
        problem.setProperty("timestamp", Instant.now().toString());
        problem.setProperty("correlationId", MDC.get(KafkaConstants.MDC_CORRELATION_ID));
        return problem;
    }
}
