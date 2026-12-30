package com.sid.app.kafka.producer.kafka;

import com.sid.app.kafka.producer.config.AppKafkaProperties;
import com.sid.app.kafka.producer.exception.KafkaAdminException;
import com.sid.app.kafka.producer.exception.ResourceConflictException;
import com.sid.app.kafka.producer.exception.ResourceNotFoundException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Component;

/**
 * Waits for the {@link KafkaFuture}s returned by the AdminClient and translates Kafka errors
 * into the application's own exception types, so controllers never see raw Kafka exceptions.
 */
@Component
public class AdminCalls {

    private final long timeoutMs;

    public AdminCalls(AppKafkaProperties properties) {
        this.timeoutMs = properties.admin().requestTimeoutMs();
    }

    /**
     * Blocks until the future completes.
     *
     * @param future AdminClient result
     * @param action human readable description used in error messages
     */
    public <T> T await(KafkaFuture<T> future, String action) {
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaAdminException(action + " was interrupted", e);
        } catch (TimeoutException e) {
            throw new KafkaAdminException(
                    action + " timed out after " + timeoutMs + " ms. Is the broker reachable?", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw translate(cause, action);
        }
    }

    /** Maps a Kafka error to the matching application exception (which maps to an HTTP status). */
    private RuntimeException translate(Throwable cause, String action) {
        if (cause instanceof TopicExistsException) {
            return new ResourceConflictException("Topic already exists");
        }
        if (cause instanceof UnknownTopicOrPartitionException || cause instanceof GroupIdNotFoundException) {
            return new ResourceNotFoundException("Not found: " + cause.getMessage());
        }
        if (cause instanceof GroupNotEmptyException || cause instanceof UnknownMemberIdException) {
            return new ResourceConflictException("The consumer group still has active members. "
                    + "Stop its consumers first, then retry.");
        }
        if (cause instanceof InvalidConfigurationException || cause instanceof InvalidRequestException) {
            return new IllegalArgumentException(cause.getMessage());
        }
        if (cause instanceof InvalidReplicationFactorException
                || cause instanceof InvalidPartitionsException
                || cause instanceof InvalidTopicException) {
            return new IllegalArgumentException(cause.getMessage());
        }
        return new KafkaAdminException(action + " failed: " + cause.getMessage(), cause);
    }
}
