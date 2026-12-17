package org.mifos.phee.operator.config.properties;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * What the importer does when a record fails to import (PHEE-554).
 *
 * @param retryTopic
 *            the topic replayed dead letters are imported from, alongside {@code importer.kafka.topic}
 * @param deadLetterTopic
 *            where a record that can never import goes, unchanged, with headers saying why
 * @param initialBackoff
 *            the first wait before a transient failure is retried; it doubles on each attempt
 * @param maxBackoff
 *            the longest wait between attempts
 * @param inPlaceRetryLimit
 *            how long one record is retried in place before the stream thread is replaced. It must stay below the
 *            consumer's {@code max.poll.interval.ms} (5 minutes by default), or the consumer leaves the group.
 * @param unreadyAfter
 *            how long the importer may be retrying before its readiness check fails
 * @param topicRetention
 *            the retention of the retry and dead-letter topics, when the importer creates them
 * @param topicReplicas
 *            the replication factor of those topics, when the importer creates them
 */
@Validated
@ConfigurationProperties(prefix = "importer.failure")
public record ImportFailureProperties(@NotBlank String retryTopic, @NotBlank String deadLetterTopic, @NotNull Duration initialBackoff,
        @NotNull Duration maxBackoff, @NotNull Duration inPlaceRetryLimit, @NotNull Duration unreadyAfter, @NotNull Duration topicRetention,
        @Min(1) int topicReplicas) {

    public ImportFailureProperties {
        // a zero wait would retry a down database in a tight loop (review)
        if (initialBackoff != null && (initialBackoff.isNegative() || initialBackoff.isZero())) {
            throw new IllegalArgumentException("importer.failure.initial-backoff must be positive");
        }
        if (initialBackoff != null && maxBackoff != null && maxBackoff.compareTo(initialBackoff) < 0) {
            throw new IllegalArgumentException("importer.failure.max-backoff must be at least initial-backoff");
        }
    }
}
