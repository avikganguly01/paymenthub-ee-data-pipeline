package org.mifos.phee.operator.streams.failure;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Whether the importer is waiting for a database, and how many records it has retried and dead-lettered (PHEE-554).
 * The readiness check reads it. A replaced stream thread keeps the time the retries started, so the wait is measured
 * across replacements.
 */
@Component
public class ImportRetryState {

    private final Clock clock;
    private volatile Instant retryingSince;
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();

    @Autowired
    public ImportRetryState() {
        this(Clock.systemUTC());
    }

    public ImportRetryState(Clock clock) {
        this.clock = clock;
    }

    void retrying() {
        if (retryingSince == null) {
            retryingSince = clock.instant();
        }
        retries.incrementAndGet();
    }

    void imported() {
        retryingSince = null;
    }

    void deadLettered() {
        retryingSince = null;
        deadLettered.incrementAndGet();
    }

    /** How long the importer has been retrying the record it's on; zero if it isn't retrying. */
    public Duration retryingFor() {
        Instant since = retryingSince;
        return since == null ? Duration.ZERO : Duration.between(since, clock.instant());
    }

    /** Transient failures retried since the importer started. */
    public long retries() {
        return retries.get();
    }

    /** Records sent to the dead-letter topic since the importer started. */
    public long deadLetteredCount() {
        return deadLettered.get();
    }
}
