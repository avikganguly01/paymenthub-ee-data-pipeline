package org.mifos.phee.operator.streams.failure;

import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Replaces the stream thread when a record has been retried for longer than one poll may last (PHEE-554): the new
 * thread resumes from the last committed offset and retries it again. Any other uncaught exception stops the client,
 * as before, and the health check then fails.
 */
public final class ImportStreamsExceptionHandler implements StreamsUncaughtExceptionHandler {

    private static final Logger logger = LoggerFactory.getLogger(ImportStreamsExceptionHandler.class);

    @Override
    public StreamThreadExceptionResponse handle(Throwable exception) {
        for (Throwable t = exception; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof ImportStalledException stalled) {
                logger.warn("replacing the stream thread: {}", stalled.getMessage());
                return StreamThreadExceptionResponse.REPLACE_THREAD;
            }
        }
        logger.error("stream thread failed; stopping the importer's Kafka Streams client", exception);
        return StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
    }
}
