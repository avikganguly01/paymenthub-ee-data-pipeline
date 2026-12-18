package org.mifos.phee.operator.streams.failure;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.SQLTransientConnectionException;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.junit.jupiter.api.Test;

/** PHEE-554: a stalled import replaces the thread; anything else still stops the client. */
class ImportStreamsExceptionHandlerTest {

    private final ImportStreamsExceptionHandler handler = new ImportStreamsExceptionHandler();

    @Test
    void aStalledImportReplacesTheThread() {
        StreamsException wrapped = new StreamsException(new ImportStalledException("1-10", 9, new SQLTransientConnectionException("down")));

        assertEquals(StreamThreadExceptionResponse.REPLACE_THREAD, handler.handle(wrapped));
    }

    @Test
    void anyOtherFailureStopsTheClient() {
        assertEquals(StreamThreadExceptionResponse.SHUTDOWN_CLIENT, handler.handle(new StreamsException(new IllegalStateException("bug"))));
    }
}
