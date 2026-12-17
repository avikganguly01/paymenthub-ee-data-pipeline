package org.mifos.phee.operator.streams.failure;

/**
 * A record kept failing for a transient reason longer than the importer may hold one poll (PHEE-554). It leaves the
 * stream thread, which is replaced: the new thread resumes from the last committed offset and retries the record
 * again, so nothing is skipped.
 */
public class ImportStalledException extends RuntimeException {

    public ImportStalledException(String key, int attempts, Throwable cause) {
        super("record " + key + " still failing after " + attempts + " attempts: " + ImportFailures.describe(cause), cause);
    }
}
