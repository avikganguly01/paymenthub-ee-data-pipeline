package org.mifos.phee.operator.streams.failure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.sql.SQLTransientConnectionException;
import org.eclipse.persistence.exceptions.DatabaseException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.jpa.JpaSystemException;
import org.springframework.transaction.CannotCreateTransactionException;

/** PHEE-554: which failures are retried (the database) and which are dead-lettered (the record). */
class ImportFailuresTest {

    @Test
    void aDatabaseThatIsDownOrBusyIsTransientThroughTheWrappers() {
        assertTrue(ImportFailures.isTransient(new CannotCreateTransactionException("no connection")));
        assertTrue(ImportFailures.isTransient(new JpaSystemException(new RuntimeException(new SQLTransientConnectionException("pool")))));
        // EclipseLink wraps the driver's exception
        assertTrue(ImportFailures.isTransient(new JpaSystemException(DatabaseException.sqlException(new SQLException("gone", "08S01", 0)))));
        assertTrue(ImportFailures.isTransient(new SQLException("lock wait timeout", "HY000", 1205)));
        assertTrue(ImportFailures.isTransient(new SQLException("deadlock", "40001", 1213)));
    }

    @Test
    void aPostgresDeadlockOrLockTimeoutIsTransient() {
        assertTrue(ImportFailures.isTransient(new SQLException("deadlock detected", "40P01")));
        assertTrue(ImportFailures.isTransient(new SQLException("could not obtain lock", "55P03")));
        assertTrue(ImportFailures.isTransient(new RuntimeException(new SQLException("deadlock detected", "40P01"))));
        assertFalse(ImportFailures.isTransient(new SQLException("duplicate key value", "23505")));
    }

    @Test
    void aRecordThatCantImportIsPermanent() {
        assertFalse(ImportFailures.isTransient(new DataIntegrityViolationException("duplicate",
                new SQLIntegrityConstraintViolationException("Duplicate entry 'x'", "23000", 1062))));
        assertFalse(ImportFailures.isTransient(new IllegalStateException("No database is configured for tenant nobank")));
        assertFalse(ImportFailures.isTransient(new SQLException("unknown column", "42S22", 1054)));
        assertFalse(ImportFailures.isTransient(null));
        // a failed connection that waiting won't fix: wrong password, unknown database
        assertFalse(ImportFailures.isTransient(new CannotCreateTransactionException("no connection",
                DatabaseException.sqlException(new SQLException("Access denied", "28000", 1045)))));
        assertFalse(ImportFailures.isTransient(new CannotCreateTransactionException("no connection",
                DatabaseException.sqlException(new SQLException("Unknown database", "42000", 1049)))));
    }

    @Test
    void theDescriptionNamesTheExceptionsAndSqlStateButNotTheMessage() {
        String description = ImportFailures.describe(new DataIntegrityViolationException("Duplicate entry 'payee-123'",
                new SQLIntegrityConstraintViolationException("Duplicate entry 'payee-123'", "23000", 1062)));

        assertEquals("DataIntegrityViolationException <- SQLIntegrityConstraintViolationException (SQLState 23000 error 1062)", description);
    }
}
