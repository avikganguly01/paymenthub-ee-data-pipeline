package org.mifos.phee.operator.streams.failure;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.eclipse.persistence.exceptions.EclipseLinkException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * Whether a failed import is worth retrying (PHEE-554). Transient: the record is fine and the database isn't (a
 * restart, an exhausted pool, a lock wait timeout, a deadlock). Anything else is permanent: retrying the record won't
 * help.
 */
public final class ImportFailures {

    // MySQL: lock wait timeout exceeded, deadlock found
    private static final Set<Integer> TRANSIENT_MYSQL_ERRORS = Set.of(1205, 1213);
    // PostgreSQL: deadlock detected, lock not available
    private static final Set<String> TRANSIENT_POSTGRES_STATES = Set.of("40P01", "55P03");

    private ImportFailures() {}

    /** Whether any exception in the cause chain (EclipseLink wraps the SQLException) is a transient one. */
    public static boolean isTransient(Throwable failure) {
        // a wrong password (28000) or a missing schema (42000: unknown database) also arrives as a failed connection
        // or transaction, but waiting won't fix it: retried, it would stop every tenant's import for good (review)
        Set<Throwable> checked = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable t = failure; t != null && checked.add(t); t = next(t)) {
            if (t instanceof SQLException sql && sql.getSQLState() != null
                    && (sql.getSQLState().startsWith("28") || "42000".equals(sql.getSQLState()))) {
                return false;
            }
        }
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable t = failure; t != null && seen.add(t); t = next(t)) {
            if (t instanceof TransientDataAccessException || t instanceof RecoverableDataAccessException
                    || t instanceof CannotGetJdbcConnectionException || t instanceof CannotCreateTransactionException
                    || t instanceof SQLTransientException || t instanceof SQLRecoverableException) {
                return true;
            }
            if (t instanceof SQLException sql && isTransientState(sql)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A short description of the failure for logs and dead-letter headers: the exception classes and any SQL state and
     * error code. No messages: a constraint violation's message quotes the record's values.
     */
    public static String describe(Throwable failure) {
        StringBuilder description = new StringBuilder();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable t = failure; t != null && seen.add(t); t = next(t)) {
            if (!description.isEmpty()) {
                description.append(" <- ");
            }
            description.append(t.getClass().getSimpleName());
            if (t instanceof SQLException sql) {
                description.append(" (SQLState ").append(sql.getSQLState()).append(" error ").append(sql.getErrorCode()).append(')');
            }
        }
        return description.toString();
    }

    static boolean isTransientState(SQLException e) {
        String state = e.getSQLState();
        return state != null && (state.startsWith("08") || "40001".equals(state) || TRANSIENT_POSTGRES_STATES.contains(state))
                || TRANSIENT_MYSQL_ERRORS.contains(e.getErrorCode());
    }

    private static Throwable next(Throwable t) {
        if (t instanceof EclipseLinkException eclipseLink && eclipseLink.getInternalException() != null
                && eclipseLink.getInternalException() != t.getCause()) {
            return eclipseLink.getInternalException();
        }
        return t.getCause();
    }
}
