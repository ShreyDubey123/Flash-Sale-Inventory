package com.flashsale.api.service;

import com.flashsale.api.error.GlobalExceptionHandler.NotFoundException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionSystemException;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Locale;

/**
 * Maps exceptions thrown during the Postgres reservation transaction to deterministic outcomes.
 */
@Component
public class ReservationOutcomeClassifier {

    public enum DbOutcome {
        UQ_ACTIVE_TICKET,
        UQ_ACTIVE_USER,
        EPOCH_MISMATCH,
        SALE_NOT_OPEN,
        SALE_NOT_FOUND,
        AMBIGUOUS_COMMIT,
        DEFINITE_ROLLBACK
    }

    public DbOutcome classify(Throwable ex, boolean insertAttempted) {
        if (hasCause(ex, NotFoundException.class)) {
            return DbOutcome.SALE_NOT_FOUND;
        }
        if (hasCause(ex, SaleNotOpenException.class)) {
            return DbOutcome.SALE_NOT_OPEN;
        }
        if (hasCause(ex, EpochMismatchException.class)) {
            return DbOutcome.EPOCH_MISMATCH;
        }

        DataIntegrityViolationException dive = findCause(ex, DataIntegrityViolationException.class);
        if (dive != null) {
            String msg = fullMessage(dive).toLowerCase(Locale.ROOT);
            if (msg.contains("uq_active_ticket")) {
                return DbOutcome.UQ_ACTIVE_TICKET;
            }
            if (msg.contains("uq_active_user")) {
                return DbOutcome.UQ_ACTIVE_USER;
            }
            return DbOutcome.DEFINITE_ROLLBACK;
        }

        if (insertAttempted && isConnectionOrTimeoutFailure(ex)) {
            return DbOutcome.AMBIGUOUS_COMMIT;
        }
        return DbOutcome.DEFINITE_ROLLBACK;
    }

    private boolean isConnectionOrTimeoutFailure(Throwable ex) {
        if (hasCause(ex, TransactionSystemException.class)
                || hasCause(ex, DataAccessResourceFailureException.class)
                || hasCause(ex, TransientDataAccessResourceException.class)
                || hasCause(ex, QueryTimeoutException.class)
                || hasCause(ex, SQLTransientConnectionException.class)
                || hasCause(ex, SocketException.class)
                || hasCause(ex, SocketTimeoutException.class)
                || hasCause(ex, EOFException.class)
                || hasCause(ex, IOException.class)) {
            return true;
        }
        SQLException sqlEx = findCause(ex, SQLException.class);
        while (sqlEx != null) {
            String state = sqlEx.getSQLState();
            if (state != null && (state.startsWith("08") || "57P01".equals(state) || "57P02".equals(state) || "57P03".equals(state))) {
                return true;
            }
            sqlEx = sqlEx.getNextException();
        }
        return false;
    }

    private static boolean hasCause(Throwable ex, Class<? extends Throwable> type) {
        return findCause(ex, type) != null;
    }

    private static <T extends Throwable> T findCause(Throwable ex, Class<T> type) {
        Throwable cur = ex;
        while (cur != null) {
            if (type.isInstance(cur)) {
                return type.cast(cur);
            }
            cur = cur.getCause();
        }
        return null;
    }

    private static String fullMessage(Throwable ex) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = ex;
        while (cur != null) {
            if (cur.getMessage() != null) {
                sb.append(cur.getMessage()).append(' ');
            }
            cur = cur.getCause();
        }
        return sb.toString();
    }

    public static class SaleNotOpenException extends RuntimeException {
        public SaleNotOpenException(String message) { super(message); }
    }

    public static class EpochMismatchException extends RuntimeException {
        public EpochMismatchException(String message) { super(message); }
    }
}
