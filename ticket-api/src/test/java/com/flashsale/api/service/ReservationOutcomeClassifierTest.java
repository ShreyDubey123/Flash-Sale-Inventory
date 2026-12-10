package com.flashsale.api.service;

import com.flashsale.api.error.GlobalExceptionHandler.NotFoundException;
import com.flashsale.api.service.ReservationOutcomeClassifier.DbOutcome;
import com.flashsale.api.service.ReservationOutcomeClassifier.EpochMismatchException;
import com.flashsale.api.service.ReservationOutcomeClassifier.SaleNotOpenException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.transaction.TransactionSystemException;

import java.net.SocketException;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

class ReservationOutcomeClassifierTest {

    private final ReservationOutcomeClassifier classifier = new ReservationOutcomeClassifier();

    @Test
    void classifiesUniqueTicketConstraintAsPhantomTicket() {
        var ex = new DataIntegrityViolationException(
                "duplicate key value violates unique constraint \"uq_active_ticket\"");
        assertThat(classifier.classify(ex, true)).isEqualTo(DbOutcome.UQ_ACTIVE_TICKET);
    }

    @Test
    void classifiesUniqueUserConstraintAsDuplicateUser() {
        var ex = new DataIntegrityViolationException(
                "duplicate key value violates unique constraint \"uq_active_user\"");
        assertThat(classifier.classify(ex, true)).isEqualTo(DbOutcome.UQ_ACTIVE_USER);
    }

    @Test
    void classifiesEpochAndPausedExceptions() {
        assertThat(classifier.classify(new EpochMismatchException("stale"), false))
                .isEqualTo(DbOutcome.EPOCH_MISMATCH);
        assertThat(classifier.classify(new SaleNotOpenException("paused"), false))
                .isEqualTo(DbOutcome.SALE_NOT_OPEN);
        assertThat(classifier.classify(new NotFoundException("missing"), false))
                .isEqualTo(DbOutcome.SALE_NOT_FOUND);
    }

    @Test
    void classifiesConnectionResetDuringCommitAsAmbiguousCommit() {
        var socketReset = new TransactionSystemException("Could not commit JDBC transaction",
                new SQLException("An I/O error occurred while sending to the backend.", "08006",
                        new SocketException("Connection reset")));
        assertThat(classifier.classify(socketReset, true)).isEqualTo(DbOutcome.AMBIGUOUS_COMMIT);

        var timeout = new QueryTimeoutException("Statement timed out");
        assertThat(classifier.classify(timeout, true)).isEqualTo(DbOutcome.AMBIGUOUS_COMMIT);
    }

    @Test
    void classifiesConnectionFailureBeforeInsertAsDefiniteRollback() {
        var ex = new DataAccessResourceFailureException("Pool exhausted");
        assertThat(classifier.classify(ex, false)).isEqualTo(DbOutcome.DEFINITE_ROLLBACK);
    }
}
