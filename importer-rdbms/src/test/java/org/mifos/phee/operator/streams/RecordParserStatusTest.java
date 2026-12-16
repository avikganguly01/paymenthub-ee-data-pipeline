package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.mifos.phee.operator.entity.transfer.TransferStatus;
import org.junit.jupiter.api.Test;

/**
 * PHEE-477: the status a transfer flow's process events imply, including UNKNOWN when the payer flow can't learn the
 * switch's outcome, and EXCEPTION when booking or releasing the payer's funds failed; both wait for an operator.
 */
class RecordParserStatusTest {

    @Test
    void endEventCompletingIsCompleted() {
        assertEquals(TransferStatus.COMPLETED, RecordParser.transferStatusFor("END_EVENT", "ELEMENT_COMPLETED", "EndEvent_1y60c95"));
    }

    @Test
    void failedEndEventIsFailed() {
        assertEquals(TransferStatus.FAILED,
                RecordParser.transferStatusFor("END_EVENT", "ELEMENT_COMPLETED", "EndEvent_Failed_Rejected"));
    }

    @Test
    void statusUnknownEventActivatingIsUnknown() {
        assertEquals(TransferStatus.UNKNOWN,
                RecordParser.transferStatusFor("INTERMEDIATE_THROW_EVENT", "ELEMENT_ACTIVATED", "Event_TransferStatusUnknown"));
    }

    @Test
    void bookOrReleaseFailureWaitingForAnOperatorIsException() {
        assertEquals(TransferStatus.EXCEPTION,
                RecordParser.transferStatusFor("INTERMEDIATE_THROW_EVENT", "ELEMENT_ACTIVATED", "Event_BookFailedStatusException"));
        assertEquals(TransferStatus.EXCEPTION,
                RecordParser.transferStatusFor("INTERMEDIATE_THROW_EVENT", "ELEMENT_ACTIVATED", "Event_ReleaseFailedStatusException"));
    }

    @Test
    void otherEventsImplyNoStatus() {
        assertNull(RecordParser.transferStatusFor("INTERMEDIATE_THROW_EVENT", "ELEMENT_COMPLETED", "Event_TransferStatusUnknown"));
        assertNull(RecordParser.transferStatusFor("SERVICE_TASK", "ELEMENT_ACTIVATED", "Task_QueryTransferStatus"));
        assertNull(RecordParser.transferStatusFor("END_EVENT", "ELEMENT_ACTIVATED", "EndEvent_Failed_Rejected"));
        assertNull(RecordParser.transferStatusFor("SERVICE_TASK", "ELEMENT_ACTIVATED", null));
    }
}
