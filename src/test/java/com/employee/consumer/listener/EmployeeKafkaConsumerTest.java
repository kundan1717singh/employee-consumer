package com.employee.consumer.listener;

import com.employee.consumer.model.EmployeeEventAudit;
import com.employee.consumer.service.EmployeeProcessingService;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

@ExtendWith(MockitoExtension.class)
class EmployeeKafkaConsumerTest {

    @Mock
    private EmployeeProcessingService processingService;

    @Mock
    private Acknowledgment acknowledgment;

    @Captor
    private ArgumentCaptor<List<EmployeeEventAudit>> auditCaptor;

    private EmployeeKafkaConsumer consumer;

    private static final String TOPIC =
            "employee_create_event";

    @BeforeEach
    void setUp() {

        consumer = new EmployeeKafkaConsumer(
                new ObjectMapper(),
                processingService
        );
    }

    private String createValidPayload(long employeeId) {

        return """
                {
                    "eventId": "EMPLOYEE_CREATED-%d",
                    "batchId": "batch-001",
                    "eventType": "EMPLOYEE_CREATED",
                    "timestamp": "2026-12-13T10:00:00Z",
                    "employee": {
                        "employeeId": %d,
                        "name": "Rahul",
                        "age": 30,
                        "department": "IT",
                        "designation": "Developer",
                        "salary": 85000
                    }
                }
                """.formatted(employeeId, employeeId);
    }

    private ConsumerRecord<String, String> createRecord(
            String key, String payload, long offset) {

        return new ConsumerRecord<>(
                TOPIC,
                0,
                offset,
                key,
                payload
        );
    }

    private ConsumerRecord<String, String> validRecord(
            long employeeId, long offset) {

        return createRecord(
                String.valueOf(employeeId),
                createValidPayload(employeeId),
                offset
        );
    }

    private void assertInvalidEvent(String key, String payload) {

        var record = createRecord(key, payload, 0);

        BatchListenerFailedException exception = assertThrows(
                BatchListenerFailedException.class,
                () -> consumer.consume(
                        List.of(record),
                        acknowledgment
                )
        );

        assertInstanceOf(
                IllegalArgumentException.class,
                exception.getCause()
        );

        assertSame(record, exception.getRecord());

        verifyNoInteractions(processingService);
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldConsumeSingleValidRecord() {

        consumer.consume(
                List.of(validRecord(101, 0)),
                acknowledgment
        );

        verify(processingService)
                .processBatch(auditCaptor.capture());

        var audits = auditCaptor.getValue();

        assertEquals(1, audits.size());

        assertEquals(
                101L,
                audits.getFirst().event().employee().employeeId()
        );

        assertEquals(
                "EMPLOYEE_CREATED-101",
                audits.getFirst().event().eventId()
        );

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldConsumeMultipleValidRecords() {

        consumer.consume(
                List.of(
                        validRecord(101, 0),
                        validRecord(102, 1),
                        validRecord(103, 2)
                ),
                acknowledgment
        );

        verify(processingService)
                .processBatch(auditCaptor.capture());

        var audits = auditCaptor.getValue();

        assertEquals(3, audits.size());

        assertEquals(
                101L,
                audits.get(0).event().employee().employeeId()
        );

        assertEquals(
                102L,
                audits.get(1).event().employee().employeeId()
        );

        assertEquals(
                103L,
                audits.get(2).event().employee().employeeId()
        );

        verify(acknowledgment, times(1)).acknowledge();
    }

    @Test
    void shouldPreserveKafkaMetadataInAudit() {

        var record = new ConsumerRecord<>(
                TOPIC,
                2,
                150L,
                "101",
                createValidPayload(101)
        );

        consumer.consume(
                List.of(record),
                acknowledgment
        );

        verify(processingService)
                .processBatch(auditCaptor.capture());

        var audit = auditCaptor.getValue().getFirst();

        var expectedAudit = new EmployeeEventAudit(
                audit.event(),
                TOPIC,
                2,
                150L,
                "PROCESSED"
        );

        assertEquals(expectedAudit, audit);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldHandleEmptyBatch() {

        consumer.consume(List.of(), acknowledgment);

        verify(processingService)
                .processBatch(List.of());

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldRejectMalformedJson() {

        var record = createRecord(
                "101",
                "{invalid-json}",
                0
        );

        BatchListenerFailedException exception = assertThrows(
                BatchListenerFailedException.class,
                () -> consumer.consume(
                        List.of(record),
                        acknowledgment
                )
        );

        assertInstanceOf(
                JacksonException.class,
                exception.getCause()
        );

        assertSame(record, exception.getRecord());

        verifyNoInteractions(processingService);
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldRejectMissingEventId() {

        String payload = createValidPayload(101)
                .replace(
                        "\"eventId\": \"EMPLOYEE_CREATED-101\"",
                        "\"eventId\": null"
                );

        assertInvalidEvent("101", payload);
    }

    @Test
    void shouldRejectMissingEmployee() {

        String payload = """
                {
                    "eventId": "EMPLOYEE_CREATED-101",
                    "batchId": "batch-001",
                    "eventType": "EMPLOYEE_CREATED",
                    "timestamp": "2026-12-13T10:00:00Z",
                    "employee": null
                }
                """;

        assertInvalidEvent("101", payload);
    }

    @Test
    void shouldRejectMissingEmployeeId() {

        String payload = createValidPayload(101)
                .replace(
                        "\"employeeId\": 101",
                        "\"employeeId\": null"
                );

        assertInvalidEvent("101", payload);
    }

    @Test
    void shouldRejectMissingEmployeeName() {

        String payload = createValidPayload(101)
                .replace(
                        "\"name\": \"Rahul\"",
                        "\"name\": null"
                );

        assertInvalidEvent("101", payload);
    }

    @Test
    void shouldRejectInvalidEventType() {

        String payload = createValidPayload(101)
                .replace(
                        "\"eventType\": \"EMPLOYEE_CREATED\"",
                        "\"eventType\": \"EMPLOYEE_DELETED\""
                );

        assertInvalidEvent("101", payload);
    }

    @Test
    void shouldRejectMismatchedKafkaKey() {

        assertInvalidEvent(
                "999",
                createValidPayload(101)
        );
    }

    @Test
    void shouldPersistValidRecordsBeforeInvalidRecord() {

        var validRecord1 = validRecord(101, 0);
        var validRecord2 = validRecord(102, 1);

        var invalidRecord = createRecord(
                "103",
                "{invalid-json}",
                2
        );

        var remainingRecord = validRecord(104, 3);

        BatchListenerFailedException exception = assertThrows(
                BatchListenerFailedException.class,
                () -> consumer.consume(
                        List.of(
                                validRecord1,
                                validRecord2,
                                invalidRecord,
                                remainingRecord
                        ),
                        acknowledgment
                )
        );

        assertSame(
                invalidRecord,
                exception.getRecord()
        );

        verify(processingService, times(1))
                .processBatch(auditCaptor.capture());

        var audits = auditCaptor.getValue();

        assertEquals(2, audits.size());

        assertEquals(
                101L,
                audits.get(0).event().employee().employeeId()
        );

        assertEquals(
                102L,
                audits.get(1).event().employee().employeeId()
        );

        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldNotAcknowledgeWhenDatabaseFails() {

        RuntimeException databaseException =
                new RuntimeException("Database unavailable");

        doThrow(databaseException)
                .when(processingService)
                .processBatch(anyList());

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> consumer.consume(
                        List.of(validRecord(101, 0)),
                        acknowledgment
                )
        );

        assertSame(databaseException, exception);

        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldAcknowledgeOnlyAfterSuccessfulProcessing() {

        consumer.consume(
                List.of(validRecord(101, 0)),
                acknowledgment
        );

        InOrder inOrder = inOrder(
                processingService,
                acknowledgment
        );

        inOrder.verify(processingService)
                .processBatch(anyList());

        inOrder.verify(acknowledgment)
                .acknowledge();

        inOrder.verifyNoMoreInteractions();
    }
}