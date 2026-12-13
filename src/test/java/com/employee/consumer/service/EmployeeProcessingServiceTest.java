package com.employee.consumer.service;

import com.employee.consumer.model.Employee;
import com.employee.consumer.model.EmployeeCreateEvent;
import com.employee.consumer.model.EmployeeEventAudit;
import com.employee.consumer.repository.EmployeeRepository;
import com.employee.consumer.repository.EmployeeEventAuditRepository;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class EmployeeProcessingServiceTest {

    @Mock
    private EmployeeRepository employeeRepository;

    @Mock
    private EmployeeEventAuditRepository auditRepository;

    private EmployeeProcessingService processingService;

    @BeforeEach
    void setUp() {

        processingService = new EmployeeProcessingService(
                employeeRepository,
                auditRepository
        );
    }

    private EmployeeEventAudit createAudit(Employee employee) {

        EmployeeCreateEvent event =
                mock(EmployeeCreateEvent.class);

        EmployeeEventAudit audit =
                mock(EmployeeEventAudit.class);

        when(event.employee()).thenReturn(employee);

        when(audit.event()).thenReturn(event);

        return audit;
    }

    @Test
    void shouldProcessSingleEmployee() {

        Employee employee = mock(Employee.class);

        EmployeeEventAudit audit = createAudit(employee);

        processingService.processBatch(List.of(audit));

        verify(employeeRepository)
                .batchInsert(List.of(employee));

        verify(auditRepository)
                .batchInsert(List.of(audit));
    }

    @Test
    void shouldProcessMultipleEmployees() {

        Employee employee1 = mock(Employee.class);
        Employee employee2 = mock(Employee.class);

        EmployeeEventAudit audit1 = createAudit(employee1);
        EmployeeEventAudit audit2 = createAudit(employee2);

        List<EmployeeEventAudit> audits =
                List.of(audit1, audit2);

        processingService.processBatch(audits);

        verify(employeeRepository)
                .batchInsert(List.of(employee1, employee2));

        verify(auditRepository)
                .batchInsert(audits);

        verifyNoMoreInteractions(
                employeeRepository,
                auditRepository
        );
    }

    @Test
    void shouldHandleEmptyBatch() {

        processingService.processBatch(List.of());

        verify(employeeRepository)
                .batchInsert(List.of());

        verify(auditRepository)
                .batchInsert(List.of());
    }

    @Test
    void shouldInsertEmployeesBeforeAudits() {

        Employee employee = mock(Employee.class);

        EmployeeEventAudit audit = createAudit(employee);

        processingService.processBatch(List.of(audit));

        InOrder inOrder = inOrder(
                employeeRepository,
                auditRepository
        );

        inOrder.verify(employeeRepository)
                .batchInsert(List.of(employee));

        inOrder.verify(auditRepository)
                .batchInsert(List.of(audit));
    }

    @Test
    void shouldStopProcessingWhenEmployeeInsertFails() {

        Employee employee = mock(Employee.class);

        EmployeeEventAudit audit = createAudit(employee);

        RuntimeException expectedException =
                new RuntimeException("Employee insert failed");

        doThrow(expectedException)
                .when(employeeRepository)
                .batchInsert(List.of(employee));

        RuntimeException actualException = assertThrows(
                RuntimeException.class,
                () -> processingService.processBatch(
                        List.of(audit)
                )
        );

        assertSame(expectedException, actualException);

        verifyNoInteractions(auditRepository);
    }

    @Test
    void shouldPropagateAuditInsertFailure() {

        Employee employee = mock(Employee.class);

        EmployeeEventAudit audit = createAudit(employee);

        RuntimeException expectedException =
                new RuntimeException("Audit insert failed");

        doThrow(expectedException)
                .when(auditRepository)
                .batchInsert(List.of(audit));

        RuntimeException actualException = assertThrows(
                RuntimeException.class,
                () -> processingService.processBatch(
                        List.of(audit)
                )
        );

        assertSame(expectedException, actualException);

        verify(employeeRepository)
                .batchInsert(List.of(employee));

        verify(auditRepository)
                .batchInsert(List.of(audit));
    }
}