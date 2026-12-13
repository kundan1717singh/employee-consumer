package com.employee.consumer.service;

import com.employee.consumer.model.Employee;
import com.employee.consumer.model.EmployeeEventAudit;
import com.employee.consumer.repository.EmployeeRepository;
import com.employee.consumer.repository.EmployeeEventAuditRepository;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class EmployeeProcessingService {

    private final EmployeeRepository employeeRepository;
    private final EmployeeEventAuditRepository auditRepository;

    public EmployeeProcessingService(
            EmployeeRepository employeeRepository,
            EmployeeEventAuditRepository auditRepository) {

        this.employeeRepository = employeeRepository;
        this.auditRepository = auditRepository;
    }

    @Transactional(rollbackFor = Exception.class)
    public void processBatch(List<EmployeeEventAudit> audits) {

        List<Employee> employees = audits.stream()
                .map(audit -> audit.event().employee())
                .toList();

        employeeRepository.batchInsert(employees);

        auditRepository.batchInsert(audits);
    }
}