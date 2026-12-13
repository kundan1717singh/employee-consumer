package com.employee.consumer.model;

public record EmployeeEventAudit(
        EmployeeCreateEvent event,
        String topic,
        int partition,
        long offset,
        String status
) {}