package com.employee.consumer.model;

import java.time.Instant;

public record EmployeeCreateEvent(
        String eventId,
        String batchId,
        String eventType,
        Instant eventTimestamp,
        Employee employee
) {}