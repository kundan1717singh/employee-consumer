package com.employee.consumer.model;

import java.math.BigDecimal;

public record Employee(
        Long employeeId,
        String name,
        Integer age,
        String department,
        String designation,
        BigDecimal salary
) {}