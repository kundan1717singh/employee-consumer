package com.employee.consumer.repository;

import com.employee.consumer.model.Employee;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class EmployeeRepository {

    private static final int BATCH_SIZE = 1000;

    private static final String INSERT_SQL = """
            INSERT INTO employee
            (employee_id, name, age, department, designation, salary)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (employee_id) DO NOTHING
            """;

    private final JdbcTemplate jdbcTemplate;

    public EmployeeRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public int[][] batchInsert(List<Employee> employees) {

        return jdbcTemplate.batchUpdate(
                INSERT_SQL,
                employees,
                BATCH_SIZE,
                (ps, employee) -> {
                    ps.setLong(1, employee.employeeId());
                    ps.setString(2, employee.name());
                    ps.setObject(3, employee.age());
                    ps.setString(4, employee.department());
                    ps.setString(5, employee.designation());
                    ps.setBigDecimal(6, employee.salary());
                }
        );
    }
}