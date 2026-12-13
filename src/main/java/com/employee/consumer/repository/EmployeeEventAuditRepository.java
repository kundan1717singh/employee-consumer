package com.employee.consumer.repository;

import com.employee.consumer.model.EmployeeCreateEvent;
import com.employee.consumer.model.EmployeeEventAudit;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class EmployeeEventAuditRepository {

    private static final String INSERT_SQL = """
            INSERT INTO employee_event_audit
            (event_id, employee_id, event_type, batch_id,
             kafka_topic, kafka_partition, kafka_offset,
             processing_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            """;

    private final JdbcTemplate jdbcTemplate;

    public EmployeeEventAuditRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public int[][] batchInsert(List<EmployeeEventAudit> audits) {

        return jdbcTemplate.batchUpdate(
                INSERT_SQL,
                audits,
                1000,
                (ps, audit) -> {
                    ps.setString(1, audit.event().eventId());
                    ps.setLong(2, audit.event().employee().employeeId());
                    ps.setString(3, audit.event().eventType());
                    ps.setString(4, audit.event().batchId());
                    ps.setString(5, audit.topic());
                    ps.setInt(6, audit.partition());
                    ps.setLong(7, audit.offset());
                    ps.setString(8, audit.status());
                }
        );
    }
}