package com.employee.consumer.listener;

import com.employee.consumer.model.EmployeeCreateEvent;
import com.employee.consumer.model.EmployeeEventAudit;
import com.employee.consumer.service.EmployeeProcessingService;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;

@Component
public class EmployeeKafkaConsumer {

    private final ObjectMapper objectMapper;
    private final EmployeeProcessingService processingService;

    public EmployeeKafkaConsumer(
            ObjectMapper objectMapper,
            EmployeeProcessingService processingService) {

        this.objectMapper = objectMapper;
        this.processingService = processingService;
    }

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(
            List<ConsumerRecord<String, String>> records,
            Acknowledgment acknowledgment) {

        List<EmployeeEventAudit> audits =
                new ArrayList<>(records.size());

        for (var record : records) {

            try {
                EmployeeCreateEvent event = objectMapper.readValue(
                        record.value(),
                        EmployeeCreateEvent.class
                );

                validateEvent(event, record.key());

                audits.add(new EmployeeEventAudit(
                        event,
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        "PROCESSED"
                ));

            } catch (JacksonException | IllegalArgumentException ex) {

                // Persist preceding valid records before recovery
                if (!audits.isEmpty()) {
                    processingService.processBatch(audits);
                }

                throw new BatchListenerFailedException(
                        "Invalid employee event",
                        ex,
                        record
                );
            }
        }

        processingService.processBatch(audits);

        acknowledgment.acknowledge();
    }

    private void validateEvent(
            EmployeeCreateEvent event, String key) {

        if (event == null
                || event.eventId() == null
                || event.employee() == null
                || event.employee().employeeId() == null
                || event.employee().name() == null
                || !"EMPLOYEE_CREATED".equals(event.eventType())
                || !event.employee().employeeId().toString().equals(key)) {

            throw new IllegalArgumentException(
                    "Invalid employee create event"
            );
        }
    }
}