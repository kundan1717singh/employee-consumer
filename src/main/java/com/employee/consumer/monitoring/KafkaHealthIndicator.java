package com.employee.consumer.monitoring;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class KafkaHealthIndicator implements HealthIndicator {

    private final KafkaAdmin kafkaAdmin;

    public KafkaHealthIndicator(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    @Override
    public Health health() {

        try (AdminClient adminClient = AdminClient.create(
                kafkaAdmin.getConfigurationProperties())) {

            var nodes = adminClient.describeCluster()
                    .nodes()
                    .get(3, TimeUnit.SECONDS);

            return Health.up()
                    .withDetail("brokers", nodes.size())
                    .build();

        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return Health.down(ex).build();

        } catch (Exception ex) {
            return Health.down(ex).build();
        }
    }
}