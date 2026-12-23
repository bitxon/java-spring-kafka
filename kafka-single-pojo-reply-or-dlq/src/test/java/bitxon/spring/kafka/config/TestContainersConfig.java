package bitxon.spring.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

@TestConfiguration(proxyBeanMethods = false)
public class TestContainersConfig {

    @Bean
    public DynamicPropertyRegistrar propertiesOverride(ConfluentKafkaContainer kafka) {
        return (registry) -> registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Bean
    @ServiceConnection
    public ConfluentKafkaContainer kafkaContainer() {
        return new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:8.4.1"));
    }

    @Bean
    public NewTopic invoiceRequest() {
        return new NewTopic("invoice-request", 1, (short) 1);
    }

    @Bean
    public NewTopic invoiceResponse() {
        return new NewTopic("invoice-response", 1, (short) 1);
    }

    @Bean
    public NewTopic invoiceDlq() {
        return new NewTopic("invoice-dlq", 1, (short) 1);
    }
}
