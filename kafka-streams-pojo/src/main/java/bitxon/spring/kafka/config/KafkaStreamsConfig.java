package bitxon.spring.kafka.config;

import bitxon.spring.kafka.model.Invoice;
import bitxon.spring.kafka.model.InvoiceProcessed;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Slf4j
@Configuration
@EnableKafkaStreams
@RequiredArgsConstructor
public class KafkaStreamsConfig {

    private final Validator validator;

    /**
     * Records that fail to deserialize are skipped by 'default.deserialization.exception.handler' (see application.yaml).
     * Any exception thrown inside the stream stops it, so invalid records must be filtered out.
     */
    @Bean
    public KStream<String, Invoice> invoiceStream(StreamsBuilder builder) {
        KStream<String, Invoice> stream = builder.stream("streams-input");

        stream
            .peek((key, invoice) -> log.info("Invoice message: {}", invoice))
            .filter((key, invoice) -> isValid(invoice))
            .mapValues(invoice -> new InvoiceProcessed(invoice.id(), invoice.message()))
            .to("streams-output");

        return stream;
    }

    private boolean isValid(Invoice invoice) {
        return invoice != null && validator.validate(invoice).isEmpty();
    }
}
