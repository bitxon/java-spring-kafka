package bitxon.spring.kafka.config;

import bitxon.spring.kafka.exception.CustomNonRetryableException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

import static org.springframework.core.NestedExceptionUtils.getMostSpecificCause;
import static org.springframework.kafka.support.KafkaUtils.format;

@Slf4j
@Configuration
public class KafkaErrorHandlerConfig {

    /**
     * This will override CommonErrorHandler specified in:
     * {@link org.springframework.boot.autoconfigure.kafka.KafkaAnnotationDrivenConfiguration#kafkaListenerContainerFactoryConfigurer KafkaAnnotationDrivenConfiguration}
     * <p>
     * Default non-retryable exceptions could be found in
     * {@link org.springframework.kafka.listener.ExceptionClassifier#defaultFatalExceptionsList ExceptionClassifier}
     * <p>
     * If you want explicitly specify only retryable exception use
     * {@link DefaultErrorHandler#defaultFalse defaultFalse()} and
     * {@link DefaultErrorHandler#addRetryableExceptions addRetryableExceptions(...)}
     */
    @Bean
    public CommonErrorHandler commonErrorHandler() {
        BackOff backOff = new FixedBackOff(100, 5);
        ConsumerRecordRecoverer recoverer = (rec, ex) -> log.error("Processing failed for {}, record skipped", format(rec), getMostSpecificCause(ex));
        RetryListener retryListener = (rec, ex, attempt) -> log.warn("Attempt {} failed for {}: {}", attempt, format(rec), getMostSpecificCause(ex).getClass().getSimpleName());

        var errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(CustomNonRetryableException.class);
        errorHandler.setRetryListeners(retryListener);

        return errorHandler;
    }
}
