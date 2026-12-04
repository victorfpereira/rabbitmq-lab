package br.com.eurekacode.mensageria.consumer.config;

import br.com.eurekacode.mensageria.consumer.amqp.CompraFalhadaRecoverer;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ConsumerListenerConfig {

    @Value("${compra.retry.max-retries}")
    private int maxRetries;

    @Value("${compra.retry.initial-interval-ms}")
    private long initialIntervalMs;

    @Value("${compra.retry.multiplier}")
    private double multiplier;

    @Value("${compra.retry.max-interval-ms}")
    private long maxIntervalMs;

    /**
     * Factory padrão (topic/fanout): retry + reject sem requeue.
     * Não persiste FALHA — só a fila direct de compra faz isso.
     */
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter jacksonMessageConverter
    ) {
        return buildFactory(connectionFactory, jacksonMessageConverter, new RejectAndDontRequeueRecoverer());
    }

    /**
     * Factory da compra direct: retry → {@link CompraFalhadaRecoverer} (Postgres FALHA + DLQ).
     */
    @Bean
    public SimpleRabbitListenerContainerFactory compraListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter jacksonMessageConverter,
            CompraFalhadaRecoverer compraFalhadaRecoverer
    ) {
        return buildFactory(connectionFactory, jacksonMessageConverter, compraFalhadaRecoverer);
    }

    private SimpleRabbitListenerContainerFactory buildFactory(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter,
            MessageRecoverer recoverer
    ) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);
        factory.setDefaultRequeueRejected(false);
        factory.setObservationEnabled(true);
        factory.setAdviceChain(
                RetryInterceptorBuilder.stateless()
                        .maxRetries(maxRetries)
                        .backOffOptions(initialIntervalMs, multiplier, maxIntervalMs)
                        .recoverer(recoverer)
                        .build()
        );
        return factory;
    }
}
