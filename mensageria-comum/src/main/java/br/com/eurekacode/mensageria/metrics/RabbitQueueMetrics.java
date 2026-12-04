package br.com.eurekacode.mensageria.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Depth das filas principais (ready messages) via RabbitAdmin.
 */
@Component
public class RabbitQueueMetrics implements MeterBinder {

    private static final Logger log = LoggerFactory.getLogger(RabbitQueueMetrics.class);

    private final RabbitAdmin rabbitAdmin;
    private final String compraQueue;
    private final String dlq;

    public RabbitQueueMetrics(
            RabbitAdmin rabbitAdmin,
            @Value("${compra.queue}") String compraQueue,
            @Value("${compra.dlq}") String dlq
    ) {
        this.rabbitAdmin = rabbitAdmin;
        this.compraQueue = compraQueue;
        this.dlq = dlq;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        bindQueue(registry, compraQueue);
        bindQueue(registry, dlq);
    }

    private void bindQueue(MeterRegistry registry, String queue) {
        Gauge.builder("mensageria.rabbit.queue.messages", this, metrics -> metrics.messageCount(queue))
                .description("Mensagens prontas na fila RabbitMQ")
                .tag("queue", queue)
                .register(registry);
    }

    private double messageCount(String queue) {
        try {
            var info = rabbitAdmin.getQueueInfo(queue);
            return info == null ? 0 : info.getMessageCount();
        } catch (Exception ex) {
            log.debug("Não foi possível ler depth da fila {}: {}", queue, ex.getMessage());
            return 0;
        }
    }
}
