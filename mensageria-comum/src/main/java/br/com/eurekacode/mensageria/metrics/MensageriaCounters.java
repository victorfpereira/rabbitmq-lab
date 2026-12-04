package br.com.eurekacode.mensageria.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Contadores de eventos de negócio (producer / consumer / outbox).
 */
@Component
public class MensageriaCounters {

    private final Counter accepted;
    private final Counter alreadyProcessed;
    private final Counter outboxPublished;
    private final Counter compraProcessada;
    private final Counter compraFalhada;

    public MensageriaCounters(MeterRegistry registry) {
        this.accepted = Counter.builder("mensageria.producer.accepted")
                .description("Compras aceitas via outbox (POST)")
                .register(registry);
        this.alreadyProcessed = Counter.builder("mensageria.producer.already_processed")
                .description("Reenvios idempotentes no producer")
                .register(registry);
        this.outboxPublished = Counter.builder("mensageria.outbox.published")
                .description("Mensagens outbox publicadas no Rabbit (PENDING→SENT)")
                .register(registry);
        this.compraProcessada = Counter.builder("mensageria.consumer.processada")
                .description("Compras processadas com sucesso no consumer")
                .register(registry);
        this.compraFalhada = Counter.builder("mensageria.consumer.falhada")
                .description("Compras marcadas FALHA (retries esgotados)")
                .register(registry);
    }

    public void incrementAccepted() {
        accepted.increment();
    }

    public void incrementAlreadyProcessed() {
        alreadyProcessed.increment();
    }

    public void incrementOutboxPublished() {
        outboxPublished.increment();
    }

    public void incrementProcessada() {
        compraProcessada.increment();
    }

    public void incrementFalhada() {
        compraFalhada.increment();
    }
}
