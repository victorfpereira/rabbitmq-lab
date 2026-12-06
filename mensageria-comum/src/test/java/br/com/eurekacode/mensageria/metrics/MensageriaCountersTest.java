package br.com.eurekacode.mensageria.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MensageriaCountersTest {

    private SimpleMeterRegistry registry;
    private MensageriaCounters counters;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        counters = new MensageriaCounters(registry);
    }

    @Test
    void incrementaTodosOsContadores() {
        counters.incrementAccepted();
        counters.incrementAlreadyProcessed();
        counters.incrementOutboxPublished();
        counters.incrementProcessada();
        counters.incrementFalhada();

        assertThat(registry.counter("mensageria.producer.accepted").count()).isEqualTo(1.0);
        assertThat(registry.counter("mensageria.producer.already_processed").count()).isEqualTo(1.0);
        assertThat(registry.counter("mensageria.outbox.published").count()).isEqualTo(1.0);
        assertThat(registry.counter("mensageria.consumer.processada").count()).isEqualTo(1.0);
        assertThat(registry.counter("mensageria.consumer.falhada").count()).isEqualTo(1.0);
    }
}
