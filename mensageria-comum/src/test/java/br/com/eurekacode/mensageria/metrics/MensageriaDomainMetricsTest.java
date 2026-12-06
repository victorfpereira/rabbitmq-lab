package br.com.eurekacode.mensageria.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.domain.CompraRepository;
import br.com.eurekacode.mensageria.domain.CompraStatus;
import br.com.eurekacode.mensageria.domain.OutboxRepository;
import br.com.eurekacode.mensageria.domain.OutboxStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class MensageriaDomainMetricsTest {

    @Mock
    private CompraRepository compraRepository;

    @Mock
    private OutboxRepository outboxRepository;

    @Test
    void bindToRegistraGaugesPorStatus() {
        when(compraRepository.countByStatus(any(CompraStatus.class))).thenReturn(0L);
        when(compraRepository.countByStatus(CompraStatus.RECEBIDA)).thenReturn(2L);
        when(outboxRepository.countByStatus(any(OutboxStatus.class))).thenReturn(0L);
        when(outboxRepository.countByStatus(OutboxStatus.PENDING)).thenReturn(3L);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new MensageriaDomainMetrics(compraRepository, outboxRepository).bindTo(registry);

        assertThat(registry.find("mensageria.compras").tag("status", "RECEBIDA").gauge().value())
                .isEqualTo(2.0);
        assertThat(registry.find("mensageria.outbox").tag("status", "PENDING").gauge().value())
                .isEqualTo(3.0);
    }
}
