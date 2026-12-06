package br.com.eurekacode.mensageria.consumer.listener;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CompraConsumerUnitTest {

    @Mock
    private IdempotencyStore<Boolean> consumerIdempotencyStore;

    @Mock
    private CompraPersistenceService compraPersistenceService;

    @Mock
    private MensageriaCounters mensageriaCounters;

    private CompraConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new CompraConsumer(
                consumerIdempotencyStore,
                compraPersistenceService,
                mensageriaCounters);
    }

    @Test
    void ignoraSeJaProcessadaNoRedis() {
        when(consumerIdempotencyStore.alreadyExists("k1")).thenReturn(true);
        consumer.processar(new CompraRequest("k1", "SKU", 1, "cli"), null, "corr", null);
        verify(compraPersistenceService, never()).marcarProcessada(any(), any());
    }

    @Test
    void processaComSucesso() {
        when(consumerIdempotencyStore.alreadyExists("k2")).thenReturn(false);

        consumer.processar(new CompraRequest("k2", "SKU", 1, "cli"), "k2", "corr", null);

        verify(compraPersistenceService).marcarProcessada(any(CompraRequest.class), eq("corr"));
        verify(mensageriaCounters).incrementProcessada();
        verify(consumerIdempotencyStore).putIfAbsent("k2", Boolean.TRUE);
    }

    @Test
    void skuFailLancaExcecao() {
        when(consumerIdempotencyStore.alreadyExists("k3")).thenReturn(false);
        assertThatThrownBy(() -> consumer.processar(
                        new CompraRequest("k3", AmqpConstants.PRODUTO_FALHA, 1, "cli"),
                        null,
                        "corr",
                        null))
                .isInstanceOf(IllegalStateException.class);
        verify(compraPersistenceService, never()).marcarProcessada(any(), any());
    }
}
