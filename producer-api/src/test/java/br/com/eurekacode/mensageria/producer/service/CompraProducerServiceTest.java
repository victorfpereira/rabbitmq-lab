package br.com.eurekacode.mensageria.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.domain.Compra;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

@ExtendWith(MockitoExtension.class)
class CompraProducerServiceTest {

    @Mock
    private IdempotencyStore<CompraResponse> producerIdempotencyStore;

    @Mock
    private CompraPersistenceService compraPersistenceService;

    @Mock
    private OutboxWriteService outboxWriteService;

    @Mock
    private MensageriaCounters mensageriaCounters;

    private CompraProducerService service;

    @BeforeEach
    void setUp() {
        service = new CompraProducerService(
                producerIdempotencyStore,
                compraPersistenceService,
                outboxWriteService,
                mensageriaCounters,
                "compra.exchange",
                "compra.criada");
    }

    @Test
    void redisHitRetornaAlreadyProcessed() {
        CompraRequest req = new CompraRequest("k1", "SKU", 1, "cli");
        CompraResponse prev = CompraResponse.accepted(req);
        when(producerIdempotencyStore.alreadyExists("k1")).thenReturn(true);
        when(producerIdempotencyStore.get("k1")).thenReturn(Optional.of(prev));

        CompraResponse out = service.publicar(req, "corr");
        assertThat(out.isAlreadyProcessed()).isTrue();
        verify(mensageriaCounters).incrementAlreadyProcessed();
        verify(outboxWriteService, never()).aceitarNaMesmaTx(any(), any(), any(), any());
    }

    @Test
    void postgresHitRetornaAlreadyProcessed() {
        CompraRequest req = new CompraRequest("k2", "SKU", 1, "cli");
        when(producerIdempotencyStore.alreadyExists("k2")).thenReturn(false);
        when(compraPersistenceService.buscarPorIdempotencyKey("k2")).thenReturn(Optional.of(new Compra()));

        assertThat(service.publicar(req, "corr").isAlreadyProcessed()).isTrue();
        verify(mensageriaCounters).incrementAlreadyProcessed();
    }

    @Test
    void caminhoFelizAceitaOutbox() {
        CompraRequest req = new CompraRequest("k3", "SKU", 1, "cli");
        when(producerIdempotencyStore.alreadyExists("k3")).thenReturn(false);
        when(compraPersistenceService.buscarPorIdempotencyKey("k3")).thenReturn(Optional.empty());

        CompraResponse out = service.publicar(req, "corr");
        assertThat(out.isAlreadyProcessed()).isFalse();
        verify(outboxWriteService).aceitarNaMesmaTx(req, "corr", "compra.exchange", "compra.criada");
        verify(mensageriaCounters).incrementAccepted();
        verify(producerIdempotencyStore).putIfAbsent(eq("k3"), any());
    }

    @Test
    void corridaDataIntegrityViraAlreadyProcessed() {
        CompraRequest req = new CompraRequest("k4", "SKU", 1, "cli");
        when(producerIdempotencyStore.alreadyExists("k4")).thenReturn(false);
        when(compraPersistenceService.buscarPorIdempotencyKey("k4")).thenReturn(Optional.empty());
        when(outboxWriteService.aceitarNaMesmaTx(any(), any(), any(), any()))
                .thenThrow(new DataIntegrityViolationException("uk"));

        assertThat(service.publicar(req, "corr").isAlreadyProcessed()).isTrue();
        verify(mensageriaCounters).incrementAlreadyProcessed();
    }
}
