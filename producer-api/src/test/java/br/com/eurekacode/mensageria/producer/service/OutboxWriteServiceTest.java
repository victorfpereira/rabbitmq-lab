package br.com.eurekacode.mensageria.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.domain.Compra;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.domain.OutboxMessage;
import br.com.eurekacode.mensageria.domain.OutboxRepository;
import br.com.eurekacode.mensageria.domain.OutboxStatus;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.json.JsonMapper;

@ExtendWith(MockitoExtension.class)
class OutboxWriteServiceTest {

    @Mock
    private CompraPersistenceService compraPersistenceService;

    @Mock
    private OutboxRepository outboxRepository;

    private OutboxWriteService service;

    @BeforeEach
    void setUp() {
        service = new OutboxWriteService(
                compraPersistenceService,
                outboxRepository,
                JsonMapper.builder().build());
    }

    @Test
    void aceitarNaMesmaTxGravaOutboxPending() {
        CompraRequest req = new CompraRequest("k1", "SKU", 1, "cli");
        when(compraPersistenceService.registrarRecebida(req, "corr")).thenReturn(new Compra());
        when(outboxRepository.findByIdempotencyKey("k1")).thenReturn(Optional.empty());
        when(outboxRepository.save(any(OutboxMessage.class))).thenAnswer(inv -> inv.getArgument(0));

        service.aceitarNaMesmaTx(req, "corr", "compra.exchange", "compra.criada");

        ArgumentCaptor<OutboxMessage> captor = ArgumentCaptor.forClass(OutboxMessage.class);
        verify(outboxRepository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(captor.getValue().getExchange()).isEqualTo("compra.exchange");
        assertThat(captor.getValue().getRoutingKey()).isEqualTo("compra.criada");
        assertThat(captor.getValue().getPayload()).contains("SKU");
    }

    @Test
    void aceitarNaMesmaTxNaoDuplicaOutboxExistente() {
        CompraRequest req = new CompraRequest("k2", "SKU", 1, "cli");
        when(compraPersistenceService.registrarRecebida(req, "corr")).thenReturn(new Compra());
        when(outboxRepository.findByIdempotencyKey("k2")).thenReturn(Optional.of(new OutboxMessage()));

        service.aceitarNaMesmaTx(req, "corr", "compra.exchange", "compra.criada");

        verify(outboxRepository, never()).save(any(OutboxMessage.class));
    }

    @Test
    void marcarEnviadaAtualizaStatus() {
        OutboxMessage msg = new OutboxMessage();
        msg.setStatus(OutboxStatus.PENDING);
        when(outboxRepository.findById(9L)).thenReturn(Optional.of(msg));

        service.marcarEnviada(9L);
        assertThat(msg.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(msg.getSentAt()).isNotNull();
    }
}
