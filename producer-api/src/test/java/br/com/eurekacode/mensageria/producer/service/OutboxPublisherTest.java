package br.com.eurekacode.mensageria.producer.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.domain.OutboxMessage;
import br.com.eurekacode.mensageria.domain.OutboxRepository;
import br.com.eurekacode.mensageria.domain.OutboxStatus;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.data.domain.PageRequest;
import tools.jackson.databind.json.JsonMapper;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    @Mock
    private OutboxRepository outboxRepository;

    @Mock
    private OutboxWriteService outboxWriteService;

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private MensageriaCounters mensageriaCounters;

    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new OutboxPublisher(
                outboxRepository,
                outboxWriteService,
                rabbitTemplate,
                JsonMapper.builder().build(),
                mensageriaCounters,
                10);
    }

    @Test
    void publicarPendentesEnviaEMarcaSent() {
        OutboxMessage msg = new OutboxMessage();
        msg.setIdempotencyKey("k1");
        msg.setExchange("compra.exchange");
        msg.setRoutingKey("compra.criada");
        msg.setCorrelationId("corr");
        msg.setStatus(OutboxStatus.PENDING);
        msg.setPayload("{\"idempotencyKey\":\"k1\",\"produtoId\":\"SKU\",\"quantidade\":1,\"clienteId\":\"cli\"}");
        setId(msg, 42L);

        when(outboxRepository.findByStatusOrderByIdAsc(
                eq(OutboxStatus.PENDING), any(PageRequest.class)))
                .thenReturn(List.of(msg));

        publisher.publicarPendentes();

        verify(rabbitTemplate).convertAndSend(
                eq("compra.exchange"),
                eq("compra.criada"),
                any(CompraRequest.class),
                any(MessagePostProcessor.class));
        verify(outboxWriteService).marcarEnviada(eq(42L));
        verify(mensageriaCounters).incrementOutboxPublished();
    }

    private static void setId(OutboxMessage msg, long id) {
        try {
            var idField = OutboxMessage.class.getDeclaredField("id");
            idField.setAccessible(true);
            idField.set(msg, id);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
