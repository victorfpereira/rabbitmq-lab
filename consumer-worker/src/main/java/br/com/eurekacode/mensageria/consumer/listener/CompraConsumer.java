package br.com.eurekacode.mensageria.consumer.listener;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.CorrelationSupport;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class CompraConsumer {

    private static final Logger log = LoggerFactory.getLogger(CompraConsumer.class);

    private final IdempotencyStore<Boolean> consumerIdempotencyStore;
    private final CompraPersistenceService compraPersistenceService;
    private final MensageriaCounters mensageriaCounters;

    public CompraConsumer(
            IdempotencyStore<Boolean> consumerIdempotencyStore,
            CompraPersistenceService compraPersistenceService,
            MensageriaCounters mensageriaCounters
    ) {
        this.consumerIdempotencyStore = consumerIdempotencyStore;
        this.compraPersistenceService = compraPersistenceService;
        this.mensageriaCounters = mensageriaCounters;
    }

    @RabbitListener(queues = "${compra.queue}", containerFactory = "compraListenerContainerFactory")
    public void processar(
            CompraRequest compra,
            @Header(name = AmqpConstants.IDEMPOTENCY_HEADER, required = false) String idempotencyHeader,
            @Header(name = "amqp_correlationId", required = false) String amqpCorrelationId,
            @Header(name = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        String correlationId = CorrelationSupport.fromHeaders(amqpCorrelationId, correlationHeader);
        CorrelationSupport.runWithMdc(
                correlationId,
                () -> processarComIdempotencia(compra, idempotencyHeader, correlationId)
        );
    }

    private void processarComIdempotencia(
            CompraRequest compra,
            String idempotencyHeader,
            String correlationId
    ) {
        String key = resolverChave(compra, idempotencyHeader);

        if (consumerIdempotencyStore.alreadyExists(key)) {
            log.info("Idempotência (consumer): chave '{}' já processada com sucesso. Ignorando.", key);
            return;
        }

        simularProcessamento(compra, key);
        compraPersistenceService.marcarProcessada(compra, correlationId);
        consumerIdempotencyStore.putIfAbsent(key, Boolean.TRUE);
        mensageriaCounters.incrementProcessada();
        log.info("Compra '{}' concluída com sucesso (persistida).", key);
    }

    private String resolverChave(CompraRequest compra, String idempotencyHeader) {
        if (idempotencyHeader != null && !idempotencyHeader.isBlank()) {
            return idempotencyHeader;
        }
        return compra.idempotencyKey();
    }

    private void simularProcessamento(CompraRequest compra, String key) {
        log.info(
                "Processando compra: key={}, produto={}, quantidade={}, cliente={}",
                key,
                compra.produtoId(),
                compra.quantidade(),
                compra.clienteId()
        );

        if (AmqpConstants.PRODUTO_FALHA.equals(compra.produtoId())) {
            log.warn("Falha controlada para produto {}. Disparando retry/DLQ.", compra.produtoId());
            throw new IllegalStateException(
                    "Falha simulada no processamento da compra key=" + key
                            + " (produto " + AmqpConstants.PRODUTO_FALHA + ")"
            );
        }
    }
}
