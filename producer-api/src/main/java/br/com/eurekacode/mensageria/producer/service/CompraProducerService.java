package br.com.eurekacode.mensageria.producer.service;

import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

/**
 * Caminho principal do POST /compras: <strong>não</strong> publica direto no Rabbit.
 * Grava compra+outbox (TX) e deixa o {@link OutboxPublisher} enviar à fila.
 * Demos topic/fanout continuam publicando direto (atalho didático).
 */
@Service
public class CompraProducerService {

    private static final Logger log = LoggerFactory.getLogger(CompraProducerService.class);

    private final IdempotencyStore<CompraResponse> producerIdempotencyStore;
    private final CompraPersistenceService compraPersistenceService;
    private final OutboxWriteService outboxWriteService;
    private final MensageriaCounters mensageriaCounters;
    private final String exchange;
    private final String routingKey;

    public CompraProducerService(
            IdempotencyStore<CompraResponse> producerIdempotencyStore,
            CompraPersistenceService compraPersistenceService,
            OutboxWriteService outboxWriteService,
            MensageriaCounters mensageriaCounters,
            @Value("${compra.exchange}") String exchange,
            @Value("${compra.routing-key}") String routingKey
    ) {
        this.producerIdempotencyStore = producerIdempotencyStore;
        this.compraPersistenceService = compraPersistenceService;
        this.outboxWriteService = outboxWriteService;
        this.mensageriaCounters = mensageriaCounters;
        this.exchange = exchange;
        this.routingKey = routingKey;
    }

    public CompraResponse publicar(CompraRequest request, String correlationId) {
        String key = request.idempotencyKey();
        CompraResponse resposta = CompraResponse.accepted(request);

        if (producerIdempotencyStore.alreadyExists(key)) {
            log.info("Idempotência (producer/Redis): chave '{}' já aceita. correlationId={}",
                    key, correlationId);
            mensageriaCounters.incrementAlreadyProcessed();
            return CompraResponse.alreadyProcessed(
                    request,
                    producerIdempotencyStore.get(key).orElse(resposta)
            );
        }

        if (compraPersistenceService.buscarPorIdempotencyKey(key).isPresent()) {
            producerIdempotencyStore.putIfAbsent(key, resposta);
            log.info("Idempotência (producer/Postgres): compra '{}' já existe. correlationId={}",
                    key, correlationId);
            mensageriaCounters.incrementAlreadyProcessed();
            return CompraResponse.alreadyProcessed(request, resposta);
        }

        try {
            outboxWriteService.aceitarNaMesmaTx(request, correlationId, exchange, routingKey);
        } catch (DataIntegrityViolationException ex) {
            log.info("Corrida de idempotência na chave '{}': tratando como already_processed", key);
            producerIdempotencyStore.putIfAbsent(key, resposta);
            mensageriaCounters.incrementAlreadyProcessed();
            return CompraResponse.alreadyProcessed(request, resposta);
        }

        producerIdempotencyStore.putIfAbsent(key, resposta);
        mensageriaCounters.incrementAccepted();
        log.info(
                "Compra aceita via outbox: key={}, produto={}, qtd={}, cliente={}, correlationId={}",
                key,
                request.produtoId(),
                request.quantidade(),
                request.clienteId(),
                correlationId
        );
        return resposta;
    }
}
