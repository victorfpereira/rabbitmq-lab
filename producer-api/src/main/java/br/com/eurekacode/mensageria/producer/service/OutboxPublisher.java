package br.com.eurekacode.mensageria.producer.service;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.CorrelationSupport;
import br.com.eurekacode.mensageria.domain.OutboxMessage;
import br.com.eurekacode.mensageria.domain.OutboxRepository;
import br.com.eurekacode.mensageria.domain.OutboxStatus;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lê outbox PENDING, publica no Rabbit e marca SENT.
 * Duplicata em caso de crash pós-publish é absorvida pela idempotência do consumer.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final OutboxWriteService outboxWriteService;
    private final RabbitTemplate rabbitTemplate;
    private final JsonMapper jsonMapper;
    private final MensageriaCounters mensageriaCounters;
    private final int batchSize;

    public OutboxPublisher(
            OutboxRepository outboxRepository,
            OutboxWriteService outboxWriteService,
            RabbitTemplate rabbitTemplate,
            JsonMapper jsonMapper,
            MensageriaCounters mensageriaCounters,
            @Value("${compra.outbox.batch-size:50}") int batchSize
    ) {
        this.outboxRepository = outboxRepository;
        this.outboxWriteService = outboxWriteService;
        this.rabbitTemplate = rabbitTemplate;
        this.jsonMapper = jsonMapper;
        this.mensageriaCounters = mensageriaCounters;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${compra.outbox.poll-interval-ms:1000}")
    public void publicarPendentes() {
        List<OutboxMessage> pendentes = outboxRepository.findByStatusOrderByIdAsc(
                OutboxStatus.PENDING,
                PageRequest.of(0, batchSize)
        );
        for (OutboxMessage message : pendentes) {
            publicarUma(message);
        }
    }

    void publicarUma(OutboxMessage message) {
        CompraRequest compra = fromJson(message.getPayload());
        String correlationId = CorrelationSupport.resolveOrCreate(message.getCorrelationId());

        rabbitTemplate.convertAndSend(
                message.getExchange(),
                message.getRoutingKey(),
                compra,
                amqp -> {
                    CorrelationSupport.applyToMessage(amqp, correlationId);
                    amqp.getMessageProperties().setHeader(
                            AmqpConstants.IDEMPOTENCY_HEADER,
                            message.getIdempotencyKey()
                    );
                    return amqp;
                }
        );

        outboxWriteService.marcarEnviada(message.getId());
        mensageriaCounters.incrementOutboxPublished();
        log.info(
                "Outbox SENT id={} key={} exchange={} routingKey={}",
                message.getId(),
                message.getIdempotencyKey(),
                message.getExchange(),
                message.getRoutingKey()
        );
    }

    private CompraRequest fromJson(String payload) {
        try {
            return jsonMapper.readValue(payload, CompraRequest.class);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Falha ao desserializar payload do outbox", ex);
        }
    }
}
