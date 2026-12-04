package br.com.eurekacode.mensageria.consumer.service;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.CorrelationSupport;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Reprocessa mensagens estacionadas em {@code compra.dlq}:
 * remove key Redis do consumer, marca {@code REPROCESSANDO} e republica no exchange principal.
 */
@Service
public class DlqReprocessService {

    private static final Logger log = LoggerFactory.getLogger(DlqReprocessService.class);

    private final RabbitTemplate rabbitTemplate;
    private final MessageConverter messageConverter;
    private final IdempotencyStore<Boolean> consumerIdempotencyStore;
    private final CompraPersistenceService compraPersistenceService;
    private final String dlqName;
    private final String exchange;
    private final String routingKey;

    public DlqReprocessService(
            RabbitTemplate rabbitTemplate,
            MessageConverter messageConverter,
            IdempotencyStore<Boolean> consumerIdempotencyStore,
            CompraPersistenceService compraPersistenceService,
            @Value("${compra.dlq}") String dlqName,
            @Value("${compra.exchange}") String exchange,
            @Value("${compra.routing-key}") String routingKey
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.messageConverter = messageConverter;
        this.consumerIdempotencyStore = consumerIdempotencyStore;
        this.compraPersistenceService = compraPersistenceService;
        this.dlqName = dlqName;
        this.exchange = exchange;
        this.routingKey = routingKey;
    }

    public DlqReprocessResult reprocessar(int maxMessages) {
        List<String> keys = new ArrayList<>();
        int reprocessed = 0;

        for (int i = 0; i < maxMessages; i++) {
            Message message = rabbitTemplate.receive(dlqName);
            if (message == null) {
                break;
            }

            Object payload = messageConverter.fromMessage(message);
            if (!(payload instanceof CompraRequest compra)) {
                log.warn(
                        "DLQ reprocess: payload não é CompraRequest ({}), mensagem descartada da DLQ",
                        payload == null ? "null" : payload.getClass().getName()
                );
                continue;
            }

            String key = compra.idempotencyKey();
            Object corrHeader = message.getMessageProperties().getHeaders()
                    .get(AmqpConstants.CORRELATION_HEADER);
            String correlationId = CorrelationSupport.resolveOrCreate(
                    CorrelationSupport.fromHeaders(
                            message.getMessageProperties().getCorrelationId(),
                            corrHeader instanceof String s ? s : null
                    )
            );

            boolean redisRemovida = consumerIdempotencyStore.delete(key);
            compraPersistenceService.marcarReprocessando(compra, correlationId);

            rabbitTemplate.convertAndSend(exchange, routingKey, compra, msg -> {
                CorrelationSupport.applyToMessage(msg, correlationId);
                msg.getMessageProperties().setHeader(AmqpConstants.IDEMPOTENCY_HEADER, key);
                return msg;
            });

            keys.add(key);
            reprocessed++;
            log.info(
                    "DLQ reprocess: key={}, redisConsumerKeyRemovida={}, correlationId={}",
                    key,
                    redisRemovida,
                    correlationId
            );
        }

        Long remaining = contarMensagens(dlqName);
        return new DlqReprocessResult(reprocessed, keys, remaining);
    }

    private Long contarMensagens(String queue) {
        return rabbitTemplate.execute(channel ->
                (long) channel.queueDeclarePassive(queue).getMessageCount()
        );
    }

    public record DlqReprocessResult(int reprocessed, List<String> idempotencyKeys, Long remainingInDlq) {
    }
}
