package br.com.eurekacode.mensageria.consumer.amqp;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.CorrelationSupport;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.stereotype.Component;

/**
 * Após esgotar retries: marca a compra como {@code FALHA} e rejeita sem requeue
 * (DLX → DLQ). A mensagem permanece na DLQ para reprocessamento manual ou TTL.
 */
@Component
public class CompraFalhadaRecoverer implements MessageRecoverer {

    private static final Logger log = LoggerFactory.getLogger(CompraFalhadaRecoverer.class);

    private final CompraPersistenceService compraPersistenceService;
    private final MessageConverter messageConverter;
    private final MensageriaCounters mensageriaCounters;
    private final MessageRecoverer delegate = new RejectAndDontRequeueRecoverer();

    public CompraFalhadaRecoverer(
            CompraPersistenceService compraPersistenceService,
            MessageConverter messageConverter,
            MensageriaCounters mensageriaCounters
    ) {
        this.compraPersistenceService = compraPersistenceService;
        this.messageConverter = messageConverter;
        this.mensageriaCounters = mensageriaCounters;
    }

    @Override
    public void recover(Message message, Throwable cause) {
        marcarFalhadaSePossivel(message, cause);
        delegate.recover(message, cause);
    }

    private void marcarFalhadaSePossivel(Message message, Throwable cause) {
        try {
            Object payload = messageConverter.fromMessage(message);
            if (!(payload instanceof CompraRequest compra)) {
                log.warn("Recoverer: payload não é CompraRequest ({}), só rejeita para DLQ",
                        payload == null ? "null" : payload.getClass().getName());
                return;
            }

            Object corrHeader = message.getMessageProperties().getHeaders()
                    .get(AmqpConstants.CORRELATION_HEADER);
            String correlationId = CorrelationSupport.fromHeaders(
                    message.getMessageProperties().getCorrelationId(),
                    corrHeader instanceof String s ? s : null
            );

            CorrelationSupport.runWithMdc(correlationId, () -> {
                compraPersistenceService.marcarFalhada(compra, correlationId);
                mensageriaCounters.incrementFalhada();
                log.warn(
                        "Compra '{}' marcada como FALHA (retries esgotados → DLQ). causa={}",
                        compra.idempotencyKey(),
                        cause.getMessage()
                );
            });
        } catch (Exception ex) {
            log.error("Não foi possível persistir FALHA no recoverer; mensagem segue para DLQ", ex);
        }
    }
}
