package br.com.eurekacode.mensageria.consumer.listener;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.CorrelationSupport;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class CompraTopicCanceladaConsumer {

    private static final Logger log = LoggerFactory.getLogger(CompraTopicCanceladaConsumer.class);

    @RabbitListener(queues = "${compra.topic.queue-cancelada}")
    public void onCancelada(
            CompraRequest compra,
            @Header(name = "amqp_receivedRoutingKey", required = false) String routingKey,
            @Header(name = "amqp_correlationId", required = false) String amqpCorrelationId,
            @Header(name = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        String correlationId = CorrelationSupport.fromHeaders(amqpCorrelationId, correlationHeader);
        CorrelationSupport.runWithMdc(correlationId, () -> log.info(
                "[TOPIC-CANCELADA] fila=compra.topic.cancelada routingKey={} key={} produto={}",
                routingKey,
                compra.idempotencyKey(),
                compra.produtoId()
        ));
    }
}
