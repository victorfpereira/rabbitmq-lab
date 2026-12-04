package br.com.eurekacode.mensageria.producer.service;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.CorrelationSupport;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class CompraTopicProducerService {

    private static final Logger log = LoggerFactory.getLogger(CompraTopicProducerService.class);

    private final RabbitTemplate rabbitTemplate;
    private final String topicExchange;
    private final String routingKeyCriada;
    private final String routingKeyCancelada;

    public CompraTopicProducerService(
            RabbitTemplate rabbitTemplate,
            @Value("${compra.topic.exchange}") String topicExchange,
            @Value("${compra.topic.routing-key-criada}") String routingKeyCriada,
            @Value("${compra.topic.routing-key-cancelada}") String routingKeyCancelada
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.topicExchange = topicExchange;
        this.routingKeyCriada = routingKeyCriada;
        this.routingKeyCancelada = routingKeyCancelada;
    }

    public CompraResponse publicarCriada(CompraRequest request, String correlationId) {
        return publicar(routingKeyCriada, request, correlationId);
    }

    public CompraResponse publicarCancelada(CompraRequest request, String correlationId) {
        return publicar(routingKeyCancelada, request, correlationId);
    }

    private CompraResponse publicar(String routingKey, CompraRequest request, String correlationId) {
        rabbitTemplate.convertAndSend(topicExchange, routingKey, request, message -> {
            CorrelationSupport.applyToMessage(message, correlationId);
            message.getMessageProperties().setHeader(
                    AmqpConstants.IDEMPOTENCY_HEADER,
                    request.idempotencyKey()
            );
            return message;
        });

        log.info(
                "Evento publicado no topic: exchange={}, routingKey={}, key={}, produto={}, correlationId={}",
                topicExchange,
                routingKey,
                request.idempotencyKey(),
                request.produtoId(),
                correlationId
        );

        return CompraResponse.accepted(request);
    }
}
