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
public class CompraFanoutProducerService {

    private static final Logger log = LoggerFactory.getLogger(CompraFanoutProducerService.class);

    private final RabbitTemplate rabbitTemplate;
    private final String fanoutExchange;

    public CompraFanoutProducerService(
            RabbitTemplate rabbitTemplate,
            @Value("${compra.fanout.exchange}") String fanoutExchange
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.fanoutExchange = fanoutExchange;
    }

    public CompraResponse publicarNotificacao(CompraRequest request, String correlationId) {
        rabbitTemplate.convertAndSend(fanoutExchange, "", request, message -> {
            CorrelationSupport.applyToMessage(message, correlationId);
            message.getMessageProperties().setHeader(
                    AmqpConstants.IDEMPOTENCY_HEADER,
                    request.idempotencyKey()
            );
            return message;
        });

        log.info(
                "Notificação publicada no fanout: exchange={}, key={}, produto={}, correlationId={}",
                fanoutExchange,
                request.idempotencyKey(),
                request.produtoId(),
                correlationId
        );

        return CompraResponse.accepted(request);
    }
}
