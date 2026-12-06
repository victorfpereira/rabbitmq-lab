package br.com.eurekacode.mensageria.producer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;

import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

@ExtendWith(MockitoExtension.class)
class CompraTopicFanoutProducerServiceTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    private CompraTopicProducerService topicService;
    private CompraFanoutProducerService fanoutService;

    @BeforeEach
    void setUp() {
        topicService = new CompraTopicProducerService(
                rabbitTemplate,
                "compra.topic",
                "compra.criada",
                "compra.cancelada");
        fanoutService = new CompraFanoutProducerService(rabbitTemplate, "compra.fanout");
    }

    @Test
    void topicPublicaCriadaECancelada() {
        CompraRequest req = new CompraRequest("k1", "SKU", 1, "cli");

        CompraResponse criada = topicService.publicarCriada(req, "corr");
        CompraResponse cancelada = topicService.publicarCancelada(req, "corr");

        assertThat(criada.isAlreadyProcessed()).isFalse();
        assertThat(cancelada.isAlreadyProcessed()).isFalse();
        verify(rabbitTemplate).convertAndSend(
                eq("compra.topic"), eq("compra.criada"), eq(req), any(MessagePostProcessor.class));
        verify(rabbitTemplate).convertAndSend(
                eq("compra.topic"), eq("compra.cancelada"), eq(req), any(MessagePostProcessor.class));
    }

    @Test
    void fanoutPublicaNotificacao() {
        CompraRequest req = new CompraRequest("k2", "SKU", 1, "cli");
        CompraResponse out = fanoutService.publicarNotificacao(req, "corr");
        assertThat(out.isAlreadyProcessed()).isFalse();
        verify(rabbitTemplate).convertAndSend(
                eq("compra.fanout"), eq(""), eq(req), any(MessagePostProcessor.class));
    }
}
