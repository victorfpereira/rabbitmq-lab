package br.com.eurekacode.mensageria.consumer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.MessageConverter;

@ExtendWith(MockitoExtension.class)
class DlqReprocessServiceTest {

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private MessageConverter messageConverter;

    @Mock
    private IdempotencyStore<Boolean> consumerIdempotencyStore;

    @Mock
    private CompraPersistenceService compraPersistenceService;

    @Mock
    private Channel channel;

    @Mock
    private AMQP.Queue.DeclareOk declareOk;

    private DlqReprocessService service;

    @BeforeEach
    void setUp() {
        service = new DlqReprocessService(
                rabbitTemplate,
                messageConverter,
                consumerIdempotencyStore,
                compraPersistenceService,
                "compra.dlq",
                "compra.exchange",
                "compra.criada");
    }

    @Test
    void reprocessarConsomeLimpaRedisERepublica() {
        CompraRequest compra = new CompraRequest("k1", "SKU-OK", 1, "cli");
        MessageProperties props = new MessageProperties();
        props.setCorrelationId("corr");
        props.setHeader(AmqpConstants.CORRELATION_HEADER, "corr");
        Message message = new Message(new byte[0], props);

        when(rabbitTemplate.receive("compra.dlq")).thenReturn(message, (Message) null);
        when(messageConverter.fromMessage(message)).thenReturn(compra);
        when(consumerIdempotencyStore.delete("k1")).thenReturn(true);
        when(rabbitTemplate.execute(any())).thenAnswer(inv -> {
            var callback = inv.getArgument(0, org.springframework.amqp.rabbit.core.ChannelCallback.class);
            when(declareOk.getMessageCount()).thenReturn(0);
            when(channel.queueDeclarePassive("compra.dlq")).thenReturn(declareOk);
            return callback.doInRabbit(channel);
        });

        var result = service.reprocessar(5);

        assertThat(result.reprocessed()).isEqualTo(1);
        assertThat(result.idempotencyKeys()).containsExactly("k1");
        assertThat(result.remainingInDlq()).isZero();
        verify(compraPersistenceService).marcarReprocessando(eq(compra), eq("corr"));
        verify(rabbitTemplate).convertAndSend(
                eq("compra.exchange"),
                eq("compra.criada"),
                eq(compra),
                any(MessagePostProcessor.class));
    }
}
