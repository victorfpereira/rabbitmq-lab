package br.com.eurekacode.mensageria.consumer.amqp;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.metrics.MensageriaCounters;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.support.ListenerExecutionFailedException;
import org.springframework.amqp.support.converter.MessageConverter;

@ExtendWith(MockitoExtension.class)
class CompraFalhadaRecovererTest {

    @Mock
    private CompraPersistenceService compraPersistenceService;

    @Mock
    private MessageConverter messageConverter;

    @Mock
    private MensageriaCounters mensageriaCounters;

    private CompraFalhadaRecoverer recoverer;

    @BeforeEach
    void setUp() {
        recoverer = new CompraFalhadaRecoverer(
                compraPersistenceService,
                messageConverter,
                mensageriaCounters);
    }

    @Test
    void marcaFalhaERejeitaParaDlq() {
        CompraRequest compra = new CompraRequest("k1", "SKU-FAIL", 1, "cli");
        MessageProperties props = new MessageProperties();
        props.setCorrelationId("corr");
        props.setHeader(AmqpConstants.CORRELATION_HEADER, "corr");
        Message message = new Message(new byte[0], props);
        when(messageConverter.fromMessage(message)).thenReturn(compra);

        assertThatThrownBy(() -> recoverer.recover(message, new IllegalStateException("boom")))
                .isInstanceOf(ListenerExecutionFailedException.class);

        verify(compraPersistenceService).marcarFalhada(eq(compra), eq("corr"));
        verify(mensageriaCounters).incrementFalhada();
    }

    @Test
    void payloadInvalidoNaoPersisteFalha() {
        Message message = new Message(new byte[0], new MessageProperties());
        when(messageConverter.fromMessage(message)).thenReturn("nao-e-compra");

        assertThatThrownBy(() -> recoverer.recover(message, new IllegalStateException("boom")))
                .isInstanceOf(ListenerExecutionFailedException.class);

        verify(compraPersistenceService, never()).marcarFalhada(any(CompraRequest.class), any());
        verify(mensageriaCounters, never()).incrementFalhada();
    }
}
