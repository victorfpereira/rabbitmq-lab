package br.com.eurekacode.mensageria.amqp;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

class CorrelationSupportTest {

    @AfterEach
    void limparMdc() {
        CorrelationSupport.clearMdc();
    }

    @Test
    void resolvePrefereHeaderSobreTraceEUuid() {
        assertThat(CorrelationSupport.resolveOrCreate("corr-1", "trace-9")).isEqualTo("corr-1");
        assertThat(CorrelationSupport.resolveOrCreate(null, "trace-9")).isEqualTo("trace-9");
        assertThat(CorrelationSupport.resolveOrCreate("  ", null)).isNotBlank();
        assertThat(CorrelationSupport.resolveOrCreate("  hdr  ")).isEqualTo("hdr");
    }

    @Test
    void applyToMessageGravaCorrelationEHeader() {
        Message message = new Message(new byte[0], new MessageProperties());
        CorrelationSupport.applyToMessage(message, "corr-amqp");
        assertThat(message.getMessageProperties().getCorrelationId()).isEqualTo("corr-amqp");
        assertThat(message.getMessageProperties().getHeaders())
                .containsEntry(AmqpConstants.CORRELATION_HEADER, "corr-amqp");
    }

    @Test
    void fromHeadersPrefereAmqpDepoisCustom() {
        assertThat(CorrelationSupport.fromHeaders("hdr", "custom")).isEqualTo("hdr");
        assertThat(CorrelationSupport.fromHeaders(" ", "custom")).isEqualTo("custom");
        assertThat(CorrelationSupport.fromHeaders(null, null)).isNull();
    }

    @Test
    void runWithMdcPreencheELimpa() {
        CorrelationSupport.runWithMdc("corr-mdc", () ->
                assertThat(MDC.get(AmqpConstants.MDC_CORRELATION_KEY)).isEqualTo("corr-mdc"));
        assertThat(MDC.get(AmqpConstants.MDC_CORRELATION_KEY)).isNull();
        CorrelationSupport.putMdc(" ");
        assertThat(MDC.get(AmqpConstants.MDC_CORRELATION_KEY)).isNull();
    }
}
