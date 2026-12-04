package br.com.eurekacode.mensageria.amqp;

import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;

public final class CorrelationSupport {

    private CorrelationSupport() {
    }

    public static String resolveOrCreate(String headerValue) {
        return resolveOrCreate(headerValue, null);
    }

    /**
     * Preferência: header {@code X-Correlation-Id} → traceId ativo (OTel) → UUID.
     * Assim, sem header explícito, o correlation alinha com o trace distribuído.
     */
    public static String resolveOrCreate(String headerValue, String activeTraceId) {
        if (headerValue != null && !headerValue.isBlank()) {
            return headerValue.trim();
        }
        if (activeTraceId != null && !activeTraceId.isBlank()) {
            return activeTraceId.trim();
        }
        return UUID.randomUUID().toString();
    }

    public static void applyToMessage(Message message, String correlationId) {
        message.getMessageProperties().setCorrelationId(correlationId);
        message.getMessageProperties().setHeader(AmqpConstants.CORRELATION_HEADER, correlationId);
    }

    public static String fromHeaders(String amqpCorrelationId, String customHeader) {
        if (amqpCorrelationId != null && !amqpCorrelationId.isBlank()) {
            return amqpCorrelationId;
        }
        if (customHeader != null && !customHeader.isBlank()) {
            return customHeader;
        }
        return null;
    }

    public static void putMdc(String correlationId) {
        if (correlationId != null && !correlationId.isBlank()) {
            MDC.put(AmqpConstants.MDC_CORRELATION_KEY, correlationId);
        }
    }

    public static void clearMdc() {
        MDC.remove(AmqpConstants.MDC_CORRELATION_KEY);
    }

    public static void runWithMdc(String correlationId, Runnable action) {
        putMdc(correlationId);
        try {
            action.run();
        } finally {
            clearMdc();
        }
    }
}
