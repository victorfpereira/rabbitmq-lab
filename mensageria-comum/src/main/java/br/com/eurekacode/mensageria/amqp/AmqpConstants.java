package br.com.eurekacode.mensageria.amqp;

public final class AmqpConstants {

    public static final String IDEMPOTENCY_HEADER = "Idempotency-Key";
    public static final String CORRELATION_HEADER = "X-Correlation-Id";
    public static final String MDC_CORRELATION_KEY = "correlationId";
    public static final String PRODUTO_FALHA = "SKU-FAIL";

    public static final String REDIS_PRODUCER_PREFIX = "idempotency:producer:";
    public static final String REDIS_CONSUMER_PREFIX = "idempotency:consumer:";

    private AmqpConstants() {
    }
}

