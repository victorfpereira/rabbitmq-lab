package br.com.eurekacode.mensageria.amqp;

import io.micrometer.tracing.BaggageInScope;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import java.util.function.Function;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

/**
 * Liga {@code X-Correlation-Id} ao trace ativo (baggage + fallback para traceId).
 */
@Component
public class TraceCorrelation {

    private final ObjectProvider<Tracer> tracer;

    public TraceCorrelation(ObjectProvider<Tracer> tracer) {
        this.tracer = tracer;
    }

    public String resolve(String correlationHeader) {
        return CorrelationSupport.resolveOrCreate(correlationHeader, currentTraceId());
    }

    public BaggageInScope openBaggage(String correlationId) {
        Tracer t = tracer.getIfAvailable();
        if (t == null || correlationId == null || correlationId.isBlank()) {
            return null;
        }
        return t.createBaggageInScope("correlationId", correlationId);
    }

    /**
     * Resolve correlation, preenche MDC + baggage e limpa no finally.
     */
    public <T> T call(String correlationHeader, Function<String, T> action) {
        String correlationId = resolve(correlationHeader);
        CorrelationSupport.putMdc(correlationId);
        BaggageInScope baggage = openBaggage(correlationId);
        try {
            return action.apply(correlationId);
        } finally {
            if (baggage != null) {
                baggage.close();
            }
            CorrelationSupport.clearMdc();
        }
    }

    private String currentTraceId() {
        Tracer t = tracer.getIfAvailable();
        if (t == null) {
            return null;
        }
        Span span = t.currentSpan();
        if (span == null) {
            return null;
        }
        return span.context().traceId();
    }
}
