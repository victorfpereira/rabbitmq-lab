package br.com.eurekacode.mensageria.amqp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.tracing.BaggageInScope;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;

@ExtendWith(MockitoExtension.class)
class TraceCorrelationTest {

    @Mock
    private ObjectProvider<Tracer> tracerProvider;

    @Test
    void resolveSemTracerUsaHeaderOuGera() {
        when(tracerProvider.getIfAvailable()).thenReturn(null);
        TraceCorrelation tc = new TraceCorrelation(tracerProvider);
        assertThat(tc.resolve("corr-1")).isEqualTo("corr-1");
        assertThat(tc.resolve(null)).isNotBlank();
    }

    @Test
    void callAbreBaggageELimpa() {
        Tracer tracer = mock(Tracer.class);
        Span span = mock(Span.class);
        TraceContext ctx = mock(TraceContext.class);
        BaggageInScope baggage = mock(BaggageInScope.class);
        when(tracerProvider.getIfAvailable()).thenReturn(tracer);
        when(tracer.currentSpan()).thenReturn(span);
        when(span.context()).thenReturn(ctx);
        when(ctx.traceId()).thenReturn("trace-xyz");
        when(tracer.createBaggageInScope(anyString(), anyString())).thenReturn(baggage);

        TraceCorrelation tc = new TraceCorrelation(tracerProvider);
        String out = tc.call(null, id -> id);

        assertThat(out).isEqualTo("trace-xyz");
        verify(baggage).close();
    }
}
