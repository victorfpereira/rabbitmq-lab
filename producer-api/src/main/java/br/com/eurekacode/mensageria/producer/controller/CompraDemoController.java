package br.com.eurekacode.mensageria.producer.controller;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.TraceCorrelation;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import br.com.eurekacode.mensageria.producer.service.CompraFanoutProducerService;
import br.com.eurekacode.mensageria.producer.service.CompraProducerService;
import br.com.eurekacode.mensageria.producer.service.CompraTopicProducerService;
import java.util.UUID;
import java.util.function.Function;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/compras/demo")
public class CompraDemoController {

    private final CompraProducerService compraProducerService;
    private final CompraTopicProducerService compraTopicProducerService;
    private final CompraFanoutProducerService compraFanoutProducerService;
    private final TraceCorrelation traceCorrelation;

    public CompraDemoController(
            CompraProducerService compraProducerService,
            CompraTopicProducerService compraTopicProducerService,
            CompraFanoutProducerService compraFanoutProducerService,
            TraceCorrelation traceCorrelation
    ) {
        this.compraProducerService = compraProducerService;
        this.compraTopicProducerService = compraTopicProducerService;
        this.compraFanoutProducerService = compraFanoutProducerService;
        this.traceCorrelation = traceCorrelation;
    }

    @PostMapping("/ok")
    public ResponseEntity<CompraResponse> caminhoFeliz(
            @RequestHeader(value = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        return responder(correlationHeader, corr ->
                compraProducerService.publicar(novaCompra("ok-", "SKU-1"), corr));
    }

    @PostMapping("/falha")
    public ResponseEntity<CompraResponse> caminhoDlq(
            @RequestHeader(value = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        return responder(correlationHeader, corr ->
                compraProducerService.publicar(novaCompra("fail-", AmqpConstants.PRODUTO_FALHA), corr));
    }

    @PostMapping("/topic/criada")
    public ResponseEntity<CompraResponse> topicCriada(
            @RequestHeader(value = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        return responder(correlationHeader, corr ->
                compraTopicProducerService.publicarCriada(novaCompra("topic-criada-", "SKU-TOPIC-1"), corr));
    }

    @PostMapping("/topic/cancelada")
    public ResponseEntity<CompraResponse> topicCancelada(
            @RequestHeader(value = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        return responder(correlationHeader, corr ->
                compraTopicProducerService.publicarCancelada(novaCompra("topic-cancelada-", "SKU-TOPIC-2"), corr));
    }

    @PostMapping("/fanout")
    public ResponseEntity<CompraResponse> fanoutNotificacao(
            @RequestHeader(value = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        return responder(correlationHeader, corr ->
                compraFanoutProducerService.publicarNotificacao(novaCompra("fanout-", "SKU-FANOUT"), corr));
    }

    private ResponseEntity<CompraResponse> responder(
            String correlationHeader,
            Function<String, CompraResponse> acao
    ) {
        return traceCorrelation.call(correlationHeader, correlationId ->
                ResponseEntity.status(HttpStatus.ACCEPTED)
                        .header(AmqpConstants.CORRELATION_HEADER, correlationId)
                        .body(acao.apply(correlationId))
        );
    }

    private CompraRequest novaCompra(String prefixoKey, String produtoId) {
        return new CompraRequest(prefixoKey + UUID.randomUUID(), produtoId, 1, "cli-demo");
    }
}
