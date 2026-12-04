package br.com.eurekacode.mensageria.producer.controller;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.amqp.TraceCorrelation;
import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import br.com.eurekacode.mensageria.dto.CompraView;
import br.com.eurekacode.mensageria.producer.service.CompraConsultaService;
import br.com.eurekacode.mensageria.producer.service.CompraProducerService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/compras")
public class CompraController {

    private final CompraProducerService compraProducerService;
    private final CompraConsultaService compraConsultaService;
    private final TraceCorrelation traceCorrelation;

    public CompraController(
            CompraProducerService compraProducerService,
            CompraConsultaService compraConsultaService,
            TraceCorrelation traceCorrelation
    ) {
        this.compraProducerService = compraProducerService;
        this.compraConsultaService = compraConsultaService;
        this.traceCorrelation = traceCorrelation;
    }

    @GetMapping("/{idempotencyKey}")
    public ResponseEntity<CompraView> buscar(@PathVariable String idempotencyKey) {
        return compraConsultaService.buscarPorIdempotencyKey(idempotencyKey)
                .map(ResponseEntity::ok)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Compra não encontrada para idempotencyKey=" + idempotencyKey
                ));
    }

    @PostMapping
    public ResponseEntity<CompraResponse> criar(
            @Valid @RequestBody CompraRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyHeader,
            @RequestHeader(value = AmqpConstants.CORRELATION_HEADER, required = false) String correlationHeader
    ) {
        return traceCorrelation.call(correlationHeader, correlationId -> {
            CompraRequest efetiva = resolverRequest(request, idempotencyHeader);
            CompraResponse response = compraProducerService.publicar(efetiva, correlationId);

            HttpStatus status = response.isAlreadyProcessed()
                    ? HttpStatus.OK
                    : HttpStatus.ACCEPTED;

            return ResponseEntity.status(status)
                    .header(AmqpConstants.CORRELATION_HEADER, correlationId)
                    .body(response);
        });
    }

    private CompraRequest resolverRequest(CompraRequest request, String idempotencyHeader) {
        String key = primeiraNaoVazia(request.idempotencyKey(), idempotencyHeader);
        if (key == null) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Informe idempotencyKey no body ou o header Idempotency-Key"
            );
        }
        return new CompraRequest(key, request.produtoId(), request.quantidade(), request.clienteId());
    }

    private String primeiraNaoVazia(String bodyKey, String headerKey) {
        if (bodyKey != null && !bodyKey.isBlank()) {
            return bodyKey.trim();
        }
        if (headerKey != null && !headerKey.isBlank()) {
            return headerKey.trim();
        }
        return null;
    }
}
