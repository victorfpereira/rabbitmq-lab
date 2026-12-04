package br.com.eurekacode.mensageria.consumer.controller;

import br.com.eurekacode.mensageria.consumer.service.DlqReprocessService;
import br.com.eurekacode.mensageria.consumer.service.DlqReprocessService.DlqReprocessResult;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/admin/dlq")
public class DlqAdminController {

    private static final int MAX_BATCH = 100;

    private final DlqReprocessService dlqReprocessService;

    public DlqAdminController(DlqReprocessService dlqReprocessService) {
        this.dlqReprocessService = dlqReprocessService;
    }

    /**
     * Consome até {@code max} mensagens da DLQ, limpa idempotência Redis do consumer,
     * marca {@code REPROCESSANDO} no Postgres e republica no exchange principal.
     */
    @PostMapping("/reprocess")
    public DlqReprocessResult reprocess(
            @RequestParam(name = "max", defaultValue = "10") int max
    ) {
        if (max < 1 || max > MAX_BATCH) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Parâmetro max deve estar entre 1 e " + MAX_BATCH
            );
        }
        return dlqReprocessService.reprocessar(max);
    }
}
