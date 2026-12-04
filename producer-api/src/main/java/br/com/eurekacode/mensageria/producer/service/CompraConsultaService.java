package br.com.eurekacode.mensageria.producer.service;

import br.com.eurekacode.mensageria.domain.CompraPersistenceService;
import br.com.eurekacode.mensageria.dto.CompraView;
import java.util.Optional;
import org.springframework.stereotype.Service;

@Service
public class CompraConsultaService {

    private final CompraPersistenceService compraPersistenceService;

    public CompraConsultaService(CompraPersistenceService compraPersistenceService) {
        this.compraPersistenceService = compraPersistenceService;
    }

    public Optional<CompraView> buscarPorIdempotencyKey(String idempotencyKey) {
        return compraPersistenceService.buscarPorIdempotencyKey(idempotencyKey).map(CompraView::from);
    }
}
