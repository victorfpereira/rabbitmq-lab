package br.com.eurekacode.mensageria.domain;

import br.com.eurekacode.mensageria.dto.CompraRequest;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CompraPersistenceService {

    private final CompraRepository compraRepository;

    public CompraPersistenceService(CompraRepository compraRepository) {
        this.compraRepository = compraRepository;
    }

    @Transactional(readOnly = true)
    public Optional<Compra> buscarPorIdempotencyKey(String idempotencyKey) {
        return compraRepository.findByIdempotencyKey(idempotencyKey);
    }

    /**
     * Grava a compra como {@link CompraStatus#RECEBIDA} no producer (mesma TX do outbox).
     * Se a chave já existir, devolve o registro atual sem sobrescrever status terminal.
     */
    @Transactional
    public Compra registrarRecebida(CompraRequest request, String correlationId) {
        Optional<Compra> existente = compraRepository.findByIdempotencyKey(request.idempotencyKey());
        if (existente.isPresent()) {
            return existente.get();
        }
        return salvarOuAtualizar(request, correlationId, CompraStatus.RECEBIDA);
    }

    @Transactional
    public Compra marcarProcessada(CompraRequest request, String correlationId) {
        return salvarOuAtualizar(request, correlationId, CompraStatus.PROCESSADA);
    }

    @Transactional
    public Compra marcarFalhada(CompraRequest request, String correlationId) {
        return salvarOuAtualizar(request, correlationId, CompraStatus.FALHA);
    }

    @Transactional
    public Compra marcarReprocessando(CompraRequest request, String correlationId) {
        return salvarOuAtualizar(request, correlationId, CompraStatus.REPROCESSANDO);
    }

    private Compra salvarOuAtualizar(CompraRequest request, String correlationId, CompraStatus status) {
        Compra compra = compraRepository.findByIdempotencyKey(request.idempotencyKey())
                .orElseGet(Compra::new);

        compra.setIdempotencyKey(request.idempotencyKey());
        compra.setProdutoId(request.produtoId());
        compra.setQuantidade(request.quantidade());
        compra.setClienteId(request.clienteId());
        compra.setCorrelationId(correlationId);
        compra.setStatus(status);

        return compraRepository.save(compra);
    }
}
