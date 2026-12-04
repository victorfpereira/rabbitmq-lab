# Mensageria — lab Spring Boot + RabbitMQ

Laboratório incremental de **mensageria** em Java: do `POST /compras` até outbox, DLQ, tracing e métricas — com producer e consumer em processos separados.

Guia da evolução (ordem dos passos e conceitos): [`docs/evolucao-mensageria.md`](docs/evolucao-mensageria.md).

## Objetivo

Aprender, na prática:

- publicar e consumir com **RabbitMQ** (direct / topic / fanout)
- **idempotência** (Redis) + estado de negócio (**Postgres**)
- **retry + DLQ** com reprocessamento manual e TTL
- **transactional outbox** (não publicar no broker dentro do request HTTP)
- **OpenTelemetry → Jaeger** e **Prometheus → Grafana**

## O que este lab NÃO faz

Limites conscientes (YAGNI didático — não é bug):

- **Sem auth / multi-tenant / rate limit** — foco é mensageria.
- **Sem claim/lock no outbox** — crash entre publish e `SENT` pode republicar; a idempotência do consumer absorve.
- **Demos topic/fanout publicam direto** no broker (atalho); só o `POST /compras` usa outbox.
- **Sem máquina de estados rígida** em `CompraStatus` — transitions simples via upsert.
- **`ddl-auto: update`** — schema de lab, não Flyway/Liquibase de produção.
- **Admin DLQ sem proteção** (`POST /admin/dlq/reprocess` aberto no worker).
- **Um scheduler outbox por processo** — não modela frota de publishers concorrentes.

## Stack

| Peça | Uso |
|------|-----|
| Java 21 / Spring Boot 4.2 | apps multi-módulo Maven |
| `producer-api` **:8080** | HTTP + outbox + demos |
| `consumer-worker` **:8081** | `@RabbitListener` + DLQ admin |
| `mensageria-comum` | DTOs, topologia AMQP, JPA, métricas |
| RabbitMQ / Redis / Postgres | broker, idempotência, domínio |
| Jaeger / Prometheus / Grafana | traces e métricas |

## Como subir (rápido)

```bash
# 1) Infra
docker compose up -d

# 2) Testes (precisa Docker — Testcontainers)
./mvnw -pl producer-api,consumer-worker -am test   # Linux/macOS
.\mvnw.cmd -pl producer-api,consumer-worker -am test  # Windows

# 3) Apps — consumer primeiro
./mvnw -pl consumer-worker -am spring-boot:run
./mvnw -pl producer-api -am spring-boot:run
```

Smoke:

```bash
curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-1" \
  -d '{"idempotencyKey":"compra-1","produtoId":"SKU-1","quantidade":1,"clienteId":"cli-9"}'

curl -s http://localhost:8080/compras/compra-1
```

## Links úteis (com compose no ar)

| Serviço | URL |
|---------|-----|
| RabbitMQ Management | http://localhost:15672 (`guest`/`guest`) |
| Jaeger | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (`admin`/`admin`) → **Mensageria Lab** |
| Health producer / consumer | http://localhost:8080/actuator/health · http://localhost:8081/actuator/health |
| Prometheus scrape | http://localhost:8080/actuator/prometheus · `:8081` |

## Mapa dos conceitos

```text
POST /compras
    → Redis (idempotência API)
    → TX Postgres: compra RECEBIDA + outbox PENDING
    → OutboxPublisher (@Scheduled) → Rabbit (direct)
    → consumer → PROCESSADA | retries → DLQ + FALHA
         ↑ reprocess admin (:8081) / TTL na DLQ

Paralelo (demos): topic + fanout (publish direto)
Observabilidade: X-Correlation-Id + traceId (Jaeger) · métricas (Grafana)
```

| Conceito | Onde no lab |
|----------|-------------|
| Direct / DLX / DLQ | `compra.exchange` → `compra.queue` → `compra.dlq` |
| Topic / Fanout | demos `/compras/demo/topic/*` e `/fanout` |
| Idempotência | Redis `idempotency:producer:*` / `consumer:*` |
| Outbox | tabela `outbox` + scheduler no producer |
| Persistência | tabela `compra` (`RECEBIDA`…`PROCESSADA`/`FALHA`) |
| Tracing | OTel → Jaeger (OTLP `:4318`) |
| Métricas | `/actuator/prometheus` → Prometheus → Grafana |

## Ordem do guia (`docs/evolucao-mensageria.md`)

1. Compra + direct + idempotência  
2. Retry + DLQ  
3. Topic  
4. Fanout  
5. Redis  
6. Split producer / consumer  
7. Correlation id + health  
8. Postgres  
9. TTL + reprocess DLQ  
10. OpenTelemetry / Jaeger  
11. Outbox  
12. Prometheus / Grafana  
13. **CI GitHub Actions**

## Estrutura do repo

```
mensageria/
├── .github/workflows/ci.yml
├── docker-compose.yml
├── observability/          # Prometheus + Grafana provision
├── scripts/                # ex.: recriar-compra-dlq.ps1
├── docs/evolucao-mensageria.md
├── mensageria-comum/
├── producer-api/
└── consumer-worker/
```

## CI

Workflow: [`.github/workflows/ci.yml`](.github/workflows/ci.yml)

- Trigger: `push` / `pull_request` em `main`, `master`, `hom`, `dev`
- Runner: `ubuntu-latest` (Docker disponível para Testcontainers)
- Comando: `./mvnw -B -pl producer-api,consumer-worker -am test`

---

## Detalhes operacionais

### Módulos e portas

| Módulo | Papel | Porta |
|--------|-------|-------|
| `mensageria-comum` | DTOs, topologia AMQP, Redis, JPA, defaults OTel/métricas | — |
| `producer-api` | `POST/GET /compras` + demos + outbox publisher | **8080** |
| `consumer-worker` | listeners + DLQ admin | **8081** |

### Schema (Hibernate `ddl-auto: update`)

**compra:** `id`, `idempotency_key` (unique), `produto_id`, `quantidade`, `cliente_id`, `status` (`RECEBIDA`\|`PROCESSADA`\|`FALHA`\|`REPROCESSANDO`), `correlation_id`, `created_at`, `updated_at`.

**outbox:** `id`, `idempotency_key` (unique), `exchange`, `routing_key`, `payload` (JSON), `correlation_id`, `status` (`PENDING`\|`SENT`), `created_at`, `sent_at`.

### Testes locais

```bash
./mvnw -pl producer-api,consumer-worker -am test
```

| Módulo | Classe | O que valida |
|--------|--------|--------------|
| `producer-api` | `CompraProducerIdempotencyTest` | POST + Redis + outbox SENT + 1 msg na fila |
| `producer-api` | `OutboxPatternTest` | TX `RECEBIDA` + outbox → Rabbit |
| `producer-api` | `CompraConsultaTest` | GET `/compras/{key}` |
| `consumer-worker` | `CompraConsumerTest` | `PROCESSADA` / `FALHA` + DLQ |
| `consumer-worker` | `DlqReprocessTest` | reprocess limpa Redis → `PROCESSADA` |

### Outbox (caminho principal do POST)

O POST **não** chama `RabbitTemplate` direto:

1. Idempotência Redis (fallback Postgres)  
2. TX: `compra=RECEBIDA` + `outbox=PENDING`  
3. `OutboxPublisher` publica e marca `SENT`  
4. Consumer → `PROCESSADA` / `FALHA`

Demos topic/fanout e reprocess DLQ publicam direto (atalhos).

```bash
docker exec -it mensageria-postgres psql -U mensageria -d mensageria \
  -c "SELECT id, idempotency_key, status, sent_at FROM outbox ORDER BY id DESC LIMIT 10;"
```

### Demos e DLQ

```bash
curl -s -X POST http://localhost:8080/compras/demo/ok
curl -s -X POST http://localhost:8080/compras/demo/falha
curl -s -X POST http://localhost:8080/compras/demo/topic/criada
curl -s -X POST http://localhost:8080/compras/demo/fanout
curl -s -X POST "http://localhost:8081/admin/dlq/reprocess?max=10"
```

Se aparecer `PRECONDITION_FAILED` / `inequivalent arg 'x-message-ttl'` na `compra.dlq`:

```powershell
.\scripts\recriar-compra-dlq.ps1
# ou Delete na UI http://localhost:15672 → Queues → compra.dlq
```

### Observabilidade

- Traces: OTLP → Jaeger; logs `[corr=... trace=...]`
- Metrics OTLP **off** (Jaeger não aceita `/v1/metrics`); use Prometheus
- Métricas: `mensageria_compras`, `mensageria_outbox`, `mensageria_rabbit_queue_messages`, contadores `mensageria_producer_*` / `mensageria_consumer_*` / `mensageria_outbox_published_total`

Desligar traces:

```yaml
management:
  tracing:
    export:
      enabled: false
```

### Redis

| App | Prefixo |
|-----|---------|
| producer | `idempotency:producer:{key}` |
| consumer | `idempotency:consumer:{key}` |

### Topologia AMQP

- Direct: `compra.exchange` → `compra.queue` (+ DLX/`compra.dlq`, TTL configurável)
- Topic / Fanout: demos

Config: `mensageria-comum` → `compra-defaults.yml` + `AmqpTopologyConfig`.
