# RabbitMQ Lab

[![CI](https://github.com/victorfpereira/rabbitmq-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/victorfpereira/rabbitmq-lab/actions/workflows/ci.yml)

Laboratório incremental de **mensageria com RabbitMQ** em Java — espelho didático do [kafka-lab](https://github.com/victorfpereira/kafka-lab).

Guia de estudo: [`docs/evolucao-mensageria.md`](docs/evolucao-mensageria.md).  
Cobertura / JaCoCo: [`docs/cobertura-testes.md`](docs/cobertura-testes.md).

## O que aprendi: Rabbit vs Kafka

Mesmo fluxo de negócio nos dois labs (`POST /compras` → outbox → processar → DLQ/DLT). O que muda é o modelo do broker.

| No lab | RabbitMQ (aqui) | Kafka ([kafka-lab](https://github.com/victorfpereira/kafka-lab)) |
|--------|-----------------|------------------------------------------------------------------|
| Entrega | **Exchange → fila**; binding decide quem recebe | **Tópico + partições**; consumer **group** reparte partições |
| Fan-out | **Fanout exchange** ou várias filas no mesmo exchange | Vários **groups** no mesmo tópico (cada um lê o log) |
| Progresso | **Ack** (ou nack/requeue) por mensagem | **Offset** commitado por partição/group |
| Falha | Retry + **DLX/DLQ** (`compra.dlq`) | Retry Spring Kafka → tópico **DLT** (`compra.dlq`) |
| TTL mortas | `x-message-ttl` na fila DLQ | `retention.ms` no DLT |

**Iguais nos dois:** idempotência Redis, Postgres de domínio, transactional outbox, reprocess admin da DLQ/DLT, OTel/Prometheus/Grafana, CI com Testcontainers.

**Quando escolher (pelo que o lab mostra):**
- **Rabbit** — filas de trabalho, roteamento AMQP (direct/topic/fanout), ack simples, UI de management.
- **Kafka** — log de eventos, replay/offset, escala por partição, vários consumers independentes no mesmo stream.

## Objetivo

Aprender, na prática:

- publicar e consumir com **RabbitMQ** (direct / topic / fanout)
- **idempotência** (Redis) + estado de negócio (**Postgres**)
- **retry + DLQ** com reprocessamento manual e TTL
- **transactional outbox** (não publicar no broker dentro do request HTTP)
- **OpenTelemetry → Jaeger** e **Prometheus → Grafana**
- testes: **JUnit 5 + Mockito** · **JaCoCo** · ITs com Testcontainers

## O que este lab NÃO faz

Limites conscientes (YAGNI didático — não é bug):

- **Sem auth / multi-tenant / rate limit** — foco é mensageria (no kafka-lab o admin DLT tem HTTP Basic).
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
| GitHub Actions | CI com Testcontainers |

## Como subir

```bash
# 1) Infra
docker compose up -d

# 2) Testes (precisa Docker — Testcontainers)
./mvnw -pl producer-api,consumer-worker -am test   # Linux/macOS
.\mvnw.cmd -pl producer-api,consumer-worker -am test  # Windows

# Relatório JaCoCo (após test)
# abrir */target/site/jacoco/index.html

# 3) Apps — consumer primeiro
./mvnw -pl consumer-worker -am spring-boot:run
./mvnw -pl producer-api -am spring-boot:run
```

## Smoke

```bash
curl -si -X POST http://localhost:8080/compras \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-1" \
  -d '{"idempotencyKey":"compra-1","produtoId":"SKU-1","quantidade":1,"clienteId":"cli-9"}'

curl -s http://localhost:8080/compras/compra-1

docker exec -it mensageria-postgres psql -U mensageria -d mensageria \
  -c "SELECT id, idempotency_key, status, sent_at FROM outbox ORDER BY id DESC LIMIT 5;"
```

## Fluxo principal

```text
POST /compras
  → Redis (idempotência API)
  → TX Postgres: compra RECEBIDA + outbox PENDING
  → OutboxPublisher (@Scheduled) → Rabbit (direct)
  → consumer → PROCESSADA | retries → DLQ + FALHA
       ↑ POST /admin/dlq/reprocess (:8081) / TTL na DLQ

Paralelo (demos): topic + fanout (publish direto)
Observabilidade: X-Correlation-Id + traceId (Jaeger) · métricas (Grafana)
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
| Admin DLQ | `POST :8081/admin/dlq/reprocess?max=10` |

## CI

Badge no topo → workflow [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (`Build & Testcontainers`).

- Trigger: `push` / `pull_request` em `main` · `master` · `hom` · `dev`
- JDK 21 Temurin + `./mvnw -B -pl producer-api,consumer-worker -am test`
- Testcontainers (RabbitMQ / Redis / Postgres) no runner

## Testes

| Tipo | Onde | O que valida |
|------|------|--------------|
| Unitários | `*/src/test/...` (Mockito) | Outbox, idempotência, consumer, DLQ, correlation |
| Integração | `producer-api` / `consumer-worker` | Fluxo real com Testcontainers |
| Cobertura | JaCoCo | [`docs/cobertura-testes.md`](docs/cobertura-testes.md) |

```bash
./mvnw -B -pl producer-api,consumer-worker -am test
```

## Ordem do guia

Ver [`docs/evolucao-mensageria.md`](docs/evolucao-mensageria.md) (passos 1–13 + CI).

## Detalhes operacionais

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

### Redis

| App | Prefixo |
|-----|---------|
| producer | `idempotency:producer:{key}` |
| consumer | `idempotency:consumer:{key}` |

### Topologia AMQP

- Direct: `compra.exchange` → `compra.queue` (+ DLX/`compra.dlq`, TTL configurável)
- Topic / Fanout: demos

Config: `mensageria-comum` → `compra-defaults.yml` + `AmqpTopologyConfig`.
