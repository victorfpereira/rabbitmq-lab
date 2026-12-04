# Recria a fila compra.dlq no RabbitMQ local (Management API).
# Use quando o consumer falhar com PRECONDITION_FAILED / inequivalent arg 'x-message-ttl'.
# Mensagens na DLQ são perdidas — esperado em lab.
#
# Uso (na raiz do repo ou em qualquer pasta):
#   .\scripts\recriar-compra-dlq.ps1
# Depois reinicie producer-api e consumer-worker.

$ErrorActionPreference = "Stop"
$base = "http://localhost:15672/api"
$cred = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("guest:guest"))
$headers = @{ Authorization = "Basic $cred" }
$queue = "compra.dlq"
$vhost = "%2F"

Write-Host "Deletando fila '$queue' (vhost /)..."
try {
    Invoke-RestMethod -Method Delete -Uri "$base/queues/$vhost/$queue" -Headers $headers | Out-Null
    Write-Host "OK: fila removida."
} catch {
    $code = $_.Exception.Response.StatusCode.value__
    if ($code -eq 404) {
        Write-Host "Fila já não existia (404) — ok."
    } else {
        throw
    }
}

Write-Host ""
Write-Host "Reinicie os apps para o RabbitAdmin declarar de novo com x-message-ttl:"
Write-Host "  .\mvnw.cmd -pl consumer-worker -am spring-boot:run"
Write-Host "  .\mvnw.cmd -pl producer-api -am spring-boot:run"
