# Lanca N replicas, cada uma na sua janela do PowerShell, com os ids r<Primeiro>, r<Primeiro+1>, ...
# (sem acentos de proposito: o Windows PowerShell 5.1 le os .ps1 sem BOM como ANSI)
#
# Na pasta tpf-replica, depois de "mvn -q compile":
#   Primeiro registo (um token de /replica-token por replica):
#     .\lancar-replicas.ps1 -Tokens <t1>,<t2>,<t3>
#   Replicas ja registadas (sem tokens):
#     .\lancar-replicas.ps1 -N 3
#   Quotas diferentes (em MB, repetidas em ciclo) e outro lider:
#     .\lancar-replicas.ps1 -N 4 -QuotaMB 8,2,4,6 -Url ws://192.168.1.10:8765
param(
    [string[]]$Tokens = @(),
    [int]$N = 0,
    [string]$Url = "ws://localhost:8765",
    [long[]]$QuotaMB = @(8),
    [int]$Primeiro = 1
)

$quantas = if ($Tokens.Count -gt 0) { $Tokens.Count } else { $N }
if ($quantas -lt 1) {
    Write-Error "Indique -Tokens t1,t2,... (primeiro registo) ou -N <n> (replicas ja registadas)."
    exit 1
}
if (-not (Test-Path (Join-Path $PSScriptRoot "target\classes\tpf\ReplicaService.class"))) {
    Write-Error "Compile primeiro a replica: mvn -q compile"
    exit 1
}

for ($i = 0; $i -lt $quantas; $i++) {
    $id = "r" + ($Primeiro + $i)
    $mb = $QuotaMB[$i % $QuotaMB.Count]
    $argumentos = @($id, $Url, ($mb * 1MB))
    if ($Tokens.Count -gt 0) { $argumentos += $Tokens[$i] }
    $comando = "`$host.UI.RawUI.WindowTitle = 'replica $id'; java -cp target/classes tpf.ReplicaService " + ($argumentos -join " ")
    Start-Process powershell -WorkingDirectory $PSScriptRoot -ArgumentList "-NoExit", "-Command", $comando
    Write-Host "Lancada $id com $mb MB"
}
