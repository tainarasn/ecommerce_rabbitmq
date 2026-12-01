# Abre uma janela do PowerShell para cada processo do sistema.
# Uso (na raiz do projeto):  powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1

$raiz = Split-Path -Parent $PSScriptRoot

$processos = @(
    @{ Nome = "Estoque";         Cmd = "python estoque/main.py" },
    @{ Nome = "Pagamento";       Cmd = "python pagamento/main.py" },
    @{ Nome = "Entrega";         Cmd = "python entrega/main.py" },
    @{ Nome = "Promocoes";       Cmd = "python promocoes/main.py" },
    @{ Nome = "Mock Pagamento";  Cmd = "python mock_pagamento/main.py" },
    @{ Nome = "API Gateway";     Cmd = "python principal/main.py" },
    @{ Nome = "Frontend";        Cmd = "python -m http.server 8080 --directory frontend" }
)

# No Windows dois processos conseguem escutar na mesma porta sem erro, e o RabbitMQ divide
# as mensagens entre as copias. Por isso, se algo ja estiver rodando, nao sobe nada.
$portas = 5000, 5001, 5002, 5003, 8080
$emUso = @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $portas -contains $_.LocalPort } |
    Select-Object -ExpandProperty LocalPort -Unique | Sort-Object)

# Entrega e Promocoes nao usam porta: procura os processos pelo nome do arquivo.
$jaRodando = @(Get-CimInstance Win32_Process -Filter "Name like 'python%'" |
    Where-Object { $_.CommandLine -match '(estoque|pagamento|entrega|promocoes|mock_pagamento|principal)[/\\]main\.py|http\.server 8080' })

if ($emUso.Count -gt 0 -or $jaRodando.Count -gt 0) {
    Write-Host "O sistema (ou parte dele) ja esta rodando. Nada foi iniciado." -ForegroundColor Red
    if ($emUso.Count -gt 0) { Write-Host "Portas em uso: $($emUso -join ', ')" -ForegroundColor Yellow }
    foreach ($proc in $jaRodando) { Write-Host "  PID $($proc.ProcessId): $($proc.CommandLine)" -ForegroundColor Yellow }
    Write-Host "Feche as janelas dos servicos (ou encerre esses processos) e rode o script de novo."
    exit 1
}

foreach ($p in $processos) {
    Start-Process powershell -WorkingDirectory $raiz -ArgumentList "-NoExit", "-Command", "`$Host.UI.RawUI.WindowTitle = '$($p.Nome)'; $($p.Cmd)"
    Start-Sleep -Milliseconds 400
}

Write-Host "Tudo iniciado. Abra http://localhost:8080 no navegador."
