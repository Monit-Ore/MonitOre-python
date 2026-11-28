param(
    [string]$Saida = (Join-Path $PSScriptRoot "dist"),
    [string]$Python = "python",
    [switch]$SkipPip
)

# Gera os ZIPs que sao enviados para a AWS Lambda.
# Apenas os scripts canonicos entram no pacote; scripts legados e .env nunca entram.

$ErrorActionPreference = "Stop"
$origem = $PSScriptRoot
$requisitos = Join-Path $origem "requirements-lambda.txt"

if (-not (Test-Path $requisitos)) {
    throw "Arquivo nao encontrado: $requisitos"
}
New-Item -ItemType Directory -Force -Path $Saida | Out-Null

function Copiar-Dependencias([string]$destino) {
    if (-not $SkipPip) {
        Write-Host "Instalando dependencias em $destino ..."
        & $Python -m pip install --disable-pip-version-check --quiet --no-compile --target $destino -r $requisitos
        if ($LASTEXITCODE -eq 0) {
            return
        }
        Write-Warning "pip falhou; usando mysql-connector-python da instalacao local."
    }

    $linhas = & $Python -c "import mysql.connector, pathlib; print(pathlib.Path(mysql.connector.__file__).parent.parent.parent)" 2>$null
    $pacote = ($linhas | Select-Object -Last 1)
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($pacote)) {
        throw "mysql-connector-python nao encontrado. Rode: python -m pip install -r requirements.txt"
    }
    $origemPacote = Join-Path $pacote "mysql"
    if (-not (Test-Path $origemPacote)) {
        throw "Pacote mysql nao encontrado em: $pacote"
    }
    Copy-Item -Path $origemPacote -Destination (Join-Path $destino "mysql") -Recurse -Force
}

foreach ($funcao in @("limpeza", "tratamento")) {
    $palco = Join-Path ([IO.Path]::GetTempPath()) ("monitore_lambda_{0}_{1}" -f $funcao, [guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Force -Path $palco | Out-Null
    try {
        Copy-Item -Path (Join-Path $origem "$funcao.py") -Destination $palco -Force
        Copiar-Dependencias $palco

        Get-ChildItem -Path $palco -Recurse -Directory -Filter "__pycache__" -ErrorAction SilentlyContinue | Remove-Item -Recurse -Force
        Get-ChildItem -Path $palco -Recurse -File -Filter "*.pyc" -ErrorAction SilentlyContinue | Remove-Item -Force

        $zip = Join-Path $Saida "$funcao.zip"
        if (Test-Path $zip) {
            Remove-Item $zip -Force
        }
        Compress-Archive -Path (Join-Path $palco "*") -DestinationPath $zip -CompressionLevel Optimal
        Write-Host "OK: $zip"
    } finally {
        Remove-Item -Path $palco -Recurse -Force -ErrorAction SilentlyContinue
    }
}

Write-Host "Handlers: limpeza.lambda_handler | tratamento.lambda_handler | tratamento.lote_handler"
Write-Host "Nao inclua .env, credenciais AWS nem scripts legados no pacote."
