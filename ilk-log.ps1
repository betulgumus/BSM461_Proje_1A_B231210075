param(
    [string]$GrupKodu
)

$ErrorActionPreference = 'Stop'

function Invoke-Compose {
    & docker compose @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose komutu basarisiz oldu (cikis kodu: $LASTEXITCODE)."
    }
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Docker komutu bulunamadı. Docker Desktop kurulu ve açık olmalı.'
}

Push-Location $PSScriptRoot
try {
    Invoke-Compose up -d --wait
    Invoke-Compose exec -T araclar python araclar/dogrula.py

    $uretici = @('exec', '-T', 'araclar', 'python', 'araclar/uretici.py',
        '--sablon', 'log', '--hiz', '5', '--sure', '10')
    if ($GrupKodu) {
        $uretici += @('--grup', $GrupKodu)
    }
    Invoke-Compose @uretici

    Invoke-Compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
        --bootstrap-server localhost:9092 --topic web-loglari `
        --from-beginning --max-messages 5 --timeout-ms 10000
}
finally {
    Pop-Location
}
