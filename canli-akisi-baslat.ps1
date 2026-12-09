param(
    [ValidateSet('hata-orani', 'yanit-suresi')]
    [string]$Analiz = 'hata-orani',
    [ValidatePattern('^[A-Za-z0-9]+$')]
    [string]$GrupKodu
)

$ErrorActionPreference = 'Stop'

$checkpoint = @{
    'hata-orani' = 's3a://islenmis/_checkpoint/web-log-canli'
    'yanit-suresi' = 's3a://islenmis/_checkpoint/web-log-yanit-suresi-canli'
}[$Analiz]
$sparkArgs = @('--analiz', $Analiz, '--cikti', 'elasticsearch', '--canli')
if ($GrupKodu) {
    $grup = $GrupKodu.ToLowerInvariant()
    $checkpoint += "-$grup"
    $sparkArgs += @('--grup', $grup, '--watermark-dakika', '3')
}
$sparkArgs += @('--checkpoint', $checkpoint)

$docker = Get-Command docker.exe -CommandType Application -ErrorAction SilentlyContinue
if (-not $docker) {
    throw 'Docker CLI bulunamadi. Docker Desktop acildiktan sonra yeni PowerShell penceresinde deneyin.'
}

Push-Location $PSScriptRoot
try {
    & $docker.Source compose --profile pano up -d --wait
    if ($LASTEXITCODE -ne 0) {
        throw 'Proje servisleri baslatilamadi. Docker Desktop motorunun acik oldugunu kontrol edin.'
    }

    if ($GrupKodu) {
        & $docker.Source compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
            --bootstrap-server localhost:9092 --create --if-not-exists `
            --topic "web-loglari-$grup" --partitions 4 --replication-factor 1
        if ($LASTEXITCODE -ne 0) {
            throw 'Grubun Kafka konusu hazirlanamadi.'
        }
    }

    & $docker.Source compose exec -T spark spark-submit is/web_log_akis.py @sparkArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Spark isinden cikis kodu: $LASTEXITCODE"
    }
}
finally {
    Pop-Location
}
