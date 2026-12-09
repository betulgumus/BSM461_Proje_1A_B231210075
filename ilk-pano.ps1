$ErrorActionPreference = 'Stop'

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Docker komutu bulunamadı. Docker Desktop kurulu ve açık olmalı.'
}

Push-Location $PSScriptRoot
try {
    docker compose --profile pano up -d --wait
    if ($LASTEXITCODE -ne 0) {
        throw 'Elasticsearch ve Kibana başlatılamadı.'
    }

    $indeks = 'web-loglari-pano-deneme'
    $adres = "http://localhost:9200/$indeks"
    $simdi = [DateTime]::UtcNow.ToString('o')
    $kayitlar = @(
        @{ id = 'odeme'; yol = '/odeme'; durum = 503; sure_ms = 1800 }
        @{ id = 'urunler'; yol = '/urunler'; durum = 200; sure_ms = 110 }
    )

    foreach ($kayit in $kayitlar) {
        $govde = @{
            olay_zamani = $simdi
            yol = $kayit.yol
            durum = $kayit.durum
            sure_ms = $kayit.sure_ms
        } | ConvertTo-Json -Compress
        Invoke-RestMethod -Method Put -Uri "$adres/_doc/$($kayit.id)?refresh=wait_for" `
            -ContentType 'application/json' -Body $govde | Out-Null
    }

    $sorgu = @{ query = @{ range = @{ durum = @{ gte = 500; lt = 600 } } } } |
        ConvertTo-Json -Depth 8 -Compress
    $sonuc = Invoke-RestMethod -Method Post -Uri "$adres/_search" `
        -ContentType 'application/json' -Body $sorgu
    if ($sonuc.hits.total.value -ne 1 -or $sonuc.hits.hits[0]._id -ne 'odeme') {
        throw '5xx sorgusu tek bir /odeme kaydı döndürmeliydi.'
    }
    $sonuc.hits.hits[0]._source | Format-List
    Write-Host 'Kibana: http://localhost:5601'
    Write-Host "Discover veri görünümü: $indeks | Zaman alanı: olay_zamani"
    Write-Host 'KQL: durum >= 500 and durum < 600'
}
finally {
    Pop-Location
}
