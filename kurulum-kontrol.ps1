$ErrorActionPreference = 'Stop'

$docker = Get-Command docker.exe -CommandType Application -ErrorAction SilentlyContinue
if (-not $docker) {
    $kurulumlar = @(
        (Join-Path $env:ProgramFiles 'Docker\Docker'),
        (Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop')
    )
    foreach ($kurulum in $kurulumlar) {
        $bin = Join-Path $kurulum 'resources\bin'
        if (Test-Path -LiteralPath (Join-Path $bin 'docker.exe')) {
            $env:Path = "$bin;$env:Path"
            break
        }
    }
    $docker = Get-Command docker.exe -CommandType Application -ErrorAction SilentlyContinue
}
if (-not $docker) {
    throw 'Docker CLI bulunamadı. Docker Desktop kurulumunu Windows Başlat menüsünden kontrol edin.'
}

& $docker.Source version
if ($LASTEXITCODE -ne 0) {
    throw 'Docker CLI bulundu ancak motora bağlanamadı. Docker Desktop açıldıktan sonra yeniden deneyin.'
}

& $docker.Source compose version
if ($LASTEXITCODE -ne 0) {
    throw 'Docker Compose çalıştırılamadı.'
}

Push-Location $PSScriptRoot
try {
    & $docker.Source compose --profile pano config --quiet
    if ($LASTEXITCODE -ne 0) {
        throw 'Başlangıç kitinin Compose yapılandırması doğrulanamadı.'
    }
}
finally {
    Pop-Location
}
Write-Host 'Docker motoru, Compose ve pano profili hazır.'
