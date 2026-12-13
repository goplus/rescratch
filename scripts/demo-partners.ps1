#requires -Version 7.4
param([switch]$Web)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$root = Split-Path $PSScriptRoot
$demo = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ('rescratch-demo-' + [guid]::NewGuid()))
function Get-DemoPort {
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try { $listener.LocalEndpoint.Port } finally { $listener.Stop() }
}
function Invoke-DemoCLI {
    param([string[]]$Arguments, [string]$ExpectedError)
    Write-Host "rescratch $($Arguments -join ' ')"
    $output = & $cli @Arguments 2>&1
    if ($ExpectedError) {
        if ($LASTEXITCODE -eq 0 -or "$output" -notmatch $ExpectedError) { throw "Unexpected result: $output" }
        Write-Host "  $output (expected)"
    } elseif ($LASTEXITCODE -ne 0) { throw "$output" }
    else { $output }
}
$pgPort = Get-DemoPort
$apiPort = Get-DemoPort
$cluster = Join-Path $demo 'pg'
$cli = Join-Path $demo 'rescratch.exe'
$binary = Join-Path $demo 'rescratch-archive.exe'
$base = "http://127.0.0.1:$apiPort"
$apps = "$base/internal/v1/partner/apps"
$server = $null
$vite = $null
$started = $false
$original = @{}
foreach ($name in 'RESCRATCH_GIT_URL','RESCRATCH_PARTNER_TOKEN','TEST_DATABASE_URL') { $original[$name] = [Environment]::GetEnvironmentVariable($name) }
Push-Location $root
try {
    Write-Host '1/5  Build CLI and Archive, prepare a disposable local database'
    go build -o $cli ./cmd/rescratch
    if ($LASTEXITCODE) { throw 'CLI build failed' }
    go build -o $binary ./cmd/rescratch-archive
    if ($LASTEXITCODE) { throw 'Archive build failed' }
    initdb -D $cluster -U demo -A trust --locale=C -E UTF8 | Out-Null
    if ($LASTEXITCODE) { throw 'initdb failed' }
    $pgArgs = @('-D', ('"{0}"' -f $cluster), '-l', ('"{0}"' -f (Join-Path $demo 'postgres.log')), '-o', ('"-h 127.0.0.1 -p {0} -F"' -f $pgPort), '-w', 'start')
    $starter = Start-Process -FilePath pg_ctl -ArgumentList $pgArgs -WindowStyle Hidden -PassThru
    $starter.WaitForExit()
    if ($starter.ExitCode) { throw 'PostgreSQL startup failed' }
    $started = $true
    $env:TEST_DATABASE_URL = "postgres://demo@127.0.0.1:$pgPort/postgres?sslmode=disable"
    $migrationArgs = foreach ($file in Get-ChildItem migrations/*.sql | Sort-Object Name) { '-f'; $file.FullName }
    psql -X -q -v ON_ERROR_STOP=1 $env:TEST_DATABASE_URL @migrationArgs | Out-Null
    if ($LASTEXITCODE) { throw 'Migration failed' }
    $config = Join-Path $demo 'archive.yaml'
    @"
database:
  host: 127.0.0.1
  port: $pgPort
  user: demo
  name: postgres
archive:
  listen: 127.0.0.1:$apiPort
  repositories: []
blob:
  driver: local
  dir: objects
"@ | Set-Content -LiteralPath $config
    $server = Start-Process -FilePath $binary -WorkingDirectory $demo -WindowStyle Hidden -PassThru -RedirectStandardError (Join-Path $demo 'archive.log') -Environment @{
        RESCRATCH_CONFIG=$config; RESCRATCH_SELF_SERVICE="1"; RESCRATCH_PUBLIC_BROWSE="1"; RESCRATCH_DATABASE_PASSWORD=[guid]::NewGuid().ToString('N')
        RESCRATCH_STORAGE_TOKEN=[guid]::NewGuid().ToString('N'); RESCRATCH_READ_TOKEN=[guid]::NewGuid().ToString('N'); RESCRATCH_IMPORT_TOKEN=[guid]::NewGuid().ToString('N')
    }
    $env:RESCRATCH_GIT_URL = $base
    for ($i=0; $i -lt 50; $i++) {
        if ($server.HasExited) { throw (Get-Content -LiteralPath (Join-Path $demo 'archive.log') -Raw) }
        try { $a = Invoke-RestMethod -Method Post -Uri $apps -ContentType application/json -Body '{"name":"Site A"}' -MaximumRedirection 0; break }
        catch { if ($i -eq 49 -or $_.Exception.Response) { throw }; Start-Sleep -Milliseconds 100 }
    }
    Write-Host '2/5  Site A creates a repository and pushes version one'
    $env:RESCRATCH_PARTNER_TOKEN = $a.token
    $dirA = New-Item -ItemType Directory -Path (Join-Path $demo 'a')
    $dirB = New-Item -ItemType Directory -Path (Join-Path $demo 'b')
    Set-Location $dirA
    Invoke-DemoCLI @('repo','create','demo')
    Invoke-DemoCLI @('init','--repo','demo')
    Set-Content hello.txt 'version one'
    $first = Invoke-DemoCLI @('push','-m','one')
    Write-Host $first
    Write-Host '3/5  Onboard site B without a restart. Read succeeds, write fails'
    $b = Invoke-RestMethod -Method Post -Uri $apps -ContentType application/json -Body '{"name":"Site B"}' -MaximumRedirection 0
    $env:RESCRATCH_PARTNER_TOKEN = $b.token
    Set-Location $dirB
    Invoke-DemoCLI @('init','--repo','demo')
    if ((Get-Content hello.txt) -ne 'version one') { throw 'Wrong first version' }
    Set-Content hello.txt 'foreign change'
    Invoke-DemoCLI @('push','-m','foreign') '403'
    Set-Content hello.txt 'version one'
    Write-Host '4/5  Rotate credentials, push again and read both versions'
    $headers = @{Authorization="Bearer $($a.recoveryKey)"}
    $next = Invoke-RestMethod -Method Post -Uri "$apps/$($a.appId)/tokens" -Headers $headers -MaximumRedirection 0
    Invoke-RestMethod -Method Delete -Uri "$apps/$($a.appId)/tokens/$($a.tokenId)" -Headers $headers -MaximumRedirection 0 | Out-Null
    Set-Location $dirA
    $env:RESCRATCH_PARTNER_TOKEN = $a.token
    Invoke-DemoCLI @('pull') '401'
    $env:RESCRATCH_PARTNER_TOKEN = $next.token
    Set-Content hello.txt 'version two'
    Invoke-DemoCLI @('push','-m','two')
    Set-Location $dirB
    $env:RESCRATCH_PARTNER_TOKEN = $b.token
    Invoke-DemoCLI @('pull')
    if ((Get-Content hello.txt) -ne 'version two') { throw 'Wrong second version' }
    $old = Invoke-DemoCLI @('repo','cat','hello.txt','--commit',$first)
    if ($old -ne 'version one') { throw 'Historical read failed' }
    Write-Host "  $old -> $(Get-Content hello.txt)"
    Set-Location $root
    Write-Host '5/5  Verify import, concurrent retries and an independent copy with a local fixture'
    go test -count=1 ./cmd/rescratch -run '^(TestImportWithoutSync|TestAnonymousApp|TestPartnerRepository)$'
    if ($LASTEXITCODE -or $server.HasExited) { throw 'Import or service failed' }
    Write-Host 'PASS: one Archive process throughout the CLI demo.'
    if ($Web) {
        $port = Get-DemoPort
        $vite = Start-Process node -WorkingDirectory (Resolve-Path web) -WindowStyle Hidden -PassThru -Environment @{ARCHIVE_PROXY_TARGET=$base; ARCHIVE_BROWSE_TARGET=$base} -ArgumentList "node_modules/vite/bin/vite.js --host 127.0.0.1 --port $port --strictPort"
        $page = "http://127.0.0.1:$port/partners"
        for ($i=0; $i -lt 50; $i++) {
            if ($vite.HasExited) { throw 'Vite failed. Install web dependencies first.' }
            try { Invoke-WebRequest -Uri $page -MaximumRedirection 0 | Out-Null; break }
            catch { if ($i -eq 49) { throw }; Start-Sleep -Milliseconds 100 }
        }
        Write-Host "请打开 $page 创建新应用，保存应用 ID、恢复密钥和 Access Token。"
        Write-Host '可用已有仓库 demo 验证读取。请保持本窗口开启。'
        Read-Host '验收完成后按回车关闭临时服务并清理数据' | Out-Null
    }
} finally {
    Pop-Location
    foreach ($name in $original.Keys) { [Environment]::SetEnvironmentVariable($name,$original[$name]) }
    if ($vite -and !$vite.HasExited) { $vite.Kill(); $vite.WaitForExit() }
    if ($server -and !$server.HasExited) { $server.Kill(); $server.WaitForExit() }
    if ($started) { pg_ctl -D $cluster -m fast -w stop | Out-Null }
    $tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath())
    if ($demo.Parent.FullName -eq $tempRoot.TrimEnd('\','/') -and $demo.Name -match '^rescratch-demo-[a-f0-9-]{36}$') {
        Remove-Item -LiteralPath $demo.FullName -Recurse -Force
    }
}
