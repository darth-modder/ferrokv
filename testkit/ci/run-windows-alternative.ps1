$ErrorActionPreference = 'Stop'

$target = $env:TARGET
$profile = $env:PROFILE
$port = [int]$env:SERVER_PORT
$repo = $env:GITHUB_WORKSPACE
$outDir = Join-Path $repo "artifacts/p0-3/$target/$profile"
$stateDir = Join-Path $env:RUNNER_TEMP "p0-3-$target-state"
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
New-Item -ItemType Directory -Force -Path $stateDir | Out-Null

function Save-Asset($Uri, $Destination) {
    Invoke-WebRequest -Uri $Uri -OutFile $Destination -Headers @{ 'User-Agent' = 'FerroKV-P0-3' } | Out-Null
}

function Get-GitHubApi($Uri) {
    if (-not $env:GH_TOKEN) { throw 'GH_TOKEN is required for authenticated GitHub API requests.' }
    $headers = @{
        'User-Agent' = 'FerroKV-P0-3'
        'Accept' = 'application/vnd.github+json'
        'Authorization' = "Bearer $env:GH_TOKEN"
    }
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        try {
            return Invoke-RestMethod -Headers $headers -Uri $Uri
        } catch {
            if ($attempt -eq 3) { throw "GitHub API request failed after 3 attempts: $Uri ($($_.Exception.Message))" }
            $delay = 2 * $attempt
            Write-Host "GitHub API request failed (attempt $attempt/3); retrying in $delay seconds."
            Start-Sleep -Seconds $delay
        }
    }
}

function Get-GitHubReleaseAsset($Repository, $Tags, $DestinationDirectory, $AssetPattern = '\.zip$') {
    foreach ($tag in $Tags) {
        try {
            $release = Get-GitHubApi "https://api.github.com/repos/$Repository/releases/tags/$tag"
            $asset = $release.assets | Where-Object { $_.name -match $AssetPattern } | Select-Object -First 1
            if ($asset) {
                $file = Join-Path $DestinationDirectory $asset.name
                Save-Asset $asset.browser_download_url $file
                return $file
            }
            Write-Host "Release $Repository tag $tag has no asset matching '$AssetPattern'."
        } catch {
            Write-Host "Could not use release $Repository tag ${tag}: $($_.Exception.Message)"
        }
    }
    return $null
}

function Expand-ServerArchive($Archive, $Destination) {
    if ([IO.Path]::GetExtension($Archive) -eq '.zip') {
        Expand-Archive -Path $Archive -DestinationPath $Destination -Force
        return
    }
    throw "Expected a zip release archive, found $Archive"
}

function Find-Executable($Root, $Name) {
    $found = Get-ChildItem -Path $Root -Filter $Name -Recurse -File | Select-Object -First 1
    if (-not $found) { throw "Could not find $Name under $Root" }
    return $found.FullName
}

function Test-ServerPing {
    param([int]$ServerPort, [int]$TimeoutMs = 2000)
    $client = [Net.Sockets.TcpClient]::new()
    try {
        $connect = $client.BeginConnect('127.0.0.1', $ServerPort, $null, $null)
        if (-not $connect.AsyncWaitHandle.WaitOne(1000) -or -not $client.Connected) { return $false }
        $stream = $client.GetStream()
        $stream.ReadTimeout = $TimeoutMs
        $stream.WriteTimeout = $TimeoutMs
        $payload = [Text.Encoding]::ASCII.GetBytes("*1`r`n`$4`r`nPING`r`n")
        $stream.Write($payload, 0, $payload.Length)
        $stream.Flush()
        $buffer = New-Object byte[] 64
        $read = $stream.Read($buffer, 0, $buffer.Length)
        if ($read -le 0) { return $false }
        return ([Text.Encoding]::ASCII.GetString($buffer, 0, $read)).Contains('+PONG')
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
}

function Wait-ServerPing {
    param([int]$ServerPort, [int]$Seconds, $ServerProcess)
    for ($attempt = 0; $attempt -lt $Seconds; $attempt++) {
        if ($ServerProcess -and $ServerProcess.HasExited) { return $false }
        if (Test-ServerPing -ServerPort $ServerPort) { return $true }
        Start-Sleep -Seconds 1
    }
    return $false
}

function Start-NativeServer {
    param([string]$Exe, [string[]]$Arguments, [string]$StdoutPath, [string]$StderrPath)
    return Start-Process -FilePath $Exe -ArgumentList $Arguments -PassThru -RedirectStandardOutput $StdoutPath -RedirectStandardError $StderrPath
}

$process = $null
try {
    $serverRoot = Join-Path $env:RUNNER_TEMP "p0-3-$target"
    New-Item -ItemType Directory -Force -Path $serverRoot | Out-Null
    $exe = $null
    $serverArgs = @()

    switch ($target) {
        'valkey-windows' {
            $archive = Get-GitHubReleaseAsset 'SamuelMarks/valkey-windows' @('9.1.2', 'v9.1.2') $serverRoot
            if ($archive) {
                Expand-ServerArchive $archive (Join-Path $serverRoot 'release')
                $exe = Find-Executable (Join-Path $serverRoot 'release') 'valkey-server.exe'
                "Server source: GitHub release asset $archive" | Set-Content (Join-Path $outDir 'server-source.txt')
            } else {
                throw 'No usable release ZIP for SamuelMarks/valkey-windows tag 9.1.2 (or v9.1.2); CMake fallback is disabled because the tagged source is not a CMake project.'
            }
            $serverArgs = @('--bind', '127.0.0.1', '--port', "$port", '--save', '""', '--appendonly', 'no', '--enable-debug-command', 'yes', '--dir', $stateDir)
        }
        'memurai' {
            if ($env:MEMURAI_LEGAL_REVIEWED -ne 'true') {
                throw 'Memurai is gated. Review the p0-3-memurai-legal-pages artifact, then dispatch again with memurai_legal_reviewed=true only if the terms permit this use.'
            }
            $installOutput = @(& choco install memurai-developer.install --version 4.1.8 -y --no-progress 2>&1)
            $chocoExitCode = $LASTEXITCODE
            $installOutput | ForEach-Object { Write-Host $_ }
            if ($chocoExitCode -ne 0) {
                $installText = $installOutput -join "`n"
                if ($installText -match '(?i)EULA|licen[cs]e key|interactive|accept.*terms') {
                    throw 'Memurai needs manual licence step'
                }
                throw "Chocolatey Memurai installation failed with exit code $chocoExitCode."
            }
            $exe = Find-Executable (Join-Path $env:ProgramFiles 'Memurai') 'memurai.exe'
            $service = Get-Service -Name 'Memurai' -ErrorAction SilentlyContinue
            if ($service -and $service.Status -ne 'Stopped') {
                Stop-Service -Name 'Memurai' -Force
                $service.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(30))
            }
            $serverArgs = @('--bind', '127.0.0.1', '--port', "$port", '--save', '""', '--appendonly', 'no', '--dir', $stateDir)
            "Server source: Chocolatey memurai-developer.install 4.1.8" | Set-Content (Join-Path $outDir 'server-source.txt')
        }
        'garnet' {
            $release = Get-GitHubApi 'https://api.github.com/repos/microsoft/garnet/releases/latest'
            $asset = $release.assets | Where-Object { $_.name -match '(?i)win-x64.*\.zip$' } | Select-Object -First 1
            if (-not $asset) { throw "Garnet release $($release.tag_name) has no win-x64 ZIP asset; refusing to select another architecture." }
            $archive = Join-Path $serverRoot $asset.name
            Save-Asset $asset.browser_download_url $archive
            $releaseDir = Join-Path $serverRoot 'release'
            Expand-ServerArchive $archive $releaseDir
            $dll = Get-ChildItem -Path $releaseDir -Filter 'GarnetServer.dll' -Recurse -File | Select-Object -First 1
            $exeCandidate = Get-ChildItem -Path $releaseDir -Filter 'GarnetServer.exe' -Recurse -File | Select-Object -First 1
            if ($exeCandidate) {
                $exe = $exeCandidate.FullName
                $serverArgs = @('--port', "$port", '--bind', '127.0.0.1')
            } elseif ($dll) {
                $exe = (Get-Command dotnet).Source
                $serverArgs = @($dll.FullName, '--port', "$port", '--bind', '127.0.0.1')
            } else {
                throw 'Garnet release archive contains neither GarnetServer.exe nor GarnetServer.dll.'
            }
            "Server source: Garnet latest release $($release.tag_name), asset $($asset.name)" | Set-Content (Join-Path $outDir 'server-source.txt')
        }
        default { throw "Unknown target '$target'." }
    }

    $stdout = Join-Path $outDir 'server.stdout.log'
    $stderr = Join-Path $outDir 'server.stderr.log'
    $process = Start-NativeServer -Exe $exe -Arguments $serverArgs -StdoutPath $stdout -StderrPath $stderr
    if (-not (Wait-ServerPing -ServerPort $port -Seconds 90 -ServerProcess $process)) {
        if ($process.HasExited) { throw "Server exited during startup with code $($process.ExitCode)." }
        throw "Server did not answer PING on 127.0.0.1:${port} within 90 seconds."
    }

    $wslProject = ((& wsl.exe -d Ubuntu --exec wslpath -u $repo) -join "`n") -replace "`0", ''
    $wslProject = $wslProject.Trim()
    if ($LASTEXITCODE -ne 0) { throw 'Could not translate the workspace path into WSL.' }
    $linuxOut = ((& wsl.exe -d Ubuntu --exec wslpath -u $outDir) -join "`n") -replace "`0", ''
    $linuxOut = $linuxOut.Trim()
    if ($LASTEXITCODE -ne 0) { throw 'Could not translate the results path into WSL.' }

    $unitsListPath = Join-Path $repo 'testkit/valkey-suite/valkey-9.1.2/unit-files.txt'
    if (-not (Test-Path $unitsListPath)) { throw "Unit list not found at $unitsListPath." }
    $units = @(Get-Content -Path $unitsListPath | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne '' })
    if ($units.Count -eq 0) { throw "Unit list $unitsListPath is empty." }

    $restartCount = 0
    foreach ($unit in $units) {
        $restarted = 'no'
        $served = $false
        if ($process -and -not $process.HasExited) { $served = Test-ServerPing -ServerPort $port }
        if (-not $served) {
            if ($process -and -not $process.HasExited) {
                Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
                $process.WaitForExit()
            }
            $restartCount++
            foreach ($stream in @('stdout', 'stderr')) {
                $current = Join-Path $outDir "server.$stream.log"
                if (Test-Path $current) {
                    Move-Item -Path $current -Destination (Join-Path $outDir "server.$stream.$restartCount.log") -Force
                }
            }
            $process = Start-NativeServer -Exe $exe -Arguments $serverArgs -StdoutPath $stdout -StderrPath $stderr
            if (-not (Wait-ServerPing -ServerPort $port -Seconds 90 -ServerProcess $process)) {
                if ($process.HasExited) { throw "Server exited after restart $restartCount with code $($process.ExitCode)." }
                throw "Server did not answer PING on 127.0.0.1:${port} after restart $restartCount."
            }
            $restarted = 'yes'
        }
        wsl.exe -d Ubuntu --exec bash "$wslProject/testkit/ci/run-suite-wsl.sh" $wslProject "$port" $profile $linuxOut $target unit "$unit" "$restarted"
        if ($LASTEXITCODE -ne 0) {
            Write-Host "Unit $unit reported exit code $LASTEXITCODE; continuing with the remaining units."
        }
    }

    wsl.exe -d Ubuntu --exec bash "$wslProject/testkit/ci/run-suite-wsl.sh" $wslProject "$port" $profile $linuxOut $target score
    if ($LASTEXITCODE -ne 0) { throw "Tcl suite or applicability score failed with exit code $LASTEXITCODE." }
} finally {
    if ($process -and -not $process.HasExited) {
        Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
        $process.WaitForExit()
    }
}
