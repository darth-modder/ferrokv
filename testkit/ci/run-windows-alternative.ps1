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

function Get-GitHubReleaseAsset($Repository, $Tags, $DestinationDirectory) {
    $headers = @{ 'User-Agent' = 'FerroKV-P0-3'; 'Accept' = 'application/vnd.github+json' }
    foreach ($tag in $Tags) {
        try {
            $release = Invoke-RestMethod -Headers $headers -Uri "https://api.github.com/repos/$Repository/releases/tags/$tag"
            $asset = $release.assets | Where-Object { $_.name -match '\.zip$' } | Select-Object -First 1
            if ($asset) {
                $file = Join-Path $DestinationDirectory $asset.name
                Save-Asset $asset.browser_download_url $file
                return $file
            }
        } catch {
            Write-Host "No usable release asset for $Repository tag $tag; trying next option."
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
                $source = Join-Path $serverRoot 'source'
                git clone --quiet --depth 1 --branch 9.1.2 https://github.com/SamuelMarks/valkey-windows.git $source
                if ($LASTEXITCODE -ne 0) { throw 'Could not fetch valkey-windows tag 9.1.2.' }
                $build = Join-Path $serverRoot 'build'
                cmake -S $source -B $build -A x64
                if ($LASTEXITCODE -ne 0) { throw 'CMake configure failed for valkey-windows.' }
                cmake --build $build --config Release --parallel
                if ($LASTEXITCODE -ne 0) { throw 'MSVC build failed for valkey-windows tag 9.1.2.' }
                $exe = Find-Executable $build 'valkey-server.exe'
                "Server source: built valkey-windows tag 9.1.2 with MSVC" | Set-Content (Join-Path $outDir 'server-source.txt')
            }
            $serverArgs = @('--bind', '127.0.0.1', '--port', "$port", '--save', '""', '--appendonly', 'no', '--enable-debug-command', 'yes', '--dir', $stateDir)
        }
        'memurai' {
            if ($env:MEMURAI_LEGAL_REVIEWED -ne 'true') {
                throw 'Memurai is gated. Review the p0-3-memurai-legal-pages artifact, then dispatch again with memurai_legal_reviewed=true only if the terms permit this use.'
            }
            try {
                $page = Invoke-WebRequest -Uri 'https://www.memurai.com/get-memurai' -Headers @{ 'User-Agent' = 'FerroKV-P0-3' }
            } catch {
                throw "Memurai download requires manual step: could not retrieve the installer page ($($_.Exception.Message))."
            }
            $download = [regex]::Match($page.Content, 'https?[^"''<> ]+\.exe(?:\?[^"''<> ]*)?', 'IgnoreCase').Value
            if (-not $download) { throw 'Memurai download requires manual step: the installer URL is unavailable or the download page requires a form.' }
            $installer = Join-Path $serverRoot 'memurai-installer.exe'
            try {
                Save-Asset $download $installer
            } catch {
                throw "Memurai download requires manual step: could not download the installer ($($_.Exception.Message))."
            }
            $install = Start-Process -FilePath $installer -ArgumentList '/VERYSILENT', '/SUPPRESSMSGBOXES', '/NORESTART', "/DIR=$serverRoot\installed" -Wait -PassThru
            if ($install.ExitCode -ne 0) { throw "Memurai installer failed with exit code $($install.ExitCode)." }
            $exe = Find-Executable $serverRoot 'memurai.exe'
            $serverArgs = @('--bind', '127.0.0.1', '--port', "$port", '--save', '""', '--appendonly', 'no', '--dir', $stateDir)
            "Server source: Memurai Developer installer from $download" | Set-Content (Join-Path $outDir 'server-source.txt')
        }
        'garnet' {
            $release = Invoke-RestMethod -Headers @{ 'User-Agent' = 'FerroKV-P0-3'; 'Accept' = 'application/vnd.github+json' } -Uri 'https://api.github.com/repos/microsoft/garnet/releases/latest'
            $asset = $release.assets | Where-Object { $_.name -match 'win.*\.zip$|\.zip$' } | Select-Object -First 1
            if (-not $asset) { throw 'Garnet latest release has no Windows zip asset.' }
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
    $process = Start-Process -FilePath $exe -ArgumentList $serverArgs -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    $ready = $false
    for ($attempt = 0; $attempt -lt 90; $attempt++) {
        if ($process.HasExited) { throw "Server exited during startup with code $($process.ExitCode)." }
        $client = [Net.Sockets.TcpClient]::new()
        try {
            $connect = $client.BeginConnect('127.0.0.1', $port, $null, $null)
            if ($connect.AsyncWaitHandle.WaitOne(1000) -and $client.Connected) { $ready = $true; break }
        } catch { }
        finally { $client.Dispose() }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw "Server did not listen on 127.0.0.1:$port within 90 seconds." }

    $wslProject = (& wsl.exe -d Ubuntu-22.04 --exec wslpath -u $repo).Trim()
    if ($LASTEXITCODE -ne 0) { throw 'Could not translate the workspace path into WSL.' }
    $linuxOut = (& wsl.exe -d Ubuntu-22.04 --exec wslpath -u $outDir).Trim()
    if ($LASTEXITCODE -ne 0) { throw 'Could not translate the results path into WSL.' }
    wsl.exe -d Ubuntu-22.04 --exec bash "$wslProject/testkit/ci/run-suite-wsl.sh" $wslProject "$port" $profile $linuxOut
    if ($LASTEXITCODE -ne 0) { throw "Tcl suite or applicability score failed with exit code $LASTEXITCODE." }
} finally {
    if ($process -and -not $process.HasExited) {
        Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
        $process.WaitForExit()
    }
}
