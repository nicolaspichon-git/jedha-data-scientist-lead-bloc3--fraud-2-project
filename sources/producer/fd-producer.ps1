<#
.SYNOPSIS
    Entry point for the producer's commands. PowerShell on Windows.

.DESCRIPTION
    One command per call, and each one stops at the first error -- native
    commands (python, docker) raise no exception, only $LASTEXITCODE tells,
    so it is tested at each step.

    Four commands do the work -- run the tests, download the corpus, build the
    image, run an instance locally -- and three help with the instance that runs: status, logs, stop.
    Two more reach the instance on Scaleway (B32-L5B): deploy, cloud-status.

    Comments and messages are in English.

.EXAMPLE
    .\fd-producer.ps1 test
    .\fd-producer.ps1 corpus
    .\fd-producer.ps1 build
    .\fd-producer.ps1 run
    .\fd-producer.ps1 run -Detach -Cache
    .\fd-producer.ps1 logs -Follow
    .\fd-producer.ps1 stop
    .\fd-producer.ps1 deploy
    .\fd-producer.ps1 deploy -MaxWindowSeconds 86400
    .\fd-producer.ps1 deploy -LoadFactor 3
    .\fd-producer.ps1 cloud-status

.NOTES
    Block: B32.
    Lot: B32-L1.
    Competency: B32-C2.
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'test', 'lint', 'lock', 'corpus', 'build', 'run', 'status', 'logs', 'stop', 'deploy', 'cloud-status')]
    [string]$Command = 'help',

    # The image tag. One name for the image everywhere: the README, the cloud
    # deployment sheet and this script.
    [string]$Tag = 'latest',

    # The host port. The container always listens on its own PORT (4000).
    [int]$Port = 4000,

    # Used by 'run': in the background, under a fixed name, rather than in the
    # foreground with --rm. 'logs' and 'stop' then reach it by that name.
    [switch]$Detach,

    # Used by 'run': mount data\cache into the container, so the corpus is
    # downloaded once rather than at every start (150 MB).
    [switch]$Cache,

    # Used by 'logs'.
    [switch]$Follow,

    # Used by 'test': run pytest in the developer's own Python rather than in a
    # container. See 'test' for why the container is the default.
    [switch]$Local,

    # Used by 'deploy' and 'cloud-status' (B32-L5B). The registry namespace
    # holds the image; the container namespace is the producer's own, apart
    # from the system's: the producer is a source, not a part of the system.
    [string]$Region = 'fr-par',
    [string]$RegistryNamespace = 'aia-fraud-2',
    [string]$Namespace = 'ns-aia-fraud-2-producer',

    # Used by 'deploy': build and deploy even though what the image is built
    # from differs from the commit. The tag then ends in -dirty. See Get-Revision.
    [switch]$AllowDirty,

    # Used by 'deploy': how old a `since` the producer accepts. Five days, so an
    # ingestion stopped over a long break catches up without a loss; the
    # service's own default is one day (-MaxWindowSeconds 86400).
    [int]$MaxWindowSeconds = 432000,

    # Used by 'deploy': the load test (B32-L4E). k serves k streams at once,
    # k - 1 of them taken from the reserve of the corpus (src/replay.py). Always
    # sent, 1 included: a plain `deploy` therefore ends a load test.
    [ValidateRange(1, 15)]
    [int]$LoadFactor = 1,

    # Used by 'deploy': the container's size. Measured on 2026-12-10: memory
    # plateau 160 MB, CPU peak 40 % of 560 mvCPU at start-up (about 225).
    # 512 MB leaves three times the plateau; raise with -Memory 1GB if the
    # container restarts on its own. Scaleway offers fixed CPU
    # steps: 250 or 400 mvCPU at this memory (console, 2026-12-10); 250 covers
    # the peak of 225.
    #
    # THE SIZE IS SENT ONLY WHEN ASKED FOR. An update without -MvCpu or
    # -Memory keeps the size the container already has (set in the console
    # on 2026-12-10). The CLI refused '512MB' on 2026-12-14 ("size must be
    # defined using the G or GB unit"): memory is written in GB, 0.5GB for
    # 512 MB -- to be confirmed the first time it is passed.
    [int]$MvCpu = 250,
    [string]$Memory = '0.5GB'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# Cmdlets follow Get-Location while .NET APIs follow CurrentDirectory: both are
# aligned on the script's own folder, so a command works from anywhere.
Set-Location $PSScriptRoot
[Environment]::CurrentDirectory = $PWD.Path

# Docker Desktop prints a "What's next" hint after some commands: noise here.
$env:DOCKER_CLI_HINTS = 'false'

$Image     = 'aia-fraud-2-producer'
$Container = 'aia-fraud-2-producer'
$ImageRef  = "${Image}:${Tag}"
$Corpus    = 'data\cache\fraudTest.csv'
# The public copy of the corpus (README.md, [R3]) and the SHA-256 it must have:
# another content is refused, wherever the file comes from. See 'corpus'.
$CorpusUrl    = 'https://lead-program-assets.s3.eu-west-3.amazonaws.com/M05-Projects/fraudTest.csv'
$CorpusSha256 = '12d553ab19440c752d2531ee1af44bb64f12cc3d3839f1649f19e81c230545f0'
$CloudName = 'producer'
$Scw       = 'scw'          # replaced by Assert-Scw with the command found
# The Scaleway CLI when the Windows binary cannot run: Smart App Control blocked
# scaleway-cli.exe on 21 December 2026. Pinned. See Assert-Scw.
$ScwImage  = 'scaleway/cli:v2.69.0'

function Invoke-Step {
    <#  Run a native command and stop if it fails.  #>
    param(
        [Parameter(Mandatory)][string]$Label,
        [Parameter(Mandatory)][scriptblock]$Body
    )
    Write-Host "--- $Label" -ForegroundColor Cyan
    $global:LASTEXITCODE = 0        # a stale value would otherwise skew the test
    & $Body
    if ($LASTEXITCODE -ne 0) {
        Write-Host ""
        Write-Host "FAILURE : $Label (code $LASTEXITCODE)" -ForegroundColor Red
        Write-Host "The chain stops here." -ForegroundColor Red
        Write-Host ""
        exit 1
    }
}

function Assert-Env {
    <#  The container takes its settings from .env (--env-file): without it,
        there is no bucket, and the service stops at start-up unless the corpus
        is already in a mounted cache. Better to say so before Docker does.  #>
    if (-not (Test-Path '.env')) {
        Write-Host ""
        Write-Host "There is no .env file in step-2\producer." -ForegroundColor Red
        Write-Host "Create it : the variables are described in README.md (Settings)." -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
    # docker run --env-file passes quotes through; boto3 then looks for a
    # profile whose name holds them. The producer's own variables are
    # unquoted by the service (src/settings.py); AWS_* are read by boto3.
    $quoted = @(Get-Content '.env' |
                Where-Object { $_ -match '^\s*AWS_[A-Z_]+\s*=\s*["'']' })
    if ($quoted.Count -gt 0) {
        Write-Host ""
        Write-Host "These lines in .env have quotes that Docker passes through :" -ForegroundColor Red
        $quoted | ForEach-Object { Write-Host "  $($_ -replace '=.*', '=...')" }
        Write-Host "Remove them (AWS_* are written without quotes)." -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

function Test-Quietly {
    <#  Run a native command for its exit code alone, output discarded. With
        $ErrorActionPreference = 'Stop', Windows PowerShell 5.1 turns any line
        a native command writes to a redirected stderr into a terminating
        error: the probe would throw instead of answering. Relaxed here only.  #>
    param([Parameter(Mandatory)][scriptblock]$Body)
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $global:LASTEXITCODE = 0
        & $Body *> $null
        return ($LASTEXITCODE -eq 0)
    } finally {
        $ErrorActionPreference = $saved
    }
}

function Get-Revision {
    <#  The commit an image is built from, for its tag and its label (B32-L5O,
        15 December 2026). Refused when what the build copies -- the Dockerfile,
        the lock, the code, the pages -- differs from that commit, untracked
        files included: the tag would then name a commit the image does not
        contain. -AllowDirty builds anyway and says so: the revision ends in
        -dirty. Files the build does not copy (notes, archive) do not count.
        The relaxed $ErrorActionPreference is Test-Quietly's reason: under
        Windows PowerShell 5.1, a native command writing to a redirected
        stderr would otherwise throw.  #>
    $paths = @('Dockerfile', 'requirements.lock', 'app.py', 'src', 'static', 'template')
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $global:LASTEXITCODE = 0
        $sha = & git -C $PSScriptRoot rev-parse --short HEAD 2> $null
        $ok = ($LASTEXITCODE -eq 0)
        $changes = @(& git -C $PSScriptRoot status --porcelain -- @paths 2> $null)
    } finally {
        $ErrorActionPreference = $saved
    }
    if (-not $ok -or -not $sha) {
        Write-Host "No commit to tag the image with: is $PSScriptRoot a git repository with a commit?" -ForegroundColor Red
        exit 1
    }
    $sha = "$sha".Trim()
    if ($changes.Count -gt 0) {
        if (-not $AllowDirty) {
            Write-Host "What the image is built from differs from commit ${sha}:" -ForegroundColor Red
            $changes | Select-Object -First 10 | ForEach-Object { Write-Host "  $_" -ForegroundColor Red }
            Write-Host "Commit first, or deploy anyway with -AllowDirty (the tag then ends in -dirty)." -ForegroundColor Yellow
            exit 1
        }
        Write-Host "Deploying uncommitted changes: the tag ends in -dirty." -ForegroundColor Yellow
        return "$sha-dirty"
    }
    return $sha
}

function Assert-Docker {
    <#  A clear message rather than docker's own when the engine is down.  #>
    if (-not (Test-Quietly { docker info })) {
        Write-Host ""
        Write-Host "Docker is not responding : launch Docker Desktop and wait for it to be ready." -ForegroundColor Red
        Write-Host ""
        exit 1
    }
}

function Test-Running {
    <#  Is the detached instance running?  #>
    $names = & docker ps --filter "name=^/$Container$" --format '{{.Names}}'
    return [bool]$names
}

function Test-Exists {
    <#  Does a container of that name exist, running or exited? An instance
        that stopped on an error keeps its name, and a new run would collide
        with it.  #>
    $names = & docker ps -a --filter "name=^/$Container$" --format '{{.Names}}'
    return [bool]$names
}

function Assert-Corpus {
    <#  The image carries the corpus (B32-L5B): no build without it. The
        'corpus' command downloads it once.  #>
    if (-not ((Test-Path $Corpus) -and (Test-Path "$Corpus.sha256"))) {
        Write-Host ""
        Write-Host "The corpus is not in the cache : $Corpus (and its .sha256)." -ForegroundColor Red
        Write-Host "The image carries it. Download it once :  .\fd-producer.ps1 corpus" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

$ScwInContainer = $false

function Assert-Scw {
    <#  The Scaleway CLI, installed and configured (scw init). Its command is
        `scw` when installed by hand or by Chocolatey, but `scaleway-cli` when
        WinGet installs it (package Scaleway.cli): either is accepted, and
        $script:Scw holds the one found.  #>
    foreach ($name in @('scw', 'scaleway-cli')) {
        $found = Get-Command $name -ErrorAction SilentlyContinue | Select-Object -First 1
        if (-not $found) { continue }
        # An ALIAS (Set-Alias scw scaleway-cli in the profile) has an empty
        # Source: the command it points to is what must be called.
        if ($found.CommandType -eq 'Alias') { $found = $found.ResolvedCommand }
        if (-not $found -or -not $found.Source) { continue }
        $script:Scw = $found.Source
        # Smart App Control THROWS on a blocked binary instead of failing it.
        $runs = $false
        try { $runs = Test-Quietly { & $script:Scw version } } catch { $runs = $false }
        if ($runs) { return }
    }
    # Neither runs: the pinned official image, the operator's profile mounted
    # READ-ONLY, at a path named by SCW_CONFIG_PATH: the image no longer runs as
    # root from v2.69. $script:Scw becomes a script block called the same way. A CLI
    # in a container cannot log the PC's docker into the registry: `deploy`
    # then logs in itself ($script:ScwInContainer).
    if (Test-Quietly { & docker version }) {
        $config = if ($env:SCW_CONFIG_PATH) { $env:SCW_CONFIG_PATH } else { Join-Path $env:USERPROFILE '.config\scw\config.yaml' }
        if (Test-Path $config) {
            $script:ScwConfig = $config
            $script:ScwInContainer = $true
            $script:Scw = {
                & docker run --rm -i -v "$($script:ScwConfig):/scw/config.yaml:ro" -e SCW_CONFIG_PATH=/scw/config.yaml `
                    -e SCW_PROFILE $script:ScwImage @args
            }
            $null = Test-Quietly { & docker pull $script:ScwImage }
            if (Test-Quietly { & $script:Scw version }) {
                Write-Host "Scaleway CLI: using image $script:ScwImage (Windows binary missing or blocked)." -ForegroundColor Yellow
                return
            }
        }
    }
    Write-Host ""
    Write-Host "Scaleway CLI Scaleway cannot be found (neither scw nor scaleway-cli, nor image $script:ScwImage) : install it," -ForegroundColor Red
    Write-Host "reopen PowerShell, then  scaleway-cli init  (or scw init)." -ForegroundColor Red
    Write-Host ""
    exit 1
}

function Get-ScwJson {
    <#  A scw command's JSON output, as objects. Stops on a failure.  #>
    param([Parameter(Mandatory)][string[]]$ScwArgs)
    $global:LASTEXITCODE = 0
    $text = & $script:Scw @ScwArgs -o json
    if ($LASTEXITCODE -ne 0) {
        Write-Host "FAILURE : scw $($ScwArgs -join ' ')" -ForegroundColor Red
        exit 1
    }
    if (-not $text) { return @() }
    return ($text | Out-String | ConvertFrom-Json)
}

function Get-CloudContainer {
    <#  The producer's container on Scaleway, or $null.  #>
    $ns = @(Get-ScwJson @('container', 'namespace', 'list', "name=$Namespace", "region=$Region"))
    if ($ns.Count -eq 0) { return $null }
    $ct = @(Get-ScwJson @('container', 'container', 'list', "namespace-id=$($ns[0].id)",
                          "name=$CloudName", "region=$Region"))
    if ($ct.Count -eq 0) { return $null }
    return $ct[0]
}

function Get-Endpoint {
    <#  The container's public address, as https://host. The Containers API v1
        calls it public_endpoint (domain_name before), with or without the
        scheme: both are accepted.  #>
    param([Parameter(Mandatory)]$Ct)
    $e = $null
    if ($Ct.PSObject.Properties['public_endpoint']) { $e = $Ct.public_endpoint }
    if (-not $e -and $Ct.PSObject.Properties['domain_name']) { $e = $Ct.domain_name }
    if (-not $e) { return '' }
    if ($e -notmatch '^https?://') { $e = "https://$e" }
    return $e.TrimEnd('/')
}

function Wait-CloudContainer {
    <#  Create and update deploy at once (Containers API v1); wait until the
        container leaves its transient states, for at most ten minutes.  #>
    $transient = @('pending', 'creating', 'deploying', 'updating', 'upgrading', 'unknown_status')
    $deadline = (Get-Date).AddMinutes(10)
    do {
        Start-Sleep -Seconds 10
        $ct = Get-CloudContainer
        $state = if ($ct) { "$($ct.status)" } else { 'absent' }
        Write-Host "  container status : $state" -ForegroundColor DarkGray
    } while (($transient -contains $state) -and ((Get-Date) -lt $deadline))
    if ($state -ne 'ready') {
        Write-Host ""
        Write-Host "The container is not ready (status : $state)." -ForegroundColor Red
        if ($ct -and $ct.PSObject.Properties['error_message'] -and $ct.error_message) {
            Write-Host "  $($ct.error_message)" -ForegroundColor Red
        }
        Write-Host "Logs : Scaleway console, container $CloudName, Logging page." -ForegroundColor Yellow
        exit 1
    }
    return $ct
}

function Get-AuthToken {
    <#  The key of the private endpoint, read from the producer's .env.
        Returned, never printed.  #>
    $envFile = Join-Path $PSScriptRoot '.env'
    if (-not (Test-Path $envFile)) { return '' }
    $line = Get-Content $envFile | Where-Object { $_ -match '^\s*PRODUCER_AUTH_TOKEN\s*=' } |
            Select-Object -First 1
    if (-not $line) { return '' }
    return ($line -replace '^\s*PRODUCER_AUTH_TOKEN\s*=\s*', '').Trim().Trim('"').Trim("'")
}

switch ($Command) {

    'help' {
        Write-Host "`nCommands available`n" -ForegroundColor Yellow
        @(
            @{ n = 'test';   d = 'unit tests (pytest), in a container [-Local: in this Python]' }
            @{ n = 'lint';   d = 'ruff' }
            @{ n = 'lock';   d = 'resolve requirements.txt into requirements.lock (docker)' }
            @{ n = 'corpus'; d = 'download the corpus into data\cache (150 MB, once), or verify it' }
            @{ n = 'build';  d = "build the ${Image} image [-Tag latest]" }
            @{ n = 'run';    d = "run a local instance [-Port 4000] [-Detach] [-Cache] [-Tag latest]" }
            @{ n = 'status'; d = "status of the running instance with -Detach, and its /status" }
            @{ n = 'logs';   d = "logs of the running instance with -Detach [-Follow]" }
            @{ n = 'stop';   d = "stop and remove the running instance with -Detach" }
            @{ n = 'deploy'; d = "build, push and deploy to Scaleway, in private access [-MaxWindowSeconds 432000] [-LoadFactor 1] [-MvCpu 250] [-Memory 0.5GB]" }
            @{ n = 'cloud-status'; d = "/status of the Scaleway instance, with the key from .env" }
        ) | ForEach-Object { Write-Host ("  {0,-12} {1}" -f $_.n, $_.d) }
        Write-Host ''
        Write-Host "  Python Environment : the one from the producer (requirements.txt and requirements-dev.txt)." -ForegroundColor DarkGray
        Write-Host ''
    }

    'test' {
        <#  IN A CONTAINER BY DEFAULT (15 December 2026). Windows Smart App
            Control blocks pandas' compiled extensions on this PC ("Une
            strategie de controle d'application a bloque ce fichier"), so the
            tests cannot even be collected in the local Python. They run instead
            in python:3.11-slim, the image's own base, with requirements.lock
            -- the versions the image installs (critique J3.3) -- and
            requirements-dev.txt. Nothing is written back into the folder: no
            bytecode, no pytest cache. A named volume keeps pip's cache, so only
            the first run downloads. -Local runs them in this Python, as before.  #>
        if ($Local) {
            # test_app.py is SKIPPED, not failed, where fastapi or httpx2 is
            # missing: a green run in the wrong environment would hide that the
            # HTTP contract was never tested. Said before pytest, not after.
            if (-not (Test-Quietly { python -c "import fastapi, httpx2" })) {
                Write-Host "Warning : fastapi or httpx2 missing from this Python environment," -ForegroundColor Yellow
                Write-Host "the HTTP contract tests (test_app.py) will be skipped." -ForegroundColor Yellow
                Write-Host "  pip install -r requirements.txt -r requirements-dev.txt" -ForegroundColor Yellow
            }
            Invoke-Step 'pytest' { & python -m pytest -q }
            return
        }
        Assert-Docker
        Invoke-Step 'pytest (python:3.11-slim)' {
            & docker run --rm --platform linux/amd64 `
                -v "${PSScriptRoot}:/work" -w /work `
                -v 'fd-producer-pip-cache:/root/.cache/pip' `
                -e PYTHONDONTWRITEBYTECODE=1 `
                python:3.11-slim `
                sh -c 'pip install -q --disable-pip-version-check --root-user-action=ignore -r requirements.lock -r requirements-dev.txt && python -m pytest -q -p no:cacheprovider'
        }
    }

    'lint' { Invoke-Step 'ruff' { & python -m ruff check app.py src tests } }

    'lock' {
        <#  Critique J3.3 (B32-L5O): the image installs requirements.lock, the
            FULL resolution of requirements.txt, transitive packages included,
            so two builds of the same commit give the same image.

            Resolved in a throwaway container of the image's own base
            (python:3.11-slim, linux/amd64 as deployed), not in the developer's
            Python: the lock must describe Linux, where gunicorn is installed
            and Windows never sees it. Written through .NET, UTF-8 WITHOUT a
            byte-order mark: Set-Content under Windows PowerShell 5.1 would add
            one. tests/test_pins.py checks the lock against the pins.

            After any change to requirements.txt: lock, then test, then build.  #>
        Assert-Docker
        $requirements = Join-Path $PSScriptRoot 'requirements.txt'
        $text = & docker run --rm --platform linux/amd64 `
            -v "${requirements}:/tmp/requirements.txt:ro" python:3.11-slim `
            sh -c 'pip install -q --no-cache-dir --disable-pip-version-check --root-user-action=ignore -r /tmp/requirements.txt > /dev/null && pip freeze'
        if ($LASTEXITCODE -ne 0) {
            Write-Host "pip install or pip freeze failed in the throwaway container." -ForegroundColor Red
            exit 1
        }
        $head = @(
            '# The full resolution of requirements.txt on python:3.11-slim (linux/amd64).',
            '# Written by .\fd-producer.ps1 lock: do not edit. Critique J3.3, B32-L5O.',
            '# Installed by the Dockerfile.')
        $out = Join-Path $PSScriptRoot 'requirements.lock'
        [System.IO.File]::WriteAllLines($out, [string[]]($head + $text),
                                        (New-Object System.Text.UTF8Encoding($false)))
        Write-Host ("Written : requirements.lock ({0} packages)" -f $text.Count) -ForegroundColor Green
    }

    'corpus' {
        <#  The corpus in data\cache, which 'build' copies into the image. No
            AWS access, no Docker, no Python: a public address and curl.exe,
            which Windows provides. Already there: verified, not downloaded.

            Downloaded to a .part file, renamed only once its checksum is the
            expected one: an interrupted or altered transfer never enters the
            cache. The .sha256 file is the one the service reads at start-up.  #>
        if (Test-Path $Corpus) {
            if ((Get-FileHash $Corpus -Algorithm SHA256).Hash -ne $CorpusSha256) {
                Write-Host "$Corpus is not the expected corpus (SHA-256 differs)." -ForegroundColor Red
                Write-Host "Move it away, then run  .\fd-producer.ps1 corpus  again." -ForegroundColor Yellow
                exit 1
            }
            Write-Host "The corpus is already in the cache, checksum verified : $Corpus" -ForegroundColor Green
        } else {
            New-Item -ItemType Directory -Force -Path (Split-Path $Corpus) | Out-Null
            $part = "$Corpus.part"
            Invoke-Step 'corpus download (150 MB)' {
                & curl.exe --fail --location --output $part $CorpusUrl
            }
            if ((Get-FileHash $part -Algorithm SHA256).Hash -ne $CorpusSha256) {
                Remove-Item $part
                Write-Host "The downloaded file is not the expected corpus (SHA-256 differs) : discarded." -ForegroundColor Red
                exit 1
            }
            Move-Item $part $Corpus
            Write-Host "Corpus downloaded, checksum verified : $Corpus" -ForegroundColor Green
        }
        Set-Content -Path "$Corpus.sha256" -Value "$CorpusSha256  fraudTest.csv" -Encoding Ascii
    }

    'build' {
        Assert-Docker
        Assert-Corpus
        Invoke-Step "docker build $ImageRef" { & docker build -t $ImageRef . }
        Write-Host ""
        Write-Host "Image is ready : $ImageRef. Run it with .\fd-producer.ps1 run" -ForegroundColor Green
    }

    'run' {
        Assert-Env
        Assert-Docker
        if (-not (Test-Quietly { docker image inspect $ImageRef })) {
            Write-Host "$ImageRef image does not exist : run  .\fd-producer.ps1 build first" -ForegroundColor Red
            exit 1
        }
        if (Test-Running) {
            Write-Host "An instance is already running ($Container) : .\fd-producer.ps1 stop to stop it." -ForegroundColor Red
            exit 1
        }

        # PRODUCER_AUTH_TOKEN is for cloud-status alone: emptied here, so the
        # key does not enter the container (-e wins over --env-file).
        $dockerArgs = @('run', '-p', "${Port}:4000", '--env-file', '.env',
                        '-e', 'PRODUCER_AUTH_TOKEN=')
        # The container runs as the unprivileged user 'producer': its AWS
        # configuration is looked for in /home/producer/.aws, not /root/.aws.
        $aws = Join-Path $HOME '.aws'
        if (Test-Path $aws) {
            $dockerArgs += @('-v', "${aws}:/home/producer/.aws:ro")
        } else {
            Write-Host "No $aws directory : the container will only have the AWS credentials from .env." -ForegroundColor Yellow
        }
        if ($Cache) {
            $cacheDir = Join-Path $PWD 'data\cache'
            New-Item -ItemType Directory -Force -Path $cacheDir | Out-Null
            $dockerArgs += @('-v', "${cacheDir}:/home/app/data/cache")
        }
        if ($Detach) {
            if (Test-Exists) {
                # Exited, since Test-Running said no: its logs are lost with it.
                Invoke-Step "docker rm $Container (stopped instance)" { & docker rm $Container }
            }
            $dockerArgs += @('-d', '--name', $Container)
        } else {
            $dockerArgs += @('--rm')
        }
        $dockerArgs += $ImageRef

        Write-Host "Producer : http://localhost:$Port/docs  (state : /status)" -ForegroundColor Cyan
        if (-not $Detach) {
            Write-Host "Ctrl+C to stop it." -ForegroundColor DarkGray
        }
        Invoke-Step "docker run $ImageRef" { & docker @dockerArgs }
        if ($Detach) {
            Write-Host "Instance launched in background : .\fd-producer.ps1 logs -Follow" -ForegroundColor Green
        }
    }

    'status' {
        Assert-Docker
        if (-not (Test-Running)) {
            Write-Host "No $Container instance is running (only those started with -Detach are tracked)." -ForegroundColor Yellow
            exit 0
        }
        Invoke-Step 'docker ps' { & docker ps --filter "name=^/$Container$" }
        $hostPort = (& docker port $Container 4000) -replace '.*:', '' | Select-Object -First 1
        try {
            $status = Invoke-RestMethod -Uri "http://localhost:$hostPort/status" -TimeoutSec 5
            $status | Format-List
        } catch {
            Write-Host "/status is not responding yet (corpus being downloaded ?)." -ForegroundColor Yellow
        }
    }

    'logs' {
        Assert-Docker
        if (-not (Test-Exists)) {
            Write-Host "No $Container instance found (only those started with -Detach are tracked)." -ForegroundColor Yellow
            exit 0
        }
        $logArgs = @('logs')
        if ($Follow) { $logArgs += '--follow' }
        $logArgs += $Container
        Invoke-Step "docker logs $Container" { & docker @logArgs }
    }

    'stop' {
        Assert-Docker
        if (-not (Test-Exists)) {
            Write-Host "No $Container instance found." -ForegroundColor Yellow
            exit 0
        }
        if (Test-Running) {
            Invoke-Step "docker stop $Container" { & docker stop $Container }
        }
        Invoke-Step "docker rm $Container" { & docker rm $Container }
    }

    'deploy' {
        <#  B32-L5B. Build for linux/amd64, push to the private registry, then
            create the producer's container or update it. PRIVATE: every call
            needs an X-Auth-Token (a Scaleway IAM key granted
            ContainersPrivateAccess), which the client holds. The IAM
            application, its policy and its key are made once in the console:
            see README.md, section "Annexe : deploiement Scaleway".
            No AWS key: the corpus is in the image.  #>
        Assert-Docker
        Assert-Corpus
        Assert-Scw

        # THE TAG NAMES THE COMMIT (B32-L5O): the date keeps the registry in
        # reading order, the commit says what the image holds. The commit is
        # also written into the image as the standard OCI label, so it survives
        # a retag.
        $revision = Get-Revision
        $stamp    = Get-Date -Format 'yyyyMMdd-HHmm'
        $remote   = "rg.$Region.scw.cloud/$RegistryNamespace/${Image}:$stamp-$revision"

        $reg = @(Get-ScwJson @('registry', 'namespace', 'list', "name=$RegistryNamespace", "region=$Region"))
        if ($reg.Count -eq 0) {
            Invoke-Step "$RegistryNamespace registry (private)" {
                & $script:Scw registry namespace create name=$RegistryNamespace is-public=false region=$Region
            }
        }
        if ($script:ScwInContainer) {
            # The secret key goes from the CLI to docker through the pipe, never
            # on screen nor on a command line. nologin: Scaleway's registry user.
            Invoke-Step 'docker connection to the registry' {
                & $script:Scw config get secret-key |
                    & docker login "rg.$Region.scw.cloud" -u nologin --password-stdin
            }
        } else {
            Invoke-Step 'docker connection to the registry' { & $script:Scw registry login region=$Region }
        }
        Invoke-Step "docker build $remote (linux/amd64)" {
            & docker build --platform linux/amd64 `
                --label "org.opencontainers.image.revision=$revision" -t $remote .
        }
        # ONE retry after 10 s: the registry timed out on 21 December 2026.
        # Layers already sent are not sent again.
        Invoke-Step "docker push $remote" {
            & docker push $remote
            if ($LASTEXITCODE -ne 0) {
                Write-Host "Push failed, retrying in 10 s..." -ForegroundColor Yellow
                Start-Sleep -Seconds 10
                & docker push $remote
            }
        }

        $ns = @(Get-ScwJson @('container', 'namespace', 'list', "name=$Namespace", "region=$Region"))
        if ($ns.Count -eq 0) {
            Invoke-Step "$Namespace namespace" {
                & $script:Scw container namespace create name=$Namespace region=$Region --wait
            }
            $ns = @(Get-ScwJson @('container', 'namespace', 'list', "name=$Namespace", "region=$Region"))
        }
        $nsId = $ns[0].id

        # One instance, never more: `served` and the rate limit belong to the
        # process. Field names of the Containers API v1: image, mvcpu-limit,
        # memory-limit-bytes (written in GB: 0.5GB, 1GB), https-connection-only (singular since a CLI update: 'https-connections-only' refused on 2026-12-14; formerly
        # registry-image, cpu-limit, memory-limit in MiB, http-option).
        $settings = @(
            "image=$remote", 'port=4000', 'min-scale=1', 'max-scale=1',
            'privacy=private', 'https-connection-only=true',
            'environment-variables.PRODUCER_ON_EXHAUSTED=restart',
            "environment-variables.PRODUCER_MAX_WINDOW_SECONDS=$MaxWindowSeconds",
            "environment-variables.PRODUCER_LOAD_FACTOR=$LoadFactor",
            "environment-variables.PRODUCER_REVISION=$revision",
            "region=$Region")
        # Create and update DEPLOY at once (API v1): no separate deploy call,
        # which right after an update answers 409 "transient state".
        $existing = Get-CloudContainer
        # The size: always on creation, on update only when -MvCpu or -Memory
        # is given -- otherwise the container keeps the size it has.
        if ($null -eq $existing -or $PSBoundParameters.ContainsKey('MvCpu')) {
            $settings += "mvcpu-limit=$MvCpu"
        }
        if ($null -eq $existing -or $PSBoundParameters.ContainsKey('Memory')) {
            $settings += "memory-limit-bytes=$Memory"
        }
        if ($null -eq $existing) {
            Invoke-Step "$CloudName container creation" {
                & $script:Scw container container create namespace-id=$nsId name=$CloudName @settings
            }
        } else {
            Invoke-Step "$CloudName container update (and redeployment)" {
                & $script:Scw container container update $existing.id @settings
            }
        }
        $ct = Wait-CloudContainer
        Write-Host ""
        Write-Host "Deployed : $remote (commit $revision)" -ForegroundColor Green
        Write-Host "Address to give to the client :" -ForegroundColor Cyan
        Write-Host "  $(Get-Endpoint $ct)/current-transactions"
        if ($LoadFactor -gt 1) {
            Write-Host "LOAD TEST : x$LoadFactor. Back to normal :  .\fd-producer.ps1 deploy" -ForegroundColor Yellow
        }
        Write-Host "Recovery window : $MaxWindowSeconds s. Verify :  .\fd-producer.ps1 cloud-status" -ForegroundColor DarkGray
        Write-Host ""
    }

    'cloud-status' {
        Assert-Scw
        $ct = Get-CloudContainer
        if ($null -eq $ct) {
            Write-Host "No container named $CloudName in namespace $Namespace ($Region) : .\fd-producer.ps1 deploy" -ForegroundColor Yellow
            exit 0
        }
        $img = if ($ct.PSObject.Properties['image']) { $ct.image } else { $ct.registry_image }
        Write-Host "$CloudName container: state: $($ct.status), image: $img" -ForegroundColor Cyan
        $token = Get-AuthToken
        if (-not $token) {
            Write-Host "PRODUCER_AUTH_TOKEN is empty or absent in .env : private access would return 403." -ForegroundColor Red
            exit 1
        }
        try {
            $status = Invoke-RestMethod -Uri "$(Get-Endpoint $ct)/status" `
                                        -Headers @{ 'X-Auth-Token' = $token } -TimeoutSec 30
            $status | Format-List
        } catch {
            Write-Host "/status doesn't respond : $($_.Exception.Message)" -ForegroundColor Yellow
            Write-Host "Logs : Scaleway console, $CloudName container, Logging page (Cockpit)." -ForegroundColor DarkGray
        }
    }
}
