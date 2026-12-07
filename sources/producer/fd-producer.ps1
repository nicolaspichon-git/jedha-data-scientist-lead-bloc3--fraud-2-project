<#
.SYNOPSIS
    Entry point for the producer's tasks. PowerShell on Windows.

.DESCRIPTION
    The producer's counterpart of system\fd-manager.ps1, on the same model:
    one task per call, and every task stops at the first error -- native
    commands (python, docker) raise no exception, only $LASTEXITCODE tells,
    so it is tested at each step.

    Three tasks do the work -- run the tests, build the image, run an instance
    locally -- and three help with the instance that runs: status, logs, stop.

    Comments are in English, like the rest of the versioned code; the messages
    printed to the operator stay in French.

.EXAMPLE
    .\fd-producer.ps1 test
    .\fd-producer.ps1 build
    .\fd-producer.ps1 run
    .\fd-producer.ps1 run -Detach -Cache
    .\fd-producer.ps1 logs -Follow
    .\fd-producer.ps1 stop

.NOTES
    Block: B32.
    Lot: B32-L1.
    Competency: B32-C2.
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'test', 'lint', 'build', 'run', 'status', 'logs', 'stop')]
    [string]$Task = 'help',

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
    [switch]$Follow
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# Cmdlets follow Get-Location while .NET APIs follow CurrentDirectory: both are
# aligned on the script's own folder, so a task works from anywhere.
Set-Location $PSScriptRoot
[Environment]::CurrentDirectory = $PWD.Path

# Docker Desktop prints a "What's next" hint after some commands: noise here.
$env:DOCKER_CLI_HINTS = 'false'

$Image     = 'aia-fraud-2-producer'
$Container = 'aia-fraud-2-producer'
$ImageRef  = "${Image}:${Tag}"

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
        Write-Host "ECHEC : $Label (code $LASTEXITCODE)" -ForegroundColor Red
        Write-Host "La chaine s'arrete ici." -ForegroundColor Red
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
        Write-Host "Il n'y a pas de fichier .env dans step-2\producer." -ForegroundColor Red
        Write-Host "Creez-le : les variables sont decrites dans README.md (Reglages)." -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
    # docker run --env-file passes quotes through; boto3 then looks for a
    # profile whose name holds them. The producer's own variables are
    # unquoted by the service; these two are read by boto3 and fetch.py.
    $quoted = @(Get-Content '.env' |
                Where-Object { $_ -match '^\s*(AWS_[A-Z_]+|PRODUCER_CORPUS_BUCKET)\s*=\s*["'']' })
    if ($quoted.Count -gt 0) {
        Write-Host ""
        Write-Host "Ces lignes de .env portent des guillemets, que docker transmet tels quels :" -ForegroundColor Red
        $quoted | ForEach-Object { Write-Host "  $($_ -replace '=.*', '=...')" }
        Write-Host "Retirez-les (AWS_* et PRODUCER_CORPUS_BUCKET s'ecrivent sans guillemets)." -ForegroundColor Yellow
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

function Assert-Docker {
    <#  A clear message rather than docker's own when the engine is down.  #>
    if (-not (Test-Quietly { docker info })) {
        Write-Host ""
        Write-Host "Docker ne repond pas : lancez Docker Desktop et attendez qu'il soit pret." -ForegroundColor Red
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

switch ($Task) {

    'help' {
        Write-Host "`nTaches disponibles`n" -ForegroundColor Yellow
        @(
            @{ n = 'test';   d = 'tests unitaires (pytest), hors ligne' }
            @{ n = 'lint';   d = 'ruff' }
            @{ n = 'build';  d = "construit l'image ${Image} [-Tag latest]" }
            @{ n = 'run';    d = 'lance une instance locale [-Port 4000] [-Detach] [-Cache] [-Tag latest]' }
            @{ n = 'status'; d = "etat de l'instance lancee avec -Detach, et son /status" }
            @{ n = 'logs';   d = "journaux de l'instance lancee avec -Detach [-Follow]" }
            @{ n = 'stop';   d = "arrete et supprime l'instance lancee avec -Detach" }
        ) | ForEach-Object { Write-Host ("  {0,-7} {1}" -f $_.n, $_.d) }
        Write-Host ''
        Write-Host "  Environnement Python : celui du producteur (requirements.txt et requirements-dev.txt)." -ForegroundColor DarkGray
        Write-Host ''
    }

    'test' {
        # test_app.py is SKIPPED, not failed, where fastapi or httpx2 is
        # missing: a green run in the wrong environment would hide that the
        # HTTP contract was never tested. Said before pytest, not after.
        if (-not (Test-Quietly { python -c "import fastapi, httpx2" })) {
            Write-Host "Attention : fastapi ou httpx2 absent de cet environnement Python," -ForegroundColor Yellow
            Write-Host "les tests du contrat HTTP (test_app.py) seront ignores." -ForegroundColor Yellow
            Write-Host "  pip install -r requirements.txt -r requirements-dev.txt" -ForegroundColor Yellow
        }
        Invoke-Step 'pytest' { & python -m pytest -q }
    }

    'lint' { Invoke-Step 'ruff' { & python -m ruff check app.py src tests } }

    'build' {
        Assert-Docker
        Invoke-Step "docker build $ImageRef" { & docker build -t $ImageRef . }
        Write-Host ""
        Write-Host "Image prete : $ImageRef. Lancez-la avec  .\fd-producer.ps1 run" -ForegroundColor Green
    }

    'run' {
        Assert-Env
        Assert-Docker
        if (-not (Test-Quietly { docker image inspect $ImageRef })) {
            Write-Host "L'image $ImageRef n'existe pas : lancez d'abord  .\fd-producer.ps1 build" -ForegroundColor Red
            exit 1
        }
        if (Test-Running) {
            Write-Host "Une instance tourne deja ($Container) : .\fd-producer.ps1 stop pour l'arreter." -ForegroundColor Red
            exit 1
        }

        $dockerArgs = @('run', '-p', "${Port}:4000", '--env-file', '.env')
        # The container runs as the unprivileged user 'producer': its AWS
        # configuration is looked for in /home/producer/.aws, not /root/.aws.
        $aws = Join-Path $HOME '.aws'
        if (Test-Path $aws) {
            $dockerArgs += @('-v', "${aws}:/home/producer/.aws:ro")
        } else {
            Write-Host "Pas de dossier $aws : le conteneur n'aura que les identifiants AWS de .env." -ForegroundColor Yellow
        }
        if ($Cache) {
            $cacheDir = Join-Path $PWD 'data\cache'
            New-Item -ItemType Directory -Force -Path $cacheDir | Out-Null
            $dockerArgs += @('-v', "${cacheDir}:/home/app/data/cache")
        }
        if ($Detach) {
            if (Test-Exists) {
                # Exited, since Test-Running said no: its logs are lost with it.
                Invoke-Step "docker rm $Container (instance arretee)" { & docker rm $Container }
            }
            $dockerArgs += @('-d', '--name', $Container)
        } else {
            $dockerArgs += @('--rm')
        }
        $dockerArgs += $ImageRef

        Write-Host "Producteur : http://localhost:$Port/docs  (etat : /status)" -ForegroundColor Cyan
        if (-not $Detach) {
            Write-Host "Ctrl+C pour l'arreter." -ForegroundColor DarkGray
        }
        Invoke-Step "docker run $ImageRef" { & docker @dockerArgs }
        if ($Detach) {
            Write-Host "Instance lancee en arriere-plan : .\fd-producer.ps1 logs -Follow" -ForegroundColor Green
        }
    }

    'status' {
        Assert-Docker
        if (-not (Test-Running)) {
            Write-Host "Aucune instance $Container en cours (seules celles lancees avec -Detach sont suivies)." -ForegroundColor Yellow
            exit 0
        }
        Invoke-Step 'docker ps' { & docker ps --filter "name=^/$Container$" }
        $hostPort = (& docker port $Container 4000) -replace '.*:', '' | Select-Object -First 1
        try {
            $status = Invoke-RestMethod -Uri "http://localhost:$hostPort/status" -TimeoutSec 5
            $status | Format-List
        } catch {
            Write-Host "/status ne repond pas encore (corpus en cours de telechargement ?)." -ForegroundColor Yellow
        }
    }

    'logs' {
        Assert-Docker
        if (-not (Test-Exists)) {
            Write-Host "Aucune instance $Container (seules celles lancees avec -Detach sont suivies)." -ForegroundColor Yellow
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
            Write-Host "Aucune instance $Container." -ForegroundColor Yellow
            exit 0
        }
        if (Test-Running) {
            Invoke-Step "docker stop $Container" { & docker stop $Container }
        }
        Invoke-Step "docker rm $Container" { & docker rm $Container }
    }
}
