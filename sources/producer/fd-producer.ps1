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
    Two more reach the instance on Scaleway (B32-L5.2): deploy, cloud-status.

    Comments are in English, like the rest of the versioned code; the messages
    printed to the operator stay in French.

.EXAMPLE
    .\fd-producer.ps1 test
    .\fd-producer.ps1 build
    .\fd-producer.ps1 run
    .\fd-producer.ps1 run -Detach -Cache
    .\fd-producer.ps1 logs -Follow
    .\fd-producer.ps1 stop
    .\fd-producer.ps1 deploy
    .\fd-producer.ps1 deploy -MaxWindowSeconds 86400
    .\fd-producer.ps1 cloud-status

.NOTES
    Block: B32.
    Lot: B32-L1.
    Competency: B32-C2.
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'test', 'lint', 'build', 'run', 'status', 'logs', 'stop',
                 'deploy', 'cloud-status')]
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
    [switch]$Follow,

    # Used by 'deploy' and 'cloud-status' (B32-L5.2). The registry namespace
    # holds the image; the container namespace is the producer's own, apart
    # from the system's: the producer is a source, not a part of the system.
    [string]$Region = 'fr-par',
    [string]$RegistryNamespace = 'aia-fraud-2',
    [string]$Namespace = 'ns-aia-fraud-2-producer',

    # Used by 'deploy': how old a `since` the producer accepts. Five days for
    # the catch-up of the big restart, then 86400 (one day): run deploy again.
    [int]$MaxWindowSeconds = 432000,

    # Used by 'deploy': the container's size. Measured on 2026-12-10: memory
    # plateau 160 MB, CPU peak 40 % of 560 mvCPU at start-up (about 225).
    # 512 MB leaves three times the plateau; raise with -Memory 1GB if the
    # catch-up of the big restart shows otherwise. The CLI wants the memory
    # with its unit (MB or GB). Scaleway offers fixed CPU steps: 250 or 400
    # mvCPU at this memory (console, 2026-12-10); 250 covers the peak of 225.
    [int]$MvCpu = 250,
    [string]$Memory = '512MB'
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
$Corpus    = 'data\cache\fraudTest.csv'
$CloudName = 'producer'
$Scw       = 'scw'          # replaced by Assert-Scw with the command found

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

function Assert-Corpus {
    <#  The image carries the corpus (B32-L5.2): no build without it. It is
        filled once by a local run with the bucket set and -Cache.  #>
    if (-not ((Test-Path $Corpus) -and (Test-Path "$Corpus.sha256"))) {
        Write-Host ""
        Write-Host "Le corpus n'est pas dans le cache : $Corpus (et son .sha256)." -ForegroundColor Red
        Write-Host "L'image l'embarque. Remplissez le cache une fois :  .\fd-producer.ps1 run -Cache" -ForegroundColor Yellow
        Write-Host "(avec PRODUCER_CORPUS_BUCKET dans .env), puis relancez build." -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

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
        if (Test-Quietly { & $script:Scw version }) { return }
    }
    Write-Host ""
    Write-Host "La CLI Scaleway est introuvable (ni scw ni scaleway-cli) : installez-la," -ForegroundColor Red
    Write-Host "rouvrez PowerShell, puis  scaleway-cli init  (ou scw init)." -ForegroundColor Red
    Write-Host ""
    exit 1
}

function Get-ScwJson {
    <#  A scw command's JSON output, as objects. Stops on a failure.  #>
    param([Parameter(Mandatory)][string[]]$ScwArgs)
    $global:LASTEXITCODE = 0
    $text = & $script:Scw @ScwArgs -o json
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ECHEC : $script:Scw $($ScwArgs -join ' ')" -ForegroundColor Red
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
        Write-Host "  etat du conteneur : $state" -ForegroundColor DarkGray
    } while (($transient -contains $state) -and ((Get-Date) -lt $deadline))
    if ($state -ne 'ready') {
        Write-Host ""
        Write-Host "Le conteneur n'est pas pret (etat : $state)." -ForegroundColor Red
        if ($ct -and $ct.PSObject.Properties['error_message'] -and $ct.error_message) {
            Write-Host "  $($ct.error_message)" -ForegroundColor Red
        }
        Write-Host "Journaux : console Scaleway, conteneur $CloudName, onglet Logging." -ForegroundColor Yellow
        exit 1
    }
    return $ct
}

function Get-AuthToken {
    <#  The key of the private endpoint, read from ..\system\.env where the
        pipeline reads it too. Returned, never printed.  #>
    $envFile = Join-Path $PSScriptRoot '..\system\.env'
    if (-not (Test-Path $envFile)) { return '' }
    $line = Get-Content $envFile | Where-Object { $_ -match '^\s*PRODUCER_AUTH_TOKEN\s*=' } |
            Select-Object -First 1
    if (-not $line) { return '' }
    return ($line -replace '^\s*PRODUCER_AUTH_TOKEN\s*=\s*', '').Trim().Trim('"').Trim("'")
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
            @{ n = 'deploy'; d = "construit, pousse et deploie sur Scaleway, en acces prive [-MaxWindowSeconds 432000] [-MvCpu 250] [-Memory 512MB]" }
            @{ n = 'cloud-status'; d = "/status de l'instance Scaleway, avec la cle de ..\system\.env" }
        ) | ForEach-Object { Write-Host ("  {0,-12} {1}" -f $_.n, $_.d) }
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
        Assert-Corpus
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

    'deploy' {
        <#  B32-L5.2. Build for linux/amd64, push to the private registry, then
            create the producer's container or update it. PRIVATE: every call
            needs an X-Auth-Token (a Scaleway IAM key granted
            ContainersPrivateAccess), which the pipeline reads from
            PRODUCER_AUTH_TOKEN in ..\system\.env. The IAM application, its
            policy and its key are made once in the console: see README.md,
            section "Deployer sur Scaleway".
            No AWS key: the corpus is in the image.  #>
        Assert-Docker
        Assert-Corpus
        Assert-Scw

        $stamp  = Get-Date -Format 'yyyyMMdd-HHmm'
        $remote = "rg.$Region.scw.cloud/$RegistryNamespace/${Image}:$stamp"

        $reg = @(Get-ScwJson @('registry', 'namespace', 'list', "name=$RegistryNamespace", "region=$Region"))
        if ($reg.Count -eq 0) {
            Invoke-Step "registre $RegistryNamespace (prive)" {
                & $script:Scw registry namespace create name=$RegistryNamespace is-public=false region=$Region
            }
        }
        Invoke-Step 'connexion de docker au registre' { & $script:Scw registry login region=$Region }
        Invoke-Step "docker build $remote (linux/amd64)" {
            & docker build --platform linux/amd64 -t $remote .
        }
        Invoke-Step "docker push $remote" { & docker push $remote }

        $ns = @(Get-ScwJson @('container', 'namespace', 'list', "name=$Namespace", "region=$Region"))
        if ($ns.Count -eq 0) {
            Invoke-Step "espace de noms $Namespace" {
                & $script:Scw container namespace create name=$Namespace region=$Region --wait
            }
            $ns = @(Get-ScwJson @('container', 'namespace', 'list', "name=$Namespace", "region=$Region"))
        }
        $nsId = $ns[0].id

        # One instance, never more: `served` and the rate limit belong to the
        # process. Field names of the Containers API v1: image, mvcpu-limit,
        # memory-limit-bytes (written with its unit: 1GB), https-connections-only (formerly
        # registry-image, cpu-limit, memory-limit in MiB, http-option).
        $settings = @(
            "image=$remote", 'port=4000', 'min-scale=1', 'max-scale=1',
            "mvcpu-limit=$MvCpu", "memory-limit-bytes=$Memory", 'privacy=private',
            'https-connections-only=true',
            'environment-variables.PRODUCER_ON_EXHAUSTED=restart',
            "environment-variables.PRODUCER_MAX_WINDOW_SECONDS=$MaxWindowSeconds",
            "region=$Region")
        # Create and update DEPLOY at once (API v1): no separate deploy call,
        # which right after an update answers 409 "transient state".
        $existing = Get-CloudContainer
        if ($null -eq $existing) {
            Invoke-Step "creation du conteneur $CloudName" {
                & $script:Scw container container create namespace-id=$nsId name=$CloudName @settings
            }
        } else {
            Invoke-Step "mise a jour (et redeploiement) du conteneur $CloudName" {
                & $script:Scw container container update $existing.id @settings
            }
        }
        $ct = Wait-CloudContainer
        Write-Host ""
        Write-Host "Deploye : $remote" -ForegroundColor Green
        Write-Host "Adresse a reporter dans governance.yml (realtime.endpoint) :" -ForegroundColor Cyan
        Write-Host "  $(Get-Endpoint $ct)/current-transactions"
        Write-Host "Fenetre de reprise : $MaxWindowSeconds s. Verifier :  .\fd-producer.ps1 cloud-status" -ForegroundColor DarkGray
        Write-Host ""
    }

    'cloud-status' {
        Assert-Scw
        $ct = Get-CloudContainer
        if ($null -eq $ct) {
            Write-Host "Aucun conteneur $CloudName dans $Namespace ($Region) : .\fd-producer.ps1 deploy" -ForegroundColor Yellow
            exit 0
        }
        $img = if ($ct.PSObject.Properties['image']) { $ct.image } else { $ct.registry_image }
        Write-Host "Conteneur $CloudName : etat $($ct.status), image $img" -ForegroundColor Cyan
        $token = Get-AuthToken
        if (-not $token) {
            Write-Host "PRODUCER_AUTH_TOKEN est vide dans ..\system\.env : l'acces prive repondrait 403." -ForegroundColor Red
            exit 1
        }
        try {
            $status = Invoke-RestMethod -Uri "$(Get-Endpoint $ct)/status" `
                                        -Headers @{ 'X-Auth-Token' = $token } -TimeoutSec 30
            $status | Format-List
        } catch {
            Write-Host "/status ne repond pas : $($_.Exception.Message)" -ForegroundColor Yellow
            Write-Host "Journaux : console Scaleway, conteneur $CloudName, onglet Logging (Cockpit)." -ForegroundColor DarkGray
        }
    }
}
