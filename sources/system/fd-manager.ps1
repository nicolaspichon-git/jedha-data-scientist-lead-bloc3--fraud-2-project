<#
.SYNOPSIS
    Entry point for the project's tasks. PowerShell on Windows.

.DESCRIPTION
    Stands in for a Makefile, which Windows 11 Home does not have. Every task
    stops at the first error: native commands (docker, psql, pytest) raise no
    exception, only $LASTEXITCODE tells, so it is tested at each step.

    Comments are in English, like the rest of the versioned code; the messages
    printed to the operator stay in French.

.EXAMPLE
    .\fd-manager.ps1 pepper
    .\fd-manager.ps1 up
    .\fd-manager.ps1 init
    .\fd-manager.ps1 check
    .\fd-manager.ps1 replay -Batch 6f1c....
    .\fd-manager.ps1 train -CutOff 2020-06-21T03:59:46Z

.NOTES
    Block: B3.
    Lot: B3-L0.
    Covers: B32-EC2-02.
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'setup', 'pepper', 'up', 'down', 'status', 'logs', 'psql',
                 'airflow-user', 'reset', 'init', 'cleanup', 'load', 'train',
                 'ingest', 'observe', 'lock', 'mlflow-reset', 'progress',
                 'alerts', 'health', 'abandoned', 'verdicts', 'report',
                 'timings', 'latency', 'capacity',
                 'check-leak',
                 'realtime',
                 'backfill', 'reference',
                 'measure-hour',
                 'rechoose-threshold',
                 'compare-recipes',
                 'batches',
                 'storage',
                 'mlflow-migrate',
                 'publish',
                 'terraform',
                 'snapshot',
                 'env-prod',
                 'deploy', 'release', 'rollback', 'tunnel',
                 'digests',
                 'purge',
                 'replay', 'forget', 'set-aside', 'dashboard',
                 'tasklog', 'dag-test', 'accept', 'test', 'lint', 'traceability',
                 'typology',
                 'check')]
    [string]$Task = 'help',

    [string]$Batch,

    # set-aside (B32-L4B): why the batch is set aside, on one line. Written in
    # fd_stream_batches and sent on the operations channel.
    [string]$Reason,

    [ValidateSet('postgres', 'airflow-init', 'airflow-scheduler',
                 'airflow-webserver', 'mlflow',
                 'dashboard', 'proxy')]
    [string]$Service,

    # B32-L5L: where the tasks act. pc (default): this machine's stack,
    # docker-compose.yml. scw: the instance, through SSH (host fd-scw of
    # ~/.ssh/config, or FD_SSH_HOST), compose.prod.yml in /opt/aia-fraud-2.
    # Only the tasks of $RemoteTasks accept it. psql-based queries are not
    # affected: they always reach the business database named in .env.
    [ValidateSet('pc', 'scw')]
    [string]$Target = 'pc',

    [string]$TaskId = 'preflight',

    [string]$CutOff,

    # B3-N4: train a recipe without the named features. Omitted, the run follows
    # scoring.drop_features in governance.yml, which is where the decision
    # lives. -Drop none asks for the FULL recipe, the only way back to it since
    # a drop list can never add a column.
    #
    # The digest differs for each list, so every recipe stays rebuildable.
    #
    # [string[]] AND NOT [string]: in PowerShell the comma is the ARRAY
    # operator, so -Drop txn_hour,txn_weekday hands over two strings and
    # binding them to a [string] fails before the script runs a single line.
    # Declared as an array, all three spellings arrive and are joined below:
    #   -Drop txn_hour,txn_weekday
    #   -Drop 'txn_hour','txn_weekday'
    #   -Drop 'txn_hour,txn_weekday'
    [string[]]$Drop,

    # Used by 'observe' (--calls / --burst), 'timings' (the DAG), 'storage'
    # (check|push and the root): forwarded to the script.
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Rest,

    # logs does not follow by default: a following tail needs Ctrl+C to leave,
    # which is a poor default for a task one runs in order to read an error.
    [switch]$Follow,

    # Only used by 'ingest': break the last reading on purpose, for B32-EC5-06.
    [switch]$Corrupt,

    # Only used by 'realtime': a DAG that runs 1,440 times a day has to be
    # startable and stoppable without editing anything.
    [switch]$Start,

    [switch]$Stop,

    # Only used by 'health': the controls are PRINTED by default and sent only
    # when asked. Looking at a transition must not consume the message that
    # would have announced it.
    [switch]$Notify,

    # Used by 'abandoned' and 'digests': the runs (resp. the batches) are LISTED
    # by default and written only when asked. Looking at a journal must not
    # change it. And by 'release' and 'rollback': without it, the plan alone.
    [switch]$Apply,

    # Used by 'purge'. -Before moves the retention boundary for every
    # store at once: a tool of demonstration and of trial, since at 90
    # days nothing would be deleted before February 2027. -Force is the
    # explicit confirmation the guard asks for beyond the declared share.
    [string]$Before,
    [switch]$Verify,
    [switch]$Force,

    # Used by 'publish' (B32-L5H): build and push even though what the images
    # are built from differs from the commit. The tag then ends in -dirty.
    [switch]$AllowDirty
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# Cmdlets follow Get-Location while .NET APIs follow CurrentDirectory: without
# aligning them, a relative path resolves somewhere other than the current
# directory. We also move into the script's own folder so a task works from
# anywhere.
Set-Location $PSScriptRoot
[Environment]::CurrentDirectory = $PWD.Path

function Import-DotEnv {
    <#  docker compose reads .env by itself, PowerShell does not: the tasks that
        call psql directly need POSTGRES_USER and POSTGRES_DB.  #>
    if (-not (Test-Path '.env')) { return }
    foreach ($line in Get-Content '.env') {
        if ($line -match '^\s*([A-Z_][A-Z0-9_]*)\s*=\s*(.*)$') {
            Set-Item -Path "env:$($Matches[1])" -Value $Matches[2].Trim()
        }
    }
}
Import-DotEnv

# Docker Desktop prints a "What's next / Gordon" hint whenever a compose
# command exits non-zero. tasklog exits 2 on purpose when a task has no log, so
# the hint would appear in the middle of a perfectly normal answer.
$env:DOCKER_CLI_HINTS = 'false'

# Two identities, never confused. $PgUser owns the business data (here or on
# a managed database) and is not a superuser. $LocalPgUser is the superuser of
# the stack's own postgres, which holds the airflow and mlflow databases.
$PgUser = if ($env:POSTGRES_USER) { $env:POSTGRES_USER } else { 'fd_owner' }
$LocalPgUser = if ($env:LOCAL_PG_USER) { $env:LOCAL_PG_USER } else { 'postgres' }
$PgDb   = if ($env:POSTGRES_DB)   { $env:POSTGRES_DB }   else { 'fraud-2' }
$PgArgs = @('-U', $PgUser, '-d', $PgDb)

# WHERE psql runs follows where the database is (B32-L2). Locally, inside the
# postgres container of the stack. With POSTGRES_HOST naming another host -- a
# managed database -- in a throw-away postgres:16 container that reaches it
# over the network: the stack's own postgres no longer holds the business
# data. The PG* variables are libpq's, read by psql itself; they are set in
# this process only and passed by name (-e name), so no value is written on a
# command line. sql/ and secrets/ are mounted where the local paths expect
# them: /work/sql for -f, /opt/project/secrets for POSTGRES_SSLROOTCERT.
$PgRemote = [bool]$env:POSTGRES_HOST -and $env:POSTGRES_HOST -ne 'postgres'
if ($PgRemote) {
    $env:PGHOST        = $env:POSTGRES_HOST
    $env:PGPORT        = if ($env:POSTGRES_PORT) { $env:POSTGRES_PORT } else { '5432' }
    $env:PGSSLMODE     = if ($env:POSTGRES_SSLMODE) { $env:POSTGRES_SSLMODE } else { 'verify-full' }
    $env:PGSSLROOTCERT = $env:POSTGRES_SSLROOTCERT
    $env:PGPASSWORD    = $env:POSTGRES_PASSWORD
    $remoteRun = @('run', '--rm',
                   '-e', 'PGHOST', '-e', 'PGPORT', '-e', 'PGSSLMODE',
                   '-e', 'PGSSLROOTCERT', '-e', 'PGPASSWORD',
                   '-v', "$($PWD.Path)/sql:/work/sql:ro",
                   '-v', "$($PWD.Path)/secrets:/opt/project/secrets:ro")
    $PsqlRun = $remoteRun + @('-i', 'postgres:16', 'psql')
    $PsqlTty = $remoteRun + @('-it', 'postgres:16', 'psql')
}
else {
    $PsqlRun = @('compose', 'exec', '-T', 'postgres', 'psql')
    $PsqlTty = @('compose', 'exec', '-it', 'postgres', 'psql')
}
$Psql = $PsqlRun + @('-v', 'ON_ERROR_STOP=1') + $PgArgs

function Invoke-Step {
    <#  Run a native command and stop if it fails.  #>
    param(
        [Parameter(Mandatory)][string]$Label,
        [Parameter(Mandatory)][scriptblock]$Body
    )
    Write-Host "" 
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

function Assert-Publishable {
    <#  Critique J3.2 (B32-L5O): nothing reaches the registry that the tests or
        ruff refuse. An image built on a laptop is only as good as the checks
        run before it leaves; this is where they run, and Invoke-Step stops the
        chain at the first failure, before any docker build or push.
        Called first by 'publish' (B32-L5H).  #>
    Invoke-Step 'tests unitaires avant publication' { & python -m pytest -q }
    Invoke-Step 'ruff avant publication'            { & python -m ruff check . }
}

function Test-Quietly {
    <#  Run a native command for its exit code alone, output discarded. With
        $ErrorActionPreference = 'Stop', Windows PowerShell 5.1 turns any line
        a native command writes to a redirected stderr into a terminating
        error: the probe would throw instead of answering. Relaxed here only.
        The same as fd-producer.ps1's.  #>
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

# B32-L5G: the Terraform of `terraform`, pinned as every image of the project.
$TerraformImage = 'hashicorp/terraform:1.16.1'

# B32-L5H: the Scaleway CLI when the Windows binary cannot run -- Smart App
# Control blocked scaleway-cli.exe on 21 December, as it had blocked Terraform
# on the 16th. Pinned likewise. See Assert-Scw.
$ScwImage = 'scaleway/cli:v2.69.0'

# --- the instance (B32-L5L) -------------------------------------------------------
# The SSH host: an alias of ~/.ssh/config (HostName, User root, IdentityFile),
# so neither the address nor the key is written here. The directory of the
# stack and the volume are those of compose.prod.yml and infra/cloud-init.yaml.
$Remote       = ($Target -eq 'scw')
$RemoteHost   = if ($env:FD_SSH_HOST) { $env:FD_SSH_HOST } else { 'fd-scw' }
$RemoteDir    = '/opt/aia-fraud-2'
$RemoteVolume = '/srv/aia-fraud-2'

# The tasks that accept -Target scw, checked one by one (decision of 16
# December): the operation of the stack and what the cut-over needs. The
# others act on this machine only -- load, init, reset, publish, the analysis
# tools -- and refuse -Target scw rather than half-work there. dag-test is out:
# it tests dag_load_history, which has no business on the instance.
$RemoteTasks = @('up', 'down', 'status', 'logs', 'realtime', 'ingest', 'train',
                 'report', 'health', 'alerts', 'abandoned', 'tasklog', 'storage',
                 'replay', 'forget', 'set-aside', 'purge', 'digests',
                 'compare-recipes')

function ConvertTo-ShellWord {
    <#  One argument as the remote bash reads it: bare when it holds only safe
        characters, between single quotes otherwise, a quote inside becoming
        '\''. Single quotes, because they protect everything, $ and spaces
        included.  #>
    param([AllowEmptyString()][string]$Word)
    if ($Word -match '^[A-Za-z0-9_./:=@%+,-]+$') { return $Word }
    return "'" + ($Word -replace "'", "'\''") + "'"
}

function Invoke-Remote {
    <#  Run one bash line on the instance. The line travels in BASE64: Windows
        PowerShell eats the double quotes of any argument handed to a native
        command (see Write-ConfFile), and ssh joins its arguments into one
        string for the remote shell, which would split them again. Base64
        holds neither quote nor space. bash reads the decoded line through a
        process substitution, so its standard input stays ssh's -- a pipe, or
        the terminal with -Tty (logs -Follow, Ctrl+C).  #>
    param(
        [Parameter(Mandatory)][string]$Line,
        [switch]$Tty,
        [switch]$Batch
    )
    $b64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($Line))
    # Batch mode always: ssh never asks anything. A passphrase prompt in the
    # middle of a task -- written where a captured output swallows it -- hung
    # `status -Target scw` on 16 December. The key comes from the agent
    # (ssh-add), or ssh fails at once and says so.
    $timeout = if ($Batch) { 'ConnectTimeout=5' } else { 'ConnectTimeout=10' }
    $sshArgs = @('-o', 'BatchMode=yes', '-o', $timeout)
    # -n without a terminal: ssh then leaves the console's input alone (stdin
    # from NUL). On Windows, ssh can otherwise alter the console mode when its
    # output is captured, and the prompt that comes back no longer echoes.
    # No task sent to the instance reads the keyboard; -Tty keeps it.
    $sshArgs += $(if ($Tty) { @('-t') } else { @('-T', '-n') })
    & ssh @sshArgs $RemoteHost "bash <(echo $b64 | base64 -d)"
}

function Invoke-Compose {
    <#  docker compose, here or on the instance (-Target scw). Every task goes
        through this one door, so a task cannot reach the wrong stack by
        accident. On the instance: compose.prod.yml, in /opt/aia-fraud-2. The
        exit code is ssh's, which is the remote command's.  #>
    if (-not $Remote) {
        & docker compose @args
        return
    }
    # NULL and empty arguments are dropped, as Windows PowerShell drops them
    # when it calls a native command locally. A task splatting an empty $Rest
    # (health without -Notify) otherwise sent '' to the instance, and the
    # script refused it: "unrecognized arguments:" (17 December).
    $kept = @($args | Where-Object { $null -ne $_ -and "$_" -ne '' } | ForEach-Object { "$_" })
    $words = @('docker', 'compose', '-f', 'compose.prod.yml') + $kept
    $line = 'cd ' + $RemoteDir + ' && ' + (($words | ForEach-Object { ConvertTo-ShellWord $_ }) -join ' ')
    $tty = (@($args) -contains '--follow') -or (@($args) -contains '-it')
    Invoke-Remote -Line $line -Tty:$tty
}

function Test-RemoteConfigured {
    <#  Whether ~/.ssh/config declares the host: without a Host block, ssh -G
        answers the alias itself as hostname.  #>
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $config = @(& ssh -G $RemoteHost 2>$null)
    $ErrorActionPreference = $saved
    $name = @($config | Where-Object { $_ -match '^hostname ' }) -join ''
    return ($name -and $name -ne "hostname $RemoteHost")
}

function Assert-Ssh {
    <#  The instance answers, with the key, before anything is asked of it.  #>
    if (-not (Test-RemoteConfigured)) {
        Write-Host ""
        Write-Host "Hote SSH '$RemoteHost' inconnu de ~/.ssh/config." -ForegroundColor Red
        Write-Host "Ajouter (adresse : .\fd-manager.ps1 terraform output address) :" -ForegroundColor Yellow
        Write-Host "  Host $RemoteHost"
        Write-Host "      HostName <adresse de l'instance>"
        Write-Host "      User root"
        Write-Host "      IdentityFile ~/.ssh/aia-fraud-2"
        Write-Host ""
        exit 1
    }
    $global:LASTEXITCODE = 0
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $answer = @(& ssh -n -o BatchMode=yes -o ConnectTimeout=10 $RemoteHost true 2>&1 | ForEach-Object { "$_" })
    $code = $LASTEXITCODE
    $ErrorActionPreference = $saved
    if ($code -ne 0) {
        Write-Host ""
        Write-Host "L'instance ne repond pas en SSH ($RemoteHost, code $code) :" -ForegroundColor Red
        $answer | Select-Object -Last 3 | ForEach-Object { Write-Host "  $_" }
        Write-Host "Cle non chargee dans l'agent ?  Start-Service ssh-agent ; ssh-add `$HOME\.ssh\aia-fraud-2" -ForegroundColor Yellow
        Write-Host "Adresse du PC changee ?  admin_cidr dans infra\terraform.tfvars, puis terraform apply" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

function Assert-SingleScheduler {
    <#  Never two Airflow on the same database (D1, 1.7). Before a scheduler
        is started, or the stream activated, on one side, the other side's
        scheduler must be stopped: the two stacks have their own metadata and
        would each run every DAG against the same business database.

        Towards the instance: checked only when ~/.ssh/config declares it, in
        batch mode (no passphrase prompt in the middle of a local `up`). An
        instance that cannot be asked is SAID, not taken as a yes.  #>
    if ($Remote) {
        $saved = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        $id = @(& docker compose ps -q airflow-scheduler 2>$null) -join ''
        $ErrorActionPreference = $saved
        if ($id) {
            Write-Host ""
            Write-Host "L'ordonnanceur du PC tourne : jamais deux Airflow sur la meme base." -ForegroundColor Red
            Write-Host "Sur le PC d'abord :  .\fd-manager.ps1 realtime -Stop   puis   .\fd-manager.ps1 down" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        return
    }
    if (-not (Test-RemoteConfigured)) { return }
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $global:LASTEXITCODE = 0
    $id = @(Invoke-Remote -Batch -Line ('cd ' + $RemoteDir +
            ' && docker compose -f compose.prod.yml ps -q airflow-scheduler') 2>$null) -join ''
    $code = $LASTEXITCODE
    $ErrorActionPreference = $saved
    if ($code -ne 0) {
        Write-Host "  (instance non interrogee, code $code : verifiez vous-meme que son ordonnanceur est arrete)" -ForegroundColor Yellow
        $global:LASTEXITCODE = 0
        return
    }
    if ($id) {
        Write-Host ""
        Write-Host "L'ordonnanceur de l'INSTANCE tourne : jamais deux Airflow sur la meme base." -ForegroundColor Red
        Write-Host "Sur l'instance d'abord :  .\fd-manager.ps1 realtime -Stop -Target scw   puis   down -Target scw" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

function Invoke-Release {
    <#  'release' and 'rollback' (B32-L5H, 22 December). The order of a
        deployment and its decisions are in tools/release.py, where pytest holds
        them; it calls this script back for publish, deploy and init. Here,
        only what must be true before it starts.  #>
    param([Parameter(Mandatory)][string]$Command)
    Assert-Env
    Assert-Docker
    Assert-Ssh
    # Read by Assert-SingleScheduler: the PC's scheduler must be stopped.
    $Remote = $true
    Assert-SingleScheduler
    $releaseArgs = @($Command)
    if ($Apply) { $releaseArgs += '--apply' }
    if ($Force) { $releaseArgs += '--force' }
    & python tools/release.py @releaseArgs
    exit $LASTEXITCODE
}

function Assert-MlflowMigrated {
    <#  The MLflow server creates its tables in an empty registry when it
        starts. On the instance, before `mlflow-migrate`, that would make the
        managed registry non-empty -- and mlflow-migrate then refuses the copy
        of the PC's (B32-L5F). So the server starts there only once the copy is
        done: the registry has its tables.  #>
    if (-not $PgRemote) { return }
    $env:PGUSER     = 'fd_mlflow'
    $env:PGDATABASE = 'mlflow'
    $env:PGPASSWORD = $env:MLFLOW_DB_PASSWORD
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $probe = & docker @remoteRun -e PGUSER -e PGDATABASE postgres:16 `
                 psql -tA -c 'SELECT to_regclass(''public.experiments'') IS NOT NULL' 2>$null
    $ErrorActionPreference = $saved
    $env:PGPASSWORD = $env:POSTGRES_PASSWORD
    Remove-Item Env:PGUSER, Env:PGDATABASE
    if ("$probe".Trim() -ne 't') {
        Write-Host ""
        Write-Host "Le registre MLflow gere est vide : le serveur de l'instance y creerait ses" -ForegroundColor Red
        Write-Host "tables, et mlflow-migrate refuserait ensuite la copie de celui du PC." -ForegroundColor Red
        Write-Host "D'abord :  .\fd-manager.ps1 mlflow-migrate s3://<bucket>" -ForegroundColor Yellow
        Write-Host "Ou demarrer sans mlflow :  .\fd-manager.ps1 up -Target scw <services>" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

function Assert-Scw {
    <#  The Scaleway CLI: `scw`, or `scaleway-cli` when WinGet installed it.
        $script:Scw holds the one found, called as `& $script:Scw <args>`.
        When neither runs -- absent, or blocked by Smart App Control, which
        throws instead of failing (21 December) -- the pinned official image
        takes over: $script:Scw becomes a script block that runs it with the
        operator's profile mounted READ-ONLY, the same file `terraform` mounts,
        at a neutral path named by SCW_CONFIG_PATH: from v2.69 the image no
        longer runs as root and looks under /.config (21 December).
        $script:ScwInContainer says which: a CLI in a container cannot log the
        PC's docker into the registry, so `publish` then logs in itself.  #>
    $script:ScwInContainer = $false
    foreach ($name in @('scw', 'scaleway-cli')) {
        $found = Get-Command $name -ErrorAction SilentlyContinue | Select-Object -First 1
        if (-not $found) { continue }
        if ($found.CommandType -eq 'Alias') { $found = $found.ResolvedCommand }
        if (-not $found -or -not $found.Source) { continue }
        $script:Scw = $found.Source
        $runs = $false
        try { $runs = Test-Quietly { & $script:Scw version } } catch { $runs = $false }
        if ($runs) { return }
    }
    Assert-Docker
    $config = if ($env:SCW_CONFIG_PATH) { $env:SCW_CONFIG_PATH } else { Join-Path $env:USERPROFILE '.config\scw\config.yaml' }
    if (-not (Test-Path $config)) {
        Write-Host "Scaleway CLI inutilisable et profil scw introuvable ($config)." -ForegroundColor Red
        exit 1
    }
    $script:ScwConfig = $config
    $script:ScwInContainer = $true
    $script:Scw = {
        & docker run --rm -i -v "$($script:ScwConfig):/scw/config.yaml:ro" -e SCW_CONFIG_PATH=/scw/config.yaml `
            -e SCW_PROFILE $script:ScwImage @args
    }
    $null = Test-Quietly { & docker pull $script:ScwImage }
    if (Test-Quietly { & $script:Scw version }) {
        Write-Host "Scaleway CLI : utilise l'image $script:ScwImage (binaire Windows absent ou bloque)." -ForegroundColor Yellow
        return
    }
    Write-Host "Scaleway CLI introuvable (ni scw, ni scaleway-cli, ni l'image $script:ScwImage)." -ForegroundColor Red
    exit 1
}

function Get-Revision {
    <#  The commit the production images are built from (B32-L5H), for their
        tag and their label. Refused when what the builds copy differs from it,
        untracked files included -- the tag would name a commit the images do
        not contain. -AllowDirty builds anyway: the revision ends in -dirty.
        Only what .dockerignore lets through counts. The same rule as
        fd-producer.ps1's.  #>
    $paths = @('.dockerignore', 'airflow', 'mlflow', 'dashboard', 'fraud', 'sql',
               'tools', 'governance.yml')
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
        Write-Host "Aucun commit pour etiqueter les images : $PSScriptRoot est-il un depot git ?" -ForegroundColor Red
        exit 1
    }
    $sha = "$sha".Trim()
    if ($changes.Count -gt 0) {
        if (-not $AllowDirty) {
            Write-Host "Le contenu des images differe du commit ${sha} :" -ForegroundColor Red
            $changes | Select-Object -First 10 | ForEach-Object { Write-Host "  $_" -ForegroundColor Red }
            Write-Host "Commiter d'abord, ou publier quand meme avec -AllowDirty (etiquette en -dirty)." -ForegroundColor Yellow
            exit 1
        }
        Write-Host "Publication de modifications non commitees : l'etiquette finit en -dirty." -ForegroundColor Yellow
        return "$sha-dirty"
    }
    return $sha
}

function Enable-Dag {
    <#  A DAG is PAUSED when Airflow first sees it (dags_are_paused_at_creation,
        on by default), and after every `reset` it is seen for the first time
        again. A run triggered on a paused DAG is created all the same, in state
        queued, and never starts: no error anywhere, the run just waits. On
        2026-12-08 both history loads (local and Scaleway) sat queued that way.

        Returns whether the DAG was paused, because unpausing is not neutral for
        every DAG. For one with schedule=None (dag_load_history) it starts
        nothing. For a SCHEDULED one (dag_train, Monday 03:00) Airflow at once
        creates the run of the last elapsed interval -- catchup=False only
        spares the older ones. On 2026-12-09 `train` after a `reset` thus ran
        twice: that scheduled run, then the manual trigger. The caller decides
        what to do with the answer.

        Airflow says "No paused DAGs were found" when there was nothing to
        unpause: that sentence is what this reads.  #>
    param([Parameter(Mandatory)][string]$DagId)
    Write-Host "--- activation de $DagId (en pause a sa creation)" -ForegroundColor Cyan
    # Continue, in this function only: under 'Stop', Windows PowerShell turns
    # every line the CLI writes on stderr into a terminating error.
    $ErrorActionPreference = 'Continue'
    $global:LASTEXITCODE = 0
    $out = @(Invoke-Compose exec -T airflow-scheduler airflow dags unpause $DagId 2>&1 |
             ForEach-Object { "$_" })
    $code = $LASTEXITCODE
    $out | ForEach-Object { Write-Host $_ }
    if ($code -ne 0) {
        Write-Host ""
        Write-Host "ECHEC : activation de $DagId (code $code)" -ForegroundColor Red
        Write-Host "La chaine s'arrete ici." -ForegroundColor Red
        Write-Host ""
        exit 1
    }
    return -not (($out -join "`n") -match 'No paused DAGs')
}

function Assert-Env {
    <#  Without .env, docker compose substitutes an empty string for every
        variable and postgres starts with no password and no named database.
        Better to refuse.  #>
    if (-not (Test-Path '.env')) {
        Write-Host ""
        Write-Host "Il n'y a pas de fichier .env." -ForegroundColor Red
        Write-Host "Lancez d'abord :  .\fd-manager.ps1 setup" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
    # RENAMED ON 2026-12-10: FD_DASHBOARD_PASSWORD -> DASHBOARD_PASSWORD. Under
    # its former name the value would be silently ignored, and the dashboard
    # would start with an empty password.
    $stale = @(Get-Content '.env' | Where-Object { $_ -match '^FD_DASHBOARD_PASSWORD=' }).Count -gt 0
    if ($stale) {
        Write-Host ""
        Write-Host "FD_DASHBOARD_PASSWORD a ete renommee DASHBOARD_PASSWORD." -ForegroundColor Red
        Write-Host "Renommez la ligne dans .env (la valeur ne change pas)." -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
    $hasPepper = @(Get-Content '.env' |
                   Where-Object { $_ -match '^FRAUD_PEPPER=.+' }).Count -gt 0
    if (-not $hasPepper) {
        Write-Host ""
        Write-Host "FRAUD_PEPPER est vide dans .env." -ForegroundColor Red
        Write-Host "La pseudonymisation serait sans poivre, donc reversible." -ForegroundColor Red
        Write-Host "Lancez :  .\fd-manager.ps1 setup" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
    <#  B32-L2: the two service databases are created at first boot, by
        sql/initdb/010_databases.sh, out of these two values. Missing, the
        cluster initialises WITHOUT the airflow and mlflow databases -- and
        the entrypoint never replays that directory, so the only way back is
        to drop the volume. Refusing here costs less than finding out from an
        airflow-init that will not start.  #>
    foreach ($name in @('LOCAL_PG_PASSWORD', 'AIRFLOW_DB_PASSWORD', 'MLFLOW_DB_PASSWORD')) {
        $filled = @(Get-Content '.env' |
                    Where-Object { $_ -match ('^' + $name + '=.+') }).Count -gt 0
        if (-not $filled) {
            Write-Host ""
            Write-Host "$name est vide dans .env." -ForegroundColor Red
            Write-Host "Le serveur postgres local ou ses bases de service ne seraient pas crees." -ForegroundColor Red
            Write-Host "Lancez :  .\fd-manager.ps1 setup" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
    }
}

function Assert-Docker {
    <#  The daemon is not answering: Docker Desktop is closed, or WSL2 is not
        ready.  #>
    $global:LASTEXITCODE = 0
    $null = & docker info 2>&1
    if ($LASTEXITCODE -ne 0) {
        Write-Host ""
        Write-Host "Le demon Docker ne repond pas." -ForegroundColor Red
        Write-Host "Ouvrez Docker Desktop et attendez que l'icone cesse de clignoter," -ForegroundColor Yellow
        Write-Host "puis relancez. Sous Windows 11 Home, Docker Desktop exige WSL2." -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

function Write-ConfFile {
    <#  Writes a JSON conf to disk and returns its container path.

        Shared by replay and train so the two cannot drift. No double quote may
        cross PowerShell on its way to a native command -- its argument layer
        eats them -- so the quotes are produced by [char]34 and the file is
        written byte for byte, without a BOM. No value may hold a space: bash
        reads the file back by UNQUOTED command substitution, which keeps the
        quotes but splits on whitespace -- and the pairs are joined without a
        space after the comma for the same reason.

        Several keys since B3-N4: a run may carry both a cut-off and an amputated
        feature list. A comma-separated list of column names holds no space, so
        it travels through this route unchanged.  #>
    param(
        [Parameter(Mandatory)][string]$Name,
        [Parameter(Mandatory)][string[]]$Keys,
        [Parameter(Mandatory)][string[]]$Values
    )
    if ($Keys.Count -ne $Values.Count) {
        Write-Host "Write-ConfFile : $($Keys.Count) cle(s) pour $($Values.Count) valeur(s)" -ForegroundColor Red
        exit 1
    }
    $q = [char]34
    $pairs = @()
    for ($i = 0; $i -lt $Keys.Count; $i++) {
        if ($Values[$i] -match '\s') {
            Write-Host "La valeur ne doit pas contenir d'espace : '$($Values[$i])'" -ForegroundColor Red
            exit 1
        }
        $pairs += ($q + $Keys[$i] + $q + ':' + $q + $Values[$i] + $q)
    }
    $path = Join-Path $PWD ".local_cache/$Name"
    [System.IO.File]::WriteAllText(
        $path,
        '{' + ($pairs -join ',') + '}',
        (New-Object System.Text.UTF8Encoding($false)))
    # On the instance (B32-L5L), the container reads it from the volume:
    # local_cache/ there is what /opt/project/.local_cache mounts.
    if ($Remote) {
        Invoke-Step "copie de $Name sur l'instance" {
            & scp -q -o BatchMode=yes $path ($RemoteHost + ':' + $RemoteVolume + '/local_cache/' + $Name)
        }
    }
    return '/opt/project/.local_cache/' + $Name
}

function New-Pepper {
    <#  Pepper for the pseudonymisation HMAC: 32 bytes from a cryptographic
        generator. Get-Random will not do -- it is not secure.  #>
    $bytes = [byte[]]::new(32)
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    return (($bytes | ForEach-Object { $_.ToString('x2') }) -join '')
}

# -Target scw: only the tasks checked for the instance, and an instance that
# answers (B32-L5L).
if ($Remote) {
    if ($Task -notin $RemoteTasks) {
        Write-Host ""
        Write-Host "'$Task' n'agit que sur le PC : -Target scw refuse." -ForegroundColor Red
        Write-Host ("Taches sur l'instance : {0}" -f ($RemoteTasks -join ', ')) -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
    Assert-Ssh
    Write-Host "(instance : $RemoteHost, $RemoteDir/compose.prod.yml)" -ForegroundColor DarkGray
}

switch ($Task) {

    'help' {
        Write-Host "`nTaches disponibles`n" -ForegroundColor Yellow
        @(
            @{ n = 'setup';        d = 'cree .env et y inscrit un FRAUD_PEPPER (a lancer en premier)' }
            @{ n = 'pepper';       d = 'affiche un FRAUD_PEPPER sans toucher a .env' }
            @{ n = 'up';           d = 'demarre postgres, airflow, mlflow, streamlit' }
            @{ n = 'down';         d = 'arrete tout' }
            @{ n = 'reset';        d = 'DETRUIT les volumes et repart de zero' }
            @{ n = 'status';       d = 'etat des services, et journaux de ceux qui ont quitte' }
            @{ n = 'logs';         d = 'journaux : .\fd-manager.ps1 logs -Service airflow-scheduler [-Follow]' }
            @{ n = 'psql';         d = 'session psql interactive sur la base' }
            @{ n = 'airflow-user'; d = 'liste les comptes Airflow et remet admin / admin' }
            @{ n = 'init';         d = 'applique le DDL et la fonction (rejouable)' }
            @{ n = 'load';         d = 'declenche B3-S1 (chargement historique)' }
            @{ n = 'train';        d = 'declenche B3-S2 : .\fd-manager.ps1 train [-CutOff 2020-06-21T03:59:46Z] [-Drop none]' }
            @{ n = 'cleanup';      d = 'supprime roles et tables de l''ancien nommage (sans prefixe)' }
            @{ n = 'progress';     d = 'ou en sont les executions, tache par tache' }
            @{ n = 'typology';     d = 'typologie et volume de chaque magasin de donnees' }
            @{ n = 'timings';      d = 'duree de chaque tache de la derniere execution (dag_load_history par defaut)' }
            @{ n = 'latency';      d = 'aller-retour vers la base metier, locale ou distante' }
            @{ n = 'capacity';     d = 'verifie la capacite des analystes sur les 91 jours rejoues [-- --version v]' }
            @{ n = 'observe';      d = 'observe et mesure l''API [R4], rapporte sous runtime/observations/' }
            @{ n = 'ingest';       d = 'declenche un cycle temps reel : .\fd-manager.ps1 ingest [-Corrupt]' }
            @{ n = 'alerts';       d = 'etat des alertes et de leur notification' }
            @{ n = 'health';       d = 'les six controles du pipeline (-Notify pour envoyer)' }
            @{ n = 'abandoned';    d = 'liste les executions restees en cours (-Apply pour les fermer)' }
            @{ n = 'report';       d = 'produit le rapport du matin (--date 2026-11-16)' }
            @{ n = 'verdicts';     d = 'ecrit les verdicts retenus, hors de tout scoring' }
            @{ n = 'check-leak';   d = 'exige le meme score avec is_fraud=0 et is_fraud=1' }
            @{ n = 'realtime';     d = 'etat du DAG a la minute : .\fd-manager.ps1 realtime [-Start|-Stop]' }
            @{ n = 'backfill';     d = 'recalcule les features stockees et reconcilie les deux modes' }
            @{ n = 'reference';    d = 'copie en base les mesures B3-M5 des run.json anterieurs a B3-R10 (-- --dry-run)' }
            @{ n = 'measure-hour'; d = 'ce que txn_hour fait au modele sur le flux' }
            @{ n = 'rechoose-threshold'; d = 'rechoisit le seuil sur la distribution du flux' }
            @{ n = 'compare-recipes';    d = 'compare deux recettes : --against <version> ; seul, liste les versions' }
            @{ n = 'lock';         d = 'releve les versions resolues : <image>/requirements.lock' }
            @{ n = 'mlflow-reset'; d = 'recree le volume MLflow (detruit son historique)' }
            @{ n = 'batches';      d = 'liste les lots de la zone brute et leur execution' }
            @{ n = 'storage';      d = 'bucket : storage check|push|pull [s3://<bucket>] (essai, copie vers le bucket ou retour)' }
            @{ n = 'publish';      d = 'images de production : tests, ruff, construction, envoi au registre (tag = commit)' }
            @{ n = 'env-prod';     d = '.env de l''instance : env-prod <etiquette> <nom de l''instance> s3://<bucket> (aucune valeur affichee)' }
            @{ n = 'deploy';       d = 'instance : copie compose.prod.yml, proxy, initdb, certificat, .env.prod ; docker compose pull ; ne demarre rien' }
            @{ n = 'release';      d = 'publie et met en service le commit courant, verifie ; sans -Apply, montre le plan' }
            @{ n = 'rollback';     d = 'remet en service l''etiquette precedente ; sans -Apply, montre le plan' }
            @{ n = 'tunnel';       d = 'instance : Airflow sur http://localhost:18081, MLflow sur :18001 (Ctrl+C ferme)' }
            @{ n = 'terraform';    d = 'infra/ : terraform init|plan|apply|output, dans un conteneur (profil scw de l''operateur)' }
            @{ n = 'snapshot';     d = 'instantane du volume de l''instance (snapshot [list]) : profil scw, depuis le PC' }
            @{ n = 'mlflow-migrate'; d = 'bascule : artefacts MLflow -> bucket, registre -> base geree (mlflow-migrate s3://<bucket>)' }
            @{ n = 'digests';      d = 'lots sans empreinte (-Apply pour la relever)' }
            @{ n = 'purge';        d = 'purge a blanc (-Before ; -Apply pour supprimer)' }
            @{ n = 'replay';       d = 'rejoue un lot : .\fd-manager.ps1 replay -Batch <uuid>' }
            @{ n = 'forget';       d = 'oublie un lot rate : forget -Batch <uuid> [-Apply]' }
            @{ n = 'set-aside';    d = 'ecarte un lot qui bloque la file : set-aside -Batch <uuid> -Reason "<motif>" [-Apply]' }
            @{ n = 'dashboard';    d = 'demarre le tableau de bord (http://localhost:8501) [-Stop]' }
            @{ n = 'tasklog';      d = 'affiche le dernier journal : .\fd-manager.ps1 tasklog -TaskId backfill_features' }
            @{ n = 'dag-test';     d = 'execute une tache en direct : .\fd-manager.ps1 dag-test -TaskId preflight' }
            @{ n = 'test';         d = 'tests unitaires, sans base ni Airflow' }
            @{ n = 'lint';         d = 'ruff' }
            @{ n = 'traceability'; d = 'regenere TRACEABILITY.md' }
            @{ n = 'accept';       d = 'criteres d''acceptation chiffres de B3-S1' }
            @{ n = 'check';        d = 'tout : acceptation, tracabilite, tests, concordance' }
        ) | ForEach-Object { Write-Host ("  {0,-13} {1}" -f $_.n, $_.d) }
        Write-Host ''
    }

    'setup' {
        if (-not (Test-Path '.env')) {
            Copy-Item '.env-example' '.env'
            Write-Host "  .env cree depuis .env-example" -ForegroundColor Green
        }
        else {
            Write-Host "  .env existe deja, conserve" -ForegroundColor Yellow
        }

        $lines = @(Get-Content '.env')
        if ($lines -match '^FRAUD_PEPPER=.+') {
            Write-Host "  FRAUD_PEPPER deja renseigne, laisse intact" -ForegroundColor Yellow
            Write-Host "  (le changer invaliderait tous les client_key deja calcules)"
        }
        else {
            $p = New-Pepper
            $lines = $lines | ForEach-Object {
                if ($_ -match '^FRAUD_PEPPER=') { "FRAUD_PEPPER=$p" } else { $_ }
            }
            # No BOM: otherwise docker compose would read a variable named
            # <BOM>POSTGRES_USER on the first line.
            [System.IO.File]::WriteAllLines(
                (Join-Path $PWD '.env'), $lines,
                (New-Object System.Text.UTF8Encoding($false)))
            Write-Host "  FRAUD_PEPPER genere et inscrit" -ForegroundColor Green
        }

        # The dashboard's password (B3-S6/B3-R0). Generated like the pepper, and for
        # the same reason it is never versioned. The line is added when absent:
        # every .env made before B3-S6 lacks it, and a replace-only loop would
        # silently leave the dashboard without a password -- unable to log in,
        # which is safe, but for no reason anybody would guess.
        $lines = @(Get-Content '.env')
        if ($lines -match '^DASHBOARD_PASSWORD=.+') {
            Write-Host "  DASHBOARD_PASSWORD deja renseigne, laisse intact" -ForegroundColor Yellow
        }
        else {
            $d = New-Pepper
            if ($lines -match '^DASHBOARD_PASSWORD=') {
                $lines = $lines | ForEach-Object {
                    if ($_ -match '^DASHBOARD_PASSWORD=') { "DASHBOARD_PASSWORD=$d" } else { $_ }
                }
            }
            else {
                $lines += ''
                $lines += '# Password of fd_dashboard, the role the dashboard logs in as (B3-S6).'
                $lines += "DASHBOARD_PASSWORD=$d"
            }
            [System.IO.File]::WriteAllLines(
                (Join-Path $PWD '.env'), $lines,
                (New-Object System.Text.UTF8Encoding($false)))
            Write-Host "  DASHBOARD_PASSWORD genere et inscrit" -ForegroundColor Green
            Write-Host "  (a appliquer a la base :  .\fd-manager.ps1 init)"
        }

        # The two service database passwords (B32-L2). Same treatment as the
        # dashboard's, and for the same reason: a versioned file is not a place
        # for a secret. The line is added when absent -- every .env made before
        # B32-L2 lacks it -- and a value already there is never replaced: the
        # roles got theirs at the first boot of postgres, and only then.
        foreach ($name in @('LOCAL_PG_PASSWORD', 'AIRFLOW_DB_PASSWORD', 'MLFLOW_DB_PASSWORD')) {
            $lines = @(Get-Content '.env')
            if ($lines -match ('^' + $name + '=.+')) {
                Write-Host "  $name deja renseigne, laisse intact" -ForegroundColor Yellow
                continue
            }
            $v = New-Pepper
            if ($lines -match ('^' + $name + '=')) {
                $lines = $lines | ForEach-Object {
                    if ($_ -match ('^' + $name + '=')) { "$name=$v" } else { $_ }
                }
            }
            else {
                $lines += ''
                $lines += '# Password generated for the local postgres server (B32-L2).'
                $lines += "$name=$v"
            }
            [System.IO.File]::WriteAllLines(
                (Join-Path $PWD '.env'), $lines,
                (New-Object System.Text.UTF8Encoding($false)))
            Write-Host "  $name genere et inscrit" -ForegroundColor Green
            Write-Host "  (lu au PREMIER demarrage de postgres : sur un volume existant, .\fd-manager.ps1 reset)"
        }

        Write-Host ""
        Write-Host "Pret. Ouvrez Docker Desktop, puis :  .\fd-manager.ps1 up" -ForegroundColor Cyan
        Write-Host ""
    }

    'pepper' {
        $p = New-Pepper
        Write-Host "`nFRAUD_PEPPER=$p`n" -ForegroundColor Green
        Write-Host "A coller dans .env. Ne jamais versionner, ne jamais journaliser."
        Write-Host "Le changer invalide tous les client_key deja calcules.`n" -ForegroundColor Yellow
    }

    'up' {
        Assert-Env
        Assert-Docker
        if ($Remote) {
            <#  B32-L5L. The published images, nothing built. Services may be
                named (up -Target scw proxy dashboard); none named is all of
                them, which is the cut-over's. The scheduler starts only if
                the PC's is stopped, MLflow only once its registry is copied.  #>
            $services = @($Rest | Where-Object { $_ })
            $all = ($services.Count -eq 0)
            if ($all -or $services -contains 'airflow-scheduler') { Assert-SingleScheduler }
            if ($all -or $services -contains 'mlflow') { Assert-MlflowMigrated }
            $label = if ($all) { 'instance : up (tous les services)' } else { "instance : up $($services -join ' ')" }
            Invoke-Step $label { Invoke-Compose up -d --remove-orphans @services }
            Write-Host ""
            Invoke-Compose ps
            Write-Host ""
            Write-Host "Tableau de bord : https://<DASHBOARD_HOST>   (comptes : secrets/dashboard_users)" -ForegroundColor Cyan
            Write-Host "Airflow, MLflow : .\fd-manager.ps1 tunnel   puis http://localhost:18081 et :18001" -ForegroundColor Cyan
            Write-Host "Les DAG arrivent EN PAUSE :  .\fd-manager.ps1 realtime -Start -Target scw" -ForegroundColor DarkGray
            Write-Host ""
            return
        }
        # Never two schedulers (D1, 1.7): the instance's must be stopped.
        Assert-SingleScheduler
        # The noise comes from BuildKit: with no terminal to redraw in place,
        # its progress frame is re-emitted in full on every refresh. An
        # environment variable rather than a flag: --progress is a GLOBAL flag
        # of "docker compose", placed before the verb, and its availability
        # varies between versions.
        $env:BUILDKIT_PROGRESS = 'plain'
        # --remove-orphans: renaming a service leaves the old container in
        # place, and that one goes on holding the published port. That is how
        # the former "airflow" standalone container, with its random password,
        # survived the move to three services.
        # --build on every up: without it, docker compose starts the image it
        # already has, and a change to requirements.txt is silently ignored --
        # which cost us a round on 'No module named sklearn'. Layers are cached,
        # so an unchanged requirements.txt makes this nearly free.
        Invoke-Step 'docker compose up --build' {
            Invoke-Compose up -d --build --remove-orphans
        }
        Write-Host ""
        Invoke-Compose ps
        Write-Host ""
        Write-Host "Airflow    : http://localhost:8081   (admin / admin)" -ForegroundColor Cyan
        Write-Host "MLflow     : http://localhost:8001" -ForegroundColor Cyan
        Write-Host "Streamlit  : http://localhost:8501   (fd_dashboard, lecture seule)" -ForegroundColor Cyan
        if (-not $env:DASHBOARD_PASSWORD) {
            Write-Host "  DASHBOARD_PASSWORD est vide : le tableau de bord ne pourra pas se connecter." -ForegroundColor Yellow
            Write-Host "  .\fd-manager.ps1 setup   puis   .\fd-manager.ps1 init" -ForegroundColor Yellow
        }
        Write-Host "PostgreSQL : localhost:8431" -ForegroundColor Cyan
        Write-Host "Producteur : hors de cette pile -- ..\producer\fd-producer.ps1 run" -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Pour consulter la base :  .\fd-manager.ps1 psql"
        Write-Host ""
        Write-Host "Un conteneur << Started >> peut avoir echoue ensuite."
        Write-Host "Verifiez avec :  .\fd-manager.ps1 status"
        Write-Host ""
    }
    'down' {
        Assert-Docker
        Invoke-Step 'docker compose down' {
            Invoke-Compose down --remove-orphans
        }
    }

    'reset' {
        Assert-Docker
        Write-Host ""
        Write-Host "Cette tache SUPPRIME les volumes : les trois bases (metier, Airflow," -ForegroundColor Red
        Write-Host "MLflow) et les artefacts MLflow seront perdus. Au redemarrage," -ForegroundColor Red
        Write-Host "postgres recree les bases airflow et mlflow (sql/initdb)." -ForegroundColor Red
        Write-Host ""
        if ((Read-Host "Taper 'oui' pour confirmer") -ne 'oui') {
            Write-Host "Annule." -ForegroundColor Yellow
            return
        }
        Invoke-Step 'docker compose down -v' {
            Invoke-Compose down -v --remove-orphans
        }
        Write-Host ""
        Write-Host "Volumes supprimes. Repartir avec :" -ForegroundColor Cyan
        Write-Host "  .\fd-manager.ps1 up"
        Write-Host "  .\fd-manager.ps1 init"
        Write-Host ""
    }

    'status' {
        Assert-Docker
        Write-Host ""
        Invoke-Compose ps -a
        Write-Host ""
        # "ps -q" returns an identifier only for a running container, so empty
        # output means the service has exited. Safer than --filter
        # status=running, whose support varies.
        # airflow-init is absent from this list: it migrates the schema and
        # then exits. Seeing it as "Exited (0)" is the expected behaviour.
        $expected = @('postgres', 'airflow-scheduler', 'airflow-webserver', 'mlflow', 'dashboard')
        # The instance has its proxy too (B32-L5L).
        if ($Remote) { $expected += 'proxy' }
        # Running is not enough, healthy is the test (17 December). A
        # container restarting in a loop exists most of the time, so the
        # former check -- a container id from "ps -q" -- counted MLflow as
        # running while the kernel killed it every eleven seconds and its
        # health never left "starting". Now a service counts when its
        # container is running and, if it declares a healthcheck, healthy.
        # One call for all services: one SSH round trip on the instance.
        $rows = @{}
        foreach ($line in @(Invoke-Compose ps -a --format '{{.Service}}|{{.State}}|{{.Health}}')) {
            $f = "$line".Split('|')
            if ($f.Count -ge 2) {
                $rows[$f[0]] = @{ state = $f[1]; health = $(if ($f.Count -ge 3) { $f[2] } else { '' }) }
            }
        }
        $up = 0
        $down = @()
        foreach ($svc in $expected) {
            $r = $rows[$svc]
            $ok = $r -and $r.state -eq 'running' -and ($r.health -in @('', 'healthy'))
            if ($ok) {
                $up++
            }
            else {
                $down += $svc
                $why = if (-not $r) { 'aucun conteneur' }
                       elseif ($r.state -ne 'running') { $r.state }
                       else { "sante : $($r.health) -- demarrage en cours, ou redemarrages en boucle" }
                Write-Host "  $svc : $why. Ses dernieres lignes :" -ForegroundColor Red
                Invoke-Compose logs --tail 15 $svc
                Write-Host ""
            }
        }
        if ($up -eq $expected.Count) {
            Write-Host "Les $($expected.Count) services tournent, en bonne sante." -ForegroundColor Green
            Write-Host "(airflow-init apparait << Exited (0) >> : travail fini.)" -ForegroundColor DarkGray
            Write-Host ""
        }
        else {
            # Always a last line (B32-L5L): without it the output stopped on
            # the logs of the last service down -- none for one never started
            # -- and `status -Target scw` read as frozen on 16 December.
            Write-Host ("{0} service(s) sur {1} tournent en bonne sante ; en defaut : {2}." -f $up, $expected.Count, ($down -join ', ')) -ForegroundColor Yellow
            if ($Remote) {
                Write-Host "(sur l'instance, airflow-scheduler et mlflow ne demarrent qu'a la bascule)" -ForegroundColor DarkGray
            }
            Write-Host ""
        }
    }

    'logs' {
        Assert-Docker
        $tail = if ($Service) { 200 } else { 60 }
        if ($Follow) {
            Write-Host "Suivi en continu. Ctrl+C pour sortir." -ForegroundColor DarkGray
            if ($Service) { Invoke-Compose logs --tail $tail --follow $Service }
            else          { Invoke-Compose logs --tail $tail --follow }
        }
        else {
            if ($Service) { Invoke-Compose logs --tail $tail $Service }
            else          { Invoke-Compose logs --tail $tail }
        }
    }

    'airflow-user' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Utilisateurs connus d'Airflow :" -ForegroundColor Cyan
        Invoke-Compose exec -T airflow-scheduler airflow users list
        Write-Host ""
        # Delete then recreate: safer than reset-password, whose availability
        # varies between Airflow versions. The command is assembled by
        # concatenation rather than with continuations: mixing PowerShell's
        # backtick and bash's backslash in one call only works by accident.
        $cmd = 'airflow users delete --username admin || true; ' +
               'airflow users create --username admin --password admin ' +
               '--firstname Nicolas --lastname Pichon --role Admin ' +
               '--email admin@example.com'
        Invoke-Step 'remise a plat de admin' {
            Invoke-Compose exec -T airflow-scheduler bash -c $cmd
        }
        Write-Host ""
        Write-Host "admin / admin   sur http://localhost:8081" -ForegroundColor Green
        Write-Host ""
    }

    'cleanup' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Nettoyage des objets laisses par l'ancien nommage." -ForegroundColor Cyan
        Write-Host "Le script refuse de supprimer une table qui contient des lignes."
        Write-Host ""
        # Not -v ON_ERROR_STOP=1 here: the script reports with RAISE WARNING on
        # a table it declines to drop, and that is an outcome, not a failure.
        & docker @PsqlRun @PgArgs -f /work/sql/maintenance/010_drop_legacy_objects.sql
        Write-Host ""
    }

    'train' {
        Assert-Env
        Assert-Docker

        $keys = @()
        $values = @()
        $label = 'declenchement de B3-S2'

        if ($CutOff) {
            # A bare date is normalised to an explicit instant rather than left
            # with an implicit zone: a cut-off off by a few hours would silently
            # change which verdicts are considered known.
            if ($CutOff -match '^\d{4}-\d{2}-\d{2}$') {
                $instant = $CutOff + 'T00:00:00Z'
                Write-Host "Coupure '$CutOff' normalisee en $instant" -ForegroundColor DarkGray
            }
            elseif ($CutOff -match '^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$') {
                $instant = $CutOff
            }
            else {
                Write-Host ""
                Write-Host "Coupure illisible : $CutOff" -ForegroundColor Red
                Write-Host "Attendu : 2020-06-21  ou  2020-06-21T03:59:46Z (une date seule = minuit, debut du jour)" -ForegroundColor Yellow
                Write-Host ""
                exit 1
            }
            $keys += 'cut_off'
            $values += $instant
            $label = "$label, coupure $instant"
        }
        else {
            Write-Host "Sans -CutOff : la coupure vient de data_interval_end," -ForegroundColor DarkGray
            Write-Host "ramenee a labels.horizon si elle la depasse." -ForegroundColor DarkGray
        }

        if ($Drop) {
            # Joined here, once. Interpolating the array itself into a message
            # would print "txn_hour txn_weekday" -- space-separated, which is
            # exactly the shape Write-ConfFile refuses, and the message would
            # disagree with what is sent.
            $dropped = ($Drop -join ',')

            # Validated here only for shape. Which names are acceptable is the
            # DAG's business -- datasets.without() holds the recipe and refuses
            # an unknown name, so a typo must not be silently dropped on either
            # side.
            if ($dropped -notmatch '^[a-z_]+(,[a-z_]+)*$') {
                Write-Host ""
                Write-Host "Liste de features illisible : $dropped" -ForegroundColor Red
                Write-Host "Attendu : des noms de colonnes separes par des virgules," -ForegroundColor Yellow
                Write-Host "sans espace. Par exemple : txn_hour,txn_weekday" -ForegroundColor Yellow
                Write-Host ""
                exit 1
            }
            Write-Host ""
            if ($dropped -eq 'none') {
                Write-Host "Recette COMPLETE demandee : les 7 features, dont" -ForegroundColor Yellow
                Write-Host "txn_hour et txn_weekday. C'est aussi la recette declaree" -ForegroundColor Yellow
                Write-Host "dans governance.yml depuis B32-L2B : le producteur sert" -ForegroundColor DarkGray
                Write-Host "l'heure du paiement, +22 fraudes sur 838 (9 decembre 2026)." -ForegroundColor DarkGray
            }
            else {
                Write-Host "Recette AMPUTEE de : $dropped" -ForegroundColor Yellow
                Write-Host "L'empreinte de recette sera differente, donc la recette en" -ForegroundColor DarkGray
                Write-Host "service reste reconstructible et le modele enregistre intact." -ForegroundColor DarkGray
            }
            Write-Host ""
            $keys += 'drop_features'
            $values += $dropped
            $label = "$label, sans $dropped"
        }

        $wasPaused = Enable-Dag 'dag_train'
        if ($wasPaused -and $keys.Count -eq 0) {
            # The scheduled run that unpausing just created IS the training
            # asked for: same cut-off once clamped to labels.horizon, same
            # recipe. A manual trigger on top would train the same model twice
            # and register it twice.
            Write-Host ""
            Write-Host "dag_train etait en pause : sa sortie de pause vient de lancer" -ForegroundColor Yellow
            Write-Host "l'execution planifiee de la derniere periode. C'est l'entrainement" -ForegroundColor Yellow
            Write-Host "demande : pas de declenchement manuel en plus." -ForegroundColor Yellow
        }
        elseif ($keys.Count -gt 0) {
            if ($wasPaused) {
                Write-Host ""
                Write-Host "dag_train etait en pause : une execution planifiee, SANS vos options," -ForegroundColor Yellow
                Write-Host "vient aussi de partir. Elle passera avant la votre (une a la fois)." -ForegroundColor Yellow
            }
            $confPath = Write-ConfFile 'train-conf.json' $keys $values
            $script = 'airflow dags trigger dag_train --conf $(cat ' +
                      $confPath + ')'
            Invoke-Step $label {
                Invoke-Compose exec -T airflow-scheduler bash -c $script
            }
        }
        else {
            Invoke-Step $label {
                Invoke-Compose exec -T airflow-scheduler `
                    airflow dags trigger dag_train
            }
        }

        Write-Host ""
        Write-Host "Suivre :  .\fd-manager.ps1 tasklog -TaskId build_dataset" -ForegroundColor Cyan
        Write-Host ""
    }

    'mlflow-reset' {
        Assert-Docker
        Write-Host ""
        Write-Host "Recreation du volume et de la base MLflow." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "MLflow fige l'emplacement des artefacts A LA CREATION de" -ForegroundColor DarkGray
        Write-Host "l'experience. Une experience nee avec une racine locale y" -ForegroundColor DarkGray
        Write-Host "renvoie les clients pour toujours : il faut la recreer." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Ce qui est DETRUIT  : l'historique MLflow (runs, metriques)." -ForegroundColor Yellow
        Write-Host "Ce qui est CONSERVE : datasets/, les Parquet, model.joblib," -ForegroundColor Green
        Write-Host "                      run.json, requirements.lock, et la base" -ForegroundColor Green
        Write-Host "                      metier. La chaine de tracabilite de" -ForegroundColor Green
        Write-Host "                      B3-M8 vit sur le disque, pas dans MLflow." -ForegroundColor Green
        Write-Host ""
        $answer = Read-Host "Taper OUI pour continuer"
        if ($answer -ne 'OUI') {
            Write-Host "Abandonne." -ForegroundColor Yellow
            exit 0
        }

        Invoke-Step 'arret du service mlflow' {
            Invoke-Compose rm -sf mlflow
        }
        # The volume is not guessed from the folder name: docker names it
        # <project>_mlruns, and the project comes from the name: key of the
        # compose file (aia-fraud-2 since 2026-12-07), which is neither folder.
        #
        # It is looked up by its compose labels, project and volume, and no
        # longer by a '*mlruns*' pattern: on a machine that also runs
        # aia-ml4fd, or that still holds the volumes of this stack's former
        # name, the pattern matched their mlruns too and deleted them.
        $project = (Select-String -Path 'docker-compose.yml' -Pattern '^name:\s*(\S+)').Matches[0].Groups[1].Value
        $volumes = @(& docker volume ls --quiet `
                        --filter "label=com.docker.compose.project=$project" `
                        --filter 'label=com.docker.compose.volume=mlruns')
        if ($volumes.Count -eq 0) {
            Write-Host "  aucun volume mlruns du projet $project : rien a supprimer" -ForegroundColor Yellow
        }
        foreach ($name in $volumes) {
            & docker volume rm $name
            if ($LASTEXITCODE -eq 0) {
                Write-Host "  volume $name supprime" -ForegroundColor Green
            }
            else {
                Write-Host "  volume $name NON supprime (encore utilise ?)" -ForegroundColor Red
            }
        }
        # The registry is in PostgreSQL since B32-L2, not in the volume: dropping
        # the volume alone would leave experiments pointing at artifacts that no
        # longer exist. The database is dropped and recreated empty, owned by
        # fd_mlflow and closed to everyone else, as at first boot. Each -c runs
        # on its own: CREATE DATABASE refuses to run inside a transaction.
        # Always the local server, even when the business database is remote:
        # the mlflow database lives beside airflow's, in the stack's postgres.
        Invoke-Step 'base mlflow recreee vide' {
            Invoke-Compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $LocalPgUser -d postgres `
                -c 'DROP DATABASE IF EXISTS mlflow WITH (FORCE)' `
                -c 'CREATE DATABASE mlflow OWNER fd_mlflow' `
                -c 'REVOKE CONNECT ON DATABASE mlflow FROM PUBLIC'
        }
        Invoke-Step 'redemarrage' {
            Invoke-Compose up -d --build mlflow
        }
        Write-Host ""
        Write-Host "Relancer :  .\fd-manager.ps1 train" -ForegroundColor Cyan
        Write-Host ""
    }

    'ingest' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N2 : un cycle d'ingestion temps reel, a la main." -ForegroundColor Cyan
        Write-Host "Un appel since au producteur, comme dag_ingest (B32-L1B)." -ForegroundColor DarkGray
        Write-Host "Mettre dag_ingest en pause avant : .\fd-manager.ps1 realtime -Stop" -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "  -Corrupt casse volontairement la derniere lecture (B32-EC5-06)." -ForegroundColor DarkGray
        Write-Host ""
        $extra = @()
        if ($Corrupt) { $extra += '--corrupt' }
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/ingest_once.py @extra @Rest
        Write-Host ""
    }

    'measure-hour' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N4 : effet de txn_hour sur le flux." -ForegroundColor Cyan
        Write-Host "Rescore un modele existant, 26 scenarios. Il ne reentraine rien," -ForegroundColor DarkGray
        Write-Host "donc il ne peut pas changer ce qu'il mesure. Quelques secondes." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/measure_hour_effect.py @Rest
        Write-Host ""
    }

    'rechoose-threshold' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N4 : le seuil rechoisi sur la distribution du flux." -ForegroundColor Cyan
        Write-Host "Le seuil 0.93 a ete choisi sur l'heure du PAIEMENT. Sur le flux" -ForegroundColor DarkGray
        Write-Host "il rend 31 alertes/jour au lieu de 38 : la capacite de 60 est" -ForegroundColor DarkGray
        Write-Host "employee a moitie, et de la capacite inemployee est du rappel" -ForegroundColor DarkGray
        Write-Host "abandonne." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Ajuste une SONDE sur la premiere partie de l'entrainement :" -ForegroundColor DarkGray
        Write-Host "un seuil choisi sur des lignes que le modele a memorisees" -ForegroundColor DarkGray
        Write-Host "n'est pas un seuil. Comptez quelques minutes." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/rechoose_threshold.py @Rest
        Write-Host ""
    }

    'compare-recipes' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N4 : comparaison appariee de deux recettes." -ForegroundColor Cyan
        Write-Host "  .\fd-manager.ps1 compare-recipes --against <version>" -ForegroundColor DarkGray
        Write-Host "  (la version est le nom du repertoire sous datasets/," -ForegroundColor DarkGray
        Write-Host "   12 caracteres, jamais l'empreinte complete de 64)" -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Fraude par fraude, sur le meme jeu de test : confronter deux" -ForegroundColor DarkGray
        Write-Host "rappels laisserait le hasard du tirage noyer un petit ecart." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "  --current-threshold <valeur> lit la recette en service a un" -ForegroundColor DarkGray
        Write-Host "  seuil rechoisi. Sans lui, son manifeste porte encore le seuil" -ForegroundColor DarkGray
        Write-Host "  choisi sur l'heure du PAIEMENT, et la comparaison mesure" -ForegroundColor DarkGray
        Write-Host "  alors aussi le reglage." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "  --true-clock : le flux du producteur sert l'heure du PAIEMENT" -ForegroundColor DarkGray
        Write-Host "  (B32-L1) ; une seule comparaison, sans permutation de pendule." -ForegroundColor DarkGray
        Write-Host "  --current <version> designe la recette en service." -ForegroundColor DarkGray
        Write-Host ""
        if (-not ($Rest -join ' ' -match '--against')) {
            # The versions, and which model of the registry each one gave: the
            # business database knows both, wherever the comparison will run.
            Write-Host "Les versions, et le modele qui a score avec chacune :" -ForegroundColor Cyan
            & docker @Psql -c @'
SELECT d.version, coalesce(m.modele, '--') AS modele, d.cut_off::date AS coupure,
       d.n_train, round(d.test_recall, 4) AS rappel_test,
       round(d.test_precision, 4) AS precision_test,
       round(d.test_alerts_per_day, 1) AS alertes_jour, d.test_threshold AS seuil
  FROM fd_datasets d
  LEFT JOIN (SELECT recipe_digest, string_agg(DISTINCT model_version, ', ') AS modele
               FROM fd_scores GROUP BY recipe_digest) m USING (recipe_digest)
 ORDER BY d.cut_off;
'@
            Write-Host "  .\fd-manager.ps1 compare-recipes --current <version> --against <version> --true-clock [-Target scw]" -ForegroundColor Yellow
            Write-Host ""
            exit $LASTEXITCODE
        }
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/compare_recipes.py @Rest
        if ($LASTEXITCODE -ne 0) { throw "compare-recipes : code $LASTEXITCODE" }
        Write-Host ""
    }

    'realtime' {
        Assert-Env
        Assert-Docker
        $dagId = 'dag_ingest'
        # The four controls run in dag_watch (B32-L3): it follows the
        # ingestion both ways, or over a paused ingestion it would announce
        # an outage nobody caused.
        $watchId = 'dag_watch'

        if ($Start -and $Stop) {
            Write-Host ""
            Write-Host "-Start et -Stop ensemble : choisissez." -ForegroundColor Red
            Write-Host ""
            exit 1
        }

        if ($Stop) {
            # The watch first: paused after the ingestion, it could announce
            # the stop as an outage in between.
            Invoke-Step "mise en pause de $watchId" {
                Invoke-Compose exec -T airflow-scheduler `
                    airflow dags pause $watchId
            }
            Invoke-Step "mise en pause de $dagId" {
                Invoke-Compose exec -T airflow-scheduler `
                    airflow dags pause $dagId
            }
            Write-Host ""
            Write-Host "En pause. Les executions en cours s'achevent ; aucune" -ForegroundColor Yellow
            Write-Host "nouvelle ne demarre. Les alertes deja levees restent." -ForegroundColor DarkGray
            Write-Host "La surveillance (dag_watch) est en pause aussi." -ForegroundColor DarkGray
            Write-Host ""
            return
        }

        if ($Start) {
            # Never two schedulers active on the same database (B32-L5L).
            Assert-SingleScheduler
            # B32-L3: both channels post to Discord. Without the two webhooks
            # every alert would fail and dag_watch would turn red every five
            # minutes -- refused here rather than discovered there. The values
            # are tested for presence only, never printed.
            foreach ($name in @('FRAUDS_WEBHOOK_URL', 'OPS_WEBHOOK_URL')) {
                $filled = @(Get-Content '.env' |
                            Where-Object { $_ -match ('^' + $name + '=.+') }).Count -gt 0
                if (-not $filled) {
                    Write-Host ""
                    Write-Host "$name est vide dans .env." -ForegroundColor Red
                    Write-Host "Les canaux d'alerte sont des webhooks Discord (governance.yml," -ForegroundColor Yellow
                    Write-Host "notifications.channel et ops.channel). Renseignez les deux URL," -ForegroundColor Yellow
                    Write-Host "puis :  .\fd-manager.ps1 up" -ForegroundColor Yellow
                    Write-Host ""
                    exit 1
                }
            }
            Write-Host ""
            Write-Host "Cadence : une execution par minute, un appel since." -ForegroundColor Cyan
            Write-Host "Chaque appel recoit tout ce qui est du depuis la derniere" -ForegroundColor DarkGray
            Write-Host "transaction enregistree (B32-L1B) : environ 2 730 par jour." -ForegroundColor DarkGray
            Write-Host "Un rattrapage est decoupe en lots de realtime.max_rows_per_run." -ForegroundColor DarkGray
            Write-Host ""
            Invoke-Step "activation de $dagId" {
                Invoke-Compose exec -T airflow-scheduler `
                    airflow dags unpause $dagId
            }
            Invoke-Step "activation de $watchId" {
                Invoke-Compose exec -T airflow-scheduler `
                    airflow dags unpause $watchId
            }
            Write-Host ""
            Write-Host "Surveillance : dag_watch toutes les 5 minutes, alertes" -ForegroundColor DarkGray
            Write-Host "d'exploitation sur le canal declare (ops.channel)." -ForegroundColor DarkGray
            Write-Host "Actif. Pour arreter :  .\fd-manager.ps1 realtime -Stop" -ForegroundColor Cyan
            Write-Host ""
            return
        }

        Write-Host ""
        Write-Host "B3-N7 : etat du DAG temps reel." -ForegroundColor Cyan
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            airflow dags details $dagId
        Write-Host ""
        Write-Host "Dix dernieres executions :" -ForegroundColor Cyan
        Invoke-Compose exec -T airflow-scheduler `
            airflow dags list-runs -d $dagId --no-backfill -o table 2>&1 |
            Select-Object -First 14
        Write-Host ""
        Write-Host "Un DAG nouvellement cree est EN PAUSE : demarrez-le avec" -ForegroundColor DarkGray
        Write-Host "  .\fd-manager.ps1 realtime -Start" -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Les compteurs cote base :" -ForegroundColor Cyan
        & docker @Psql -c @'
SELECT state, count(*) AS executions,
       sum(n_read) AS lignes_lues, sum(n_rejected) AS rejetees,
       round(avg(duration_s), 2) AS duree_moyenne_s,
       max(ended_at)::timestamp(0) AS derniere
FROM   fd_pipeline_runs
WHERE  dag_id = 'dag_ingest'
GROUP  BY state
ORDER  BY state;
'@
        Write-Host ""
        Write-Host "Une execution restee en 'running' est une execution que la" -ForegroundColor DarkGray
        Write-Host "garde de B3-M1 ne compte ni en succes ni en echec : la tache" -ForegroundColor DarkGray
        Write-Host "mark_failed existe pour qu'il n'y en ait pas." -ForegroundColor DarkGray
        Write-Host ""
    }

    'check-leak' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N6 : le verdict fuit-il vers le scoring ?" -ForegroundColor Cyan
        Write-Host ""
        Write-Host "La meme charge utile scoree deux fois, une fois is_fraud=0 et" -ForegroundColor DarkGray
        Write-Host "une fois is_fraud=1, avec le modele enregistre : le MEME score" -ForegroundColor DarkGray
        Write-Host "est exige. C'est le seul critere de B3-S3 qui mesure une ABSENCE," -ForegroundColor DarkGray
        Write-Host "parce qu'une fuite ne laisse aucune trace dans les metriques :" -ForegroundColor DarkGray
        Write-Host "un modele qui lit l'etiquette score magnifiquement." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_leak.py @Rest
        Write-Host ""
    }

    'health' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N9 : les six controles du pipeline, stade (3c)." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Fraicheur, executions vides, taux de rejet, invariant de volume," -ForegroundColor DarkGray
        Write-Host "file des lots, espace disque." -ForegroundColor DarkGray
        Write-Host "dag_watch les passe toutes les 5 minutes et ne notifie QUE les changements" -ForegroundColor DarkGray
        Write-Host "d'etat : sans cela une fraicheur cassee enverrait 288 messages" -ForegroundColor DarkGray
        Write-Host "identiques par jour. Ici les six verdicts sont affiches quel" -ForegroundColor DarkGray
        Write-Host "que soit leur etat, et rien n'est envoye sans -Notify." -ForegroundColor DarkGray
        Write-Host ""
        $opsArgs = @()
        if ($Notify) { $opsArgs += '--notify' }
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/ops_check.py @opsArgs @Rest
        Write-Host ""
        Write-Host "Etat enregistre des controles :" -ForegroundColor DarkGray
        & docker @Psql -c @'
SELECT control, state, since::timestamp(0) AS depuis,
       left(detail, 60) AS detail
FROM   fd_ops_state
ORDER BY state DESC, control;
'@
        Write-Host ""
    }

    'abandoned' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N9 : les executions que personne n'a fermees." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Une execution morte entre runs.start() et close_run reste en" -ForegroundColor DarkGray
        Write-Host "'running' pour toujours. La garde de B3-M1 compte les 'success' et" -ForegroundColor DarkGray
        Write-Host "les 'failed' : une ligne en 'running' n'est dans aucun des deux," -ForegroundColor DarkGray
        Write-Host "donc ce n'est pas un echec qu'elle voit -- c'est une execution" -ForegroundColor DarkGray
        Write-Host "qui n'a silencieusement jamais eu lieu." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Le verdict est un age : une heure. Depuis B32-L2, Airflow a sa" -ForegroundColor DarkGray
        Write-Host "propre base, et dag_run n'est plus lisible d'ici. Les echecs que" -ForegroundColor DarkGray
        Write-Host "voit Airflow sont fermes sur le moment par le rappel des DAG ;" -ForegroundColor DarkGray
        Write-Host "restent les conteneurs tues, que seul l'age peut trancher." -ForegroundColor DarkGray
        Write-Host ""
        & docker @Psql -f '/work/sql/checks/abandoned_runs.sql'
        if ($LASTEXITCODE -ne 0) {
            Write-Host ""
            Write-Host "La lecture a echoue (code $LASTEXITCODE)." -ForegroundColor Red
            Write-Host ""
            exit 1
        }
        if (-not $Apply) {
            Write-Host ""
            Write-Host "Rien n'a ete modifie. Pour fermer ces executions :" -ForegroundColor Cyan
            Write-Host "  .\fd-manager.ps1 abandoned -Apply" -ForegroundColor Cyan
            Write-Host ""
            Write-Host "Fermer une ligne ne touche aucune transaction, aucune alerte" -ForegroundColor DarkGray
            Write-Host "et aucun verdict : les donnees d'une execution en echec sont" -ForegroundColor DarkGray
            Write-Host "deja en zone brute, et c'est 'replay -Batch <id>' qui les" -ForegroundColor DarkGray
            Write-Host "reprend." -ForegroundColor DarkGray
            Write-Host ""
            return
        }
        Write-Host ""
        Invoke-Step 'fermeture des executions abandonnees' {
            & docker @Psql -f '/work/sql/maintenance/030_close_abandoned_runs.sql'
        }
        Write-Host ""
        Write-Host "Relancer sans -Apply doit maintenant ne rien lister." -ForegroundColor Green
        Write-Host ""
    }

    'report' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-S4 : le rapport du matin." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Quatre sections sur DEUX axes de temps : les paiements et les" -ForegroundColor DarkGray
        Write-Host "alertes sur l'axe du paiement, les verdicts sur celui de la" -ForegroundColor DarkGray
        Write-Host "connaissance -- ils portent sur des paiements de la veille." -ForegroundColor DarkGray
        Write-Host "Les confondre rendrait le rapport faux sans lever d'erreur." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "La fenetre vient d'une DATE et jamais de l'horloge : deux" -ForegroundColor DarkGray
        Write-Host "executions sur la meme journee rendent le meme document a" -ForegroundColor DarkGray
        Write-Host "l'octet pres. Tout sous le role fd_report, sans acces a la" -ForegroundColor DarkGray
        Write-Host "zone brute." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/daily_report.py @Rest
        Write-Host ""
    }

    'verdicts' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N6 : ecriture des verdicts retenus." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Le verdict est REEL : rien n'est simule. Il est ecrit avec" -ForegroundColor DarkGray
        Write-Host "label_ts = txn_ts + delai, et ce qui le retient est que tout" -ForegroundColor DarkGray
        Write-Host "consommateur filtre sur label_ts <= coupure." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Cette tache ne partage rien avec le scoring : c'est la" -ForegroundColor DarkGray
        Write-Host "quatrieme garantie de B3-N6. --dry-run compte sans ecrire." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/write_verdicts.py @Rest
        Write-Host ""
    }

    'alerts' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N5 : les alertes et leur notification." -ForegroundColor Cyan
        Write-Host ""
        & docker @Psql -c @'
SELECT a.notified_at IS NOT NULL AS notifiee, a.channel, count(*) AS alertes,
       min(a.raised_at)::timestamp(0) AS plus_ancienne,
       max(a.attempts) AS tentatives_max
FROM   fd_frauds a
GROUP BY a.notified_at IS NOT NULL, a.channel
ORDER BY 1;
'@
        Write-Host ""
        Write-Host "Alertes en attente ayant deja echoue, et pourquoi :" -ForegroundColor DarkGray
        & docker @Psql -c @'
SELECT a.txn_id, a.attempts, left(a.last_error, 70) AS motif
FROM   fd_frauds a
WHERE  a.notified_at IS NULL AND a.attempts > 0
ORDER BY a.attempts DESC, a.raised_at
LIMIT  10;
'@
        Write-Host ""
        Write-Host "Capacite : plafond declare dans governance.yml, applique sur" -ForegroundColor DarkGray
        Write-Host "24 h glissantes. Au-dela, les alertes restent LEVEES." -ForegroundColor DarkGray
        Write-Host ""
    }

    'backfill' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Recalcul des features stockees, puis reconciliation." -ForegroundColor Cyan
        Write-Host "A lancer quand la reconciliation signale des lignes sans features :" -ForegroundColor DarkGray
        Write-Host "un lot a echappe a features.apply_batch." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "  --dry-run compte sans rien ecrire." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/backfill_features.py @Rest
        Write-Host ""
    }

    'reference' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-R10 : copie en base des mesures de B3-M5 (rappel, precision, alertes/jour)." -ForegroundColor Cyan
        Write-Host "Une seule fois, pour les recettes entrainees avant B3-R10 : depuis," -ForegroundColor DarkGray
        Write-Host "fit_model les ecrit lui-meme a cote de run.json." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "  --dry-run lit les manifestes sans rien ecrire ; --all reecrit tout." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/backfill_reference.py @Rest
        Write-Host ""
    }

    'observe' {
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N0 : observation de l'API temps reel." -ForegroundColor Cyan
        Write-Host "Environ 5 minutes. La mesure est ecrite sous runtime/observations/." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Le fichier produit ne contient AUCUNE donnee nominative :" -ForegroundColor DarkGray
        Write-Host "seules les formes sont relevees (type, longueur, decompte)." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/observe_api.py @Rest
        Write-Host ""
    }

    'lock' {
        Assert-Docker
        <#  Critique J3.3 (B32-L5O): what pip ACTUALLY resolved, image by image.
            requirements.txt pins the declared packages; requirements.lock holds
            the full resolution, transitive packages included, and is what the
            production images install (B32-L5H). Written through .NET, UTF-8
            WITHOUT a byte-order mark: Set-Content under Windows PowerShell 5.1
            would add one, and the first line would no longer read as a
            comment. tests/test_pins.py checks the lock against the pins.  #>
        Write-Host ""
        Write-Host "Releve des versions reellement resolues par pip, image par image." -ForegroundColor Cyan
        Write-Host "A relancer apres toute modification d'un requirements.txt, une fois" -ForegroundColor DarkGray
        Write-Host "l'image reconstruite : docker compose up -d --build <service>." -ForegroundColor DarkGray
        Write-Host ""
        $utf8 = New-Object System.Text.UTF8Encoding($false)
        foreach ($image in @(
                @{ dir = 'airflow';   service = 'airflow-scheduler' },
                @{ dir = 'mlflow';    service = 'mlflow' },
                @{ dir = 'dashboard'; service = 'dashboard' })) {
            $text = Invoke-Compose exec -T $image.service python3 -m pip freeze
            if ($LASTEXITCODE -ne 0) {
                Write-Host ("pip freeze a echoue dans le conteneur {0}." -f $image.service) -ForegroundColor Red
                exit 1
            }
            $head = @(
                ("# The full resolution of the {0} image: pip freeze in the image built" -f $image.dir),
                "# from requirements.txt. Written by .\fd-manager.ps1 lock: do not edit.",
                "# Critique J3.3, B32-L5O; read by the production images (B32-L5H).")
            $out = Join-Path $PWD ("{0}/requirements.lock" -f $image.dir)
            [System.IO.File]::WriteAllLines($out, [string[]]($head + $text), $utf8)
            Write-Host ("  ecrit : {0}/requirements.lock ({1} paquets)" -f $image.dir, $text.Count)
        }
        Write-Host ""
    }

    'progress' {
        Assert-Docker
        Write-Host ""
        Write-Host "Taches ayant produit un journal, par DAG, la plus recente en tete." -ForegroundColor Cyan
        Write-Host "Une tache absente n'a jamais demarre." -ForegroundColor DarkGray
        Write-Host ""
        # The script is a versioned FILE, not a string: PowerShell's argument
        # layer eats double quotes on their way to a native command, and this
        # one needs them.
        Invoke-Compose exec -T airflow-scheduler sh /opt/project/tools/progress.sh
        Write-Host ""
    }

    'timings' {
        Assert-Docker
        <#  B32-L2: per-task durations of the latest run, from AIRFLOW's
            database. That one stays on the stack's postgres whatever
            POSTGRES_HOST says, so the query goes there, as the local
            superuser. The DAG defaults to the history load; another one is
            named after the task, e.g.  timings dag_ingest  #>
        $dag = if ($Rest -and $Rest.Count -gt 0) { $Rest[0] } else { 'dag_load_history' }
        $where = if ($PgRemote) { "distante ($($env:POSTGRES_HOST):$($env:PGPORT))" } else { 'locale' }
        Write-Host ""
        Write-Host "Durees par tache, derniere execution de $dag" -ForegroundColor Cyan
        Write-Host "Base metier : $where" -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $LocalPgUser -d airflow `
            -v "dag=$dag" -f '/work/sql/ops/task_timings.sql'
        Write-Host "queued sans debut : le DAG est en pause (dag_paused = t) ou le scheduler est arrete." -ForegroundColor DarkGray
        Write-Host "running : les durees des taches en cours courent jusqu'a maintenant." -ForegroundColor DarkGray
        Write-Host ""
    }

    'latency' {
        Assert-Env
        Assert-Docker
        <#  B32-L2: round trips to the BUSINESS database, by the same route as
            every other psql of this script -- the postgres container locally
            (a Unix socket: near zero), a throw-away container over the
            network when POSTGRES_HOST names a managed database. Timed by psql
            on an open connection: TLS set-up and container start-up are not
            counted. The first answer is a warm-up and is dropped.  #>
        $where = if ($PgRemote) { "distante ($($env:POSTGRES_HOST):$($env:PGPORT), sslmode=$($env:PGSSLMODE))" } else { 'locale (socket du conteneur postgres)' }
        Write-Host ""
        Write-Host "Aller-retour vers la base metier : $where" -ForegroundColor Cyan
        Write-Host ""
        $out = & docker @Psql -X -f '/work/sql/ops/latency.sql' 2>&1
        $inv = [System.Globalization.CultureInfo]::InvariantCulture
        $ms = @($out | ForEach-Object {
            if ("$_" -match 'Time: ([0-9]+[.,][0-9]+) ms') {
                [double]::Parse(($Matches[1] -replace ',', '.'), $inv)
            }
        })
        if ($ms.Count -lt 2) {
            Write-Host "Aucune mesure lue. Sortie de psql :" -ForegroundColor Red
            $out | ForEach-Object { Write-Host "  $_" }
            exit 1
        }
        $kept = @($ms | Select-Object -Skip 1 | Sort-Object)
        $n = $kept.Count
        $median = if ($n % 2) { $kept[[int][math]::Floor($n / 2)] } else { ($kept[$n / 2 - 1] + $kept[$n / 2]) / 2 }
        $p95 = $kept[[int][math]::Ceiling(0.95 * $n) - 1]
        Write-Host ("  echauffement : {0,8:N2} ms (ecarte)" -f $ms[0])
        Write-Host ("  mesures      : {0}" -f $n)
        Write-Host ("  min          : {0,8:N2} ms" -f $kept[0])
        Write-Host ("  mediane      : {0,8:N2} ms" -f $median) -ForegroundColor Green
        Write-Host ("  p95          : {0,8:N2} ms" -f $p95)
        Write-Host ("  max          : {0,8:N2} ms" -f $kept[$n - 1])
        Write-Host ""
        Write-Host "A noter avec la mesure : l'heure, la connexion (filaire, wifi), le debit montant." -ForegroundColor DarkGray
        Write-Host ""
    }

    'capacity' {
        Assert-Env
        Assert-Docker
        <#  B32-L2B: the model of a recipe, at its threshold, scored on the 91
            days the producer replays, held to the three declared figures
            (scoring.alert_capacity_mean / _p90 / _per_day) and to the
            notifier's rolling 24 hours. It VERIFIES the threshold chosen on
            the validation slice; it never chooses one. Needs fraudTest.csv in
            .local_cache (the producer's corpus).  #>
        Write-Host ""
        Write-Host "B32-L2B : capacite des analystes, verifiee sur le flux rejoue." -ForegroundColor Cyan
        Write-Host "Le seuil vient du manifeste de la recette : cette mesure ne le choisit pas." -ForegroundColor DarkGray
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/measure_capacity.py @Rest
        Write-Host ""
    }

    'storage' {
        <#  B32-L5K. check: write, read back and compare an object in the bucket.
            push: copy into the bucket what runtime/datasets and runtime/reports
            hold and it lacks -- the copy of the cut-over, replayable. pull:
            the other way, what runtime/ lacks (B32-L5D: the instance's volume,
            read by the dashboard, which holds no key). The root
            may be given, s3://<bucket>, so the PC can try the bucket while its
            FRAUD_STORAGE_ROOT stays empty and its stream untouched. In the
            Airflow container, whose keys (AWS_ACCESS_KEY_ID,
            AWS_SECRET_ACCESS_KEY) come from .env when it started: after a
            change of .env, `up` first.  #>
        Assert-Env
        Assert-Docker
        if (-not $Rest -or $Rest.Count -lt 1 -or $Rest[0] -notin @('check', 'push', 'pull')) {
            Write-Host "Usage : .\fd-manager.ps1 storage check|push|pull [s3://<bucket>]" -ForegroundColor Yellow
            exit 1
        }
        Invoke-Step ("stockage : {0}" -f $Rest[0]) {
            Invoke-Compose exec -T airflow-scheduler python3 /opt/project/tools/storage_sync.py @Rest
        }
    }

    'publish' {
        Assert-Publishable
        <#  B32-L5H. The production images, one tag for the three: the date
            keeps the registry in reading order, the commit says what they
            hold (Get-Revision refuses uncommitted changes). Built for
            linux/amd64 -- the instance -- from the context of this directory,
            whose .dockerignore is an allow-list; the commit is also written
            as the standard OCI label. Assert-Publishable came first: nothing
            reaches the registry that the tests or ruff refuse (critique J3.2).  #>
        Assert-Docker
        Assert-Scw
        $revision = Get-Revision
        $tag = "{0}-{1}" -f (Get-Date -Format 'yyyyMMdd-HHmm'), $revision
        $registry = 'rg.fr-par.scw.cloud/aia-fraud-2'
        if ($script:ScwInContainer) {
            # The secret key goes from the CLI to docker through the pipe,
            # never on screen nor on a command line. nologin is Scaleway's
            # documented user name for its registry.
            Invoke-Step 'connexion de docker au registre' {
                & $script:Scw config get secret-key |
                    & docker login rg.fr-par.scw.cloud -u nologin --password-stdin
            }
        } else {
            Invoke-Step 'connexion de docker au registre' { & $script:Scw registry login region=fr-par }
        }
        foreach ($image in @('airflow', 'mlflow', 'dashboard')) {
            $ref = "$registry/aia-fraud-2-${image}:$tag"
            $file = "$image/Dockerfile"
            Invoke-Step "docker build $ref" {
                & docker build --platform linux/amd64 -f $file `
                    --label "org.opencontainers.image.revision=$revision" -t $ref .
            }
            <#  One retry after 10 s: on 21 December the registry timed out on
                a few-kB blob and the whole chain stopped. Layers already sent
                are not sent again, so the retry costs next to nothing.  #>
            Invoke-Step "docker push $ref" {
                & docker push $ref
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "Envoi echoue, nouvel essai dans 10 s..." -ForegroundColor Yellow
                    Start-Sleep -Seconds 10
                    & docker push $ref
                }
            }
        }
        Write-Host ""
        Write-Host "Images publiees, commit $revision. Pour l'instance (.env.prod) :" -ForegroundColor Green
        Write-Host "  FRAUD_IMAGE_TAG=$tag"
        # Read by tools/release.py, which puts it in .env.prod itself.
        $null = New-Item -ItemType Directory -Force -Path '.local_cache'
        [IO.File]::WriteAllText((Join-Path $PWD '.local_cache/last_publish.txt'), $tag)
        Write-Host ""
    }

    'env-prod' {
        <#  B32-L5D. The .env of the instance, written to .env.prod, built from
            the PC's .env without printing a single value; only names reach the
            screen. Copied to the instance by scp, never versioned (.gitignore).

            Kept from .env: what the instance shares with the PC -- the managed
            database and its owner, the pepper, the producer's key, the
            webhooks, the system's bucket keys, fd_dashboard's and fd_mlflow's
            passwords (both roles live on the managed server).
            SET: the image tag, the instance's name, the bucket root (empty on
            the PC until the cut-over), the volume, the MLflow address.
            GENERATED: LOCAL_PG_PASSWORD and AIRFLOW_DB_PASSWORD, because the
            instance's postgres is a new server and shares nothing with the
            PC's; AIRFLOW_ADMIN_PASSWORD and AIRFLOW_SECRET_KEY, new here.
            Read the admin password in the file itself when needed.

            LF line endings, no BOM: read by docker compose on Linux, where a
            CRLF would leave a \r at the end of every password.

            REFUSED IF .env.prod EXISTS: its generated passwords may already be
            in service on the instance (the roles keep the one they were
            created with).  #>
        Assert-Env
        if (-not $Rest -or $Rest.Count -ne 3 -or
            $Rest[0] -notmatch '^\d{8}-\d{4}-[0-9a-f]{7,}(-dirty)?$' -or
            $Rest[1] -notmatch '^[a-z0-9-]+(\.[a-z0-9-]+)+$' -or
            $Rest[2] -notmatch '^s3://[a-z0-9][a-z0-9.-]*[a-z0-9]$') {
            Write-Host "Usage : .\fd-manager.ps1 env-prod <etiquette> <nom de l'instance> s3://<bucket>" -ForegroundColor Yellow
            Write-Host "  ex. : .\fd-manager.ps1 env-prod 20261216-1257-1c19478 254-252-15-51.instances.scw.cloud s3://aia-fraud-2-system"
            exit 1
        }
        $target = Join-Path $PSScriptRoot '.env.prod'
        if (Test-Path $target) {
            Write-Host ".env.prod existe deja : ses mots de passe generes sont peut-etre en service sur l'instance." -ForegroundColor Red
            Write-Host "Le renommer d'abord pour en construire un nouveau." -ForegroundColor Red
            exit 1
        }
        $fixed = [ordered]@{
            FRAUD_IMAGE_TAG     = $Rest[0]
            DASHBOARD_HOST      = $Rest[1]
            FRAUD_STORAGE_ROOT  = $Rest[2]
            FRAUD_VOLUME        = '/srv/aia-fraud-2'
            MLFLOW_TRACKING_URI = 'http://mlflow:5000'
        }
        $generated = @('LOCAL_PG_PASSWORD', 'AIRFLOW_DB_PASSWORD',
                       'AIRFLOW_ADMIN_PASSWORD', 'AIRFLOW_SECRET_KEY')
        $values = [ordered]@{}
        foreach ($k in $fixed.Keys) { $values[$k] = $fixed[$k] }
        foreach ($k in $generated) { $values[$k] = New-Pepper }

        $written = @{}
        $out = New-Object System.Collections.Generic.List[string]
        foreach ($line in (Get-Content (Join-Path $PSScriptRoot '.env'))) {
            if ($line -match '^([A-Z][A-Z0-9_]*)=' -and $values.Contains($Matches[1])) {
                $out.Add(('{0}={1}' -f $Matches[1], $values[$Matches[1]]))
                $written[$Matches[1]] = $true
            }
            else { $out.Add($line) }
        }
        foreach ($k in $values.Keys) {
            if (-not $written.ContainsKey($k)) { $out.Add(('{0}={1}' -f $k, $values[$k])) }
        }
        [System.IO.File]::WriteAllText($target, (($out -join "`n") + "`n"),
            (New-Object System.Text.UTF8Encoding($false)))

        # What compose.prod.yml requires (${NAME:?}) and the PC's .env must
        # bring: named if empty, never shown.
        $required = @('POSTGRES_HOST', 'POSTGRES_PORT', 'POSTGRES_SSLROOTCERT',
                      'POSTGRES_USER', 'POSTGRES_PASSWORD', 'POSTGRES_DB',
                      'FRAUD_PEPPER', 'PRODUCER_AUTH_TOKEN', 'AWS_ACCESS_KEY_ID',
                      'AWS_SECRET_ACCESS_KEY', 'MLFLOW_DB_PASSWORD', 'DASHBOARD_PASSWORD')
        $empty = @($required | Where-Object { -not ($out -match ('^' + $_ + '=.+')) })
        Write-Host ""
        Write-Host ".env.prod ecrit (LF, sans BOM), aucune valeur affichee." -ForegroundColor Green
        Write-Host ("  fixees   : {0}" -f ($fixed.Keys -join ', '))
        Write-Host ("  generees : {0}" -f ($generated -join ', '))
        if ($empty) {
            Write-Host ("  VIDES, a renseigner avant l'envoi : {0}" -f ($empty -join ', ')) -ForegroundColor Red
            exit 1
        }
        Write-Host "  reprises du .env du PC : le reste. Ne pas versionner ; envoyer par scp." -ForegroundColor DarkGray
        Write-Host ""
    }

    'deploy' {
        <#  B32-L5L. What the instance needs beside the images, copied over SSH,
            then the images pulled. NOTHING IS STARTED: starting stays an
            explicit `up -Target scw`, guarded (decision of 16 December).

            Copied: compose.prod.yml, proxy/Caddyfile, sql/initdb/, the CA
            certificate named by POSTGRES_SSLROOTCERT, and .env.prod as .env
            (fd-manager env-prod). Not copied: secrets/dashboard_users, made on
            the instance with caddy hash-password -- only checked.

            The rights (secrets/README.md): .env 600, secrets/ 711, the
            certificate 644 -- the dashboard (uid 10001) and Airflow (uid
            50000) read it; a 700 on secrets/ cut the dashboard from the
            database on 16 December.

            .env.prod REPLACES the instance's .env: a value changed there by
            hand is lost unless .env.prod carries it too.  #>
        Assert-Env
        Assert-Ssh
        $envProd = Join-Path $PSScriptRoot '.env.prod'
        if (-not (Test-Path $envProd)) {
            Write-Host ".env.prod absent : .\fd-manager.ps1 env-prod <etiquette> <nom> s3://<bucket> d'abord." -ForegroundColor Red
            exit 1
        }
        $cert = Split-Path -Leaf $env:POSTGRES_SSLROOTCERT
        if (-not $cert -or -not (Test-Path (Join-Path $PSScriptRoot "secrets/$cert"))) {
            Write-Host "Certificat de la base introuvable dans secrets/ (POSTGRES_SSLROOTCERT)." -ForegroundColor Red
            exit 1
        }
        Invoke-Step 'instance : repertoires' {
            Invoke-Remote -Line ("mkdir -p $RemoteDir/secrets $RemoteDir/proxy $RemoteDir/sql/initdb")
        }
        $copies = @(
            @{ src = 'compose.prod.yml';             dst = "$RemoteDir/compose.prod.yml" },
            @{ src = 'proxy/Caddyfile';              dst = "$RemoteDir/proxy/Caddyfile" },
            @{ src = 'sql/initdb/010_databases.sh';  dst = "$RemoteDir/sql/initdb/010_databases.sh" },
            @{ src = "secrets/$cert";                dst = "$RemoteDir/secrets/$cert" },
            @{ src = '.env.prod';                    dst = "$RemoteDir/.env" }
        )
        foreach ($c in $copies) {
            Invoke-Step ("copie : {0}" -f $c.src) {
                & scp -q -o BatchMode=yes (Join-Path $PSScriptRoot $c.src) ($RemoteHost + ':' + $c.dst)
            }
        }
        Invoke-Step 'instance : droits' {
            Invoke-Remote -Line ("cd $RemoteDir && chmod 600 .env && chmod 711 secrets && chmod 644 secrets/$cert" +
                                 " && chmod 755 sql/initdb/010_databases.sh")
        }
        $global:LASTEXITCODE = 0
        $saved = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        $null = Invoke-Remote -Line "test -s $RemoteDir/secrets/dashboard_users" 2>&1
        $ErrorActionPreference = $saved
        if ($LASTEXITCODE -ne 0) {
            Write-Host "  secrets/dashboard_users absent sur l'instance : le proxy ne demarrera pas (secrets/README.md)." -ForegroundColor Yellow
        }
        $global:LASTEXITCODE = 0
        $saved = $Remote
        $Remote = $true
        Invoke-Step 'instance : docker compose pull' { Invoke-Compose pull --quiet }
        $Remote = $saved
        Write-Host ""
        Write-Host "Deploye, rien n'a ete demarre ni redemarre." -ForegroundColor Green
        Write-Host "Demarrer ou appliquer une nouvelle etiquette :  .\fd-manager.ps1 up -Target scw [services]" -ForegroundColor Cyan
        Write-Host ""
    }

    'release'  { Invoke-Release -Command 'release' }

    'rollback' { Invoke-Release -Command 'rollback' }

    'tunnel' {
        <#  B32-L5L. The interfaces of Airflow and MLflow, bound to 127.0.0.1 on
            the instance (compose.prod.yml), through SSH. 18081 and 18001: the
            PC's own stack holds 8081 and 8001.  #>
        Assert-Ssh
        Write-Host ""
        Write-Host "Airflow : http://localhost:18081   (admin / AIRFLOW_ADMIN_PASSWORD de .env.prod)" -ForegroundColor Cyan
        Write-Host "MLflow  : http://localhost:18001" -ForegroundColor Cyan
        Write-Host "Ctrl+C ferme le tunnel ; rien ne s'arrete sur l'instance." -ForegroundColor DarkGray
        Write-Host ""
        & ssh -N -L 18081:127.0.0.1:8081 -L 18001:127.0.0.1:8001 $RemoteHost
    }

    'snapshot' {
        <#  B32-L5H (decided 16 December). An instant picture of the instance's
            data volume (aia-fraud-2-data: Airflow's metadata, its logs, runtime/,
            the proxy's certificates), taken by the Block Storage API from the PC
            with the operator's scw profile: no key of any kind on the instance.
            `snapshot` takes one and waits until it is available; `snapshot list`
            shows the volume's snapshots. Deleting one is left to the console, on
            purpose. CRASH-CONSISTENT, like a power cut: PostgreSQL recovers from
            its WAL, so the stream need not stop. The volume is found by its name,
            exactly one, so a second volume of a similar name is refused rather
            than guessed. The final state is read back: anything but `available`
            is an error. Restoring: README, annexe D.  #>
        Assert-Scw
        $zone = 'fr-par-1'
        $volumeName = 'aia-fraud-2-data'
        $found = @(& $script:Scw block volume list name=$volumeName zone=$zone -o json |
                   ConvertFrom-Json | Where-Object { $_.name -eq $volumeName })
        if ($found.Count -ne 1) {
            Write-Host ""
            Write-Host "Volume $volumeName : $($found.Count) trouve(s) dans $zone, il en faut exactement un." -ForegroundColor Red
            Write-Host ""
            exit 1
        }
        $volumeId = $found[0].id
        $action = if ($Rest -and $Rest.Count -ge 1) { $Rest[0] } else { 'create' }
        if ($action -eq 'list') {
            # The CLI's own table is wider than a console: a short one instead,
            # then every snapshot in full. Read as JSON; a field the CLI does
            # not send shows as '-' (strict mode would throw on it).
            $raw = & $script:Scw block snapshot list volume-id=$volumeId zone=$zone order-by=created_at_desc -o json
            if ($LASTEXITCODE -ne 0) {
                Write-Host "Lecture des instantanes impossible (code $LASTEXITCODE)." -ForegroundColor Red
                exit 1
            }
            # Through a variable: Windows PowerShell 5.1 sends a JSON array down
            # the pipeline as ONE object.
            $parsed = ($raw -join "`n") | ConvertFrom-Json
            $snapshots = @($parsed | Where-Object { $_ })
            $read = {
                param($Item, [string]$Field)
                $property = $Item.PSObject.Properties[$Field]
                if ($property -and $null -ne $property.Value -and "$($property.Value)" -ne '') { $property.Value } else { '-' }
            }
            $day = {
                param($Value)
                if ("$Value" -eq '-') { '-' } else { ([datetime]$Value).ToLocalTime().ToString('yyyy-MM-dd HH:mm') }
            }
            $size = {
                param($Value)
                if ("$Value" -match '^\d+$') { '{0:N1} Go' -f ([double]$Value / 1e9) } else { "$Value" }
            }
            Write-Host ""
            if ($snapshots.Count -eq 0) {
                Write-Host "Aucun instantane du volume $volumeName." -ForegroundColor Yellow
                Write-Host ""
                exit 0
            }
            Write-Host "$($snapshots.Count) instantane(s) du volume $volumeName ($zone), heure du PC :" -ForegroundColor Cyan
            Write-Host ""
            $row = '  {0,-34} {1,-16} {2,9}  {3,-10} {4}'
            Write-Host ($row -f 'NOM', 'CREE LE', 'TAILLE', 'ETAT', 'ID')
            foreach ($s in $snapshots) {
                Write-Host ($row -f (& $read $s 'name'), (& $day (& $read $s 'created_at')),
                                    (& $size (& $read $s 'size')), (& $read $s 'status'), (& $read $s 'id'))
            }
            Write-Host ""
            Write-Host "Detail :" -ForegroundColor Cyan
            foreach ($s in $snapshots) {
                $parent = & $read $s 'parent_volume'
                $volume = if ("$parent" -eq '-') { '-' } else { '{0} ({1})' -f (& $read $parent 'name'), (& $read $parent 'id') }
                $tags = @(& $read $s 'tags') -join ', '
                Write-Host ""
                Write-Host "  $(& $read $s 'name')" -ForegroundColor Green
                Write-Host "    id          : $(& $read $s 'id')"
                Write-Host "    etat        : $(& $read $s 'status')"
                Write-Host "    taille      : $(& $size (& $read $s 'size'))"
                Write-Host "    classe      : $(& $read $s 'class')"
                Write-Host "    cree le     : $(& $day (& $read $s 'created_at'))"
                Write-Host "    modifie le  : $(& $day (& $read $s 'updated_at'))"
                Write-Host "    volume      : $volume"
                Write-Host "    projet      : $(& $read $s 'project_id')"
                Write-Host "    zone        : $(& $read $s 'zone')"
                Write-Host "    etiquettes  : $tags"
            }
            Write-Host ""
            exit 0
        }
        if ($action -ne 'create') {
            Write-Host "Usage : .\fd-manager.ps1 snapshot [list]" -ForegroundColor Yellow
            exit 1
        }
        $name = '{0}-{1}' -f $volumeName, (Get-Date -Format 'yyyyMMdd-HHmm')
        Write-Host ""
        Write-Host "Instantane $name du volume $volumeId ($zone)..." -ForegroundColor Cyan
        $created = & $script:Scw block snapshot create volume-id=$volumeId name=$name zone=$zone -o json | ConvertFrom-Json
        if ($LASTEXITCODE -ne 0 -or -not $created.id) {
            Write-Host "Echec de la creation de l'instantane." -ForegroundColor Red
            exit 1
        }
        & $script:Scw block snapshot wait $created.id zone=$zone | Out-Null
        & $script:Scw block snapshot get $created.id zone=$zone
        # The wait can fail or time out: the state itself is the test.
        $state = ''
        $final = & $script:Scw block snapshot get $created.id zone=$zone -o json | ConvertFrom-Json
        if ($LASTEXITCODE -eq 0 -and $final) { $state = "$($final.status)" }
        Write-Host ""
        if ($state -ne 'available') {
            $shown = if ($state) { $state } else { 'illisible' }
            Write-Host "Instantane $name non confirme : etat $shown, attendu available." -ForegroundColor Red
            Write-Host "Verifier :  .\fd-manager.ps1 snapshot list" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        Write-Host "Instantane pret. Facture au Go stocke : le supprimer dans la console quand il ne sert plus." -ForegroundColor Green
        Write-Host ""
    }

    'terraform' {
        <#  B32-L5G. Terraform in a container, the pinned official image, on
            infra/ mounted: the Windows binary is blocked by Smart App Control
            (16 December), as pandas was for the producer's tests. The
            credentials are the operator's scw profile (decision of 16
            December), its file mounted read-only; the state stays in infra/,
            out of the repository (.gitignore). -it: apply asks for "yes".  #>
        Assert-Docker
        $config = if ($env:SCW_CONFIG_PATH) { $env:SCW_CONFIG_PATH } else { Join-Path $env:USERPROFILE '.config\scw\config.yaml' }
        if (-not (Test-Path $config)) {
            Write-Host "Profil scw introuvable ($config) : scaleway-cli init d'abord." -ForegroundColor Red
            exit 1
        }
        if (-not $Rest -or $Rest.Count -lt 1) {
            Write-Host "Usage : .\fd-manager.ps1 terraform init|plan|apply|output" -ForegroundColor Yellow
            exit 1
        }
        $infra = Join-Path $PSScriptRoot 'infra'
        & docker run --rm -it -v "${infra}:/infra" -w /infra `
            -v "${config}:/root/.config/scw/config.yaml:ro" -e SCW_PROFILE `
            $TerraformImage @Rest
        exit $LASTEXITCODE
    }

    'mlflow-migrate' {
        <#  B32-L5I and B32-L5F, run on the day of the cut-over (L5M), MLflow of
            the PC stopped or idle (no dag_train running).
            1. The artifacts: /mlruns/artifacts -> s3://<bucket>/mlflow-artifacts,
               by tools/mlflow_artifacts_push.py in the MLflow container (boto3,
               the keys of .env). Replayable.
            2. The registry: pg_dump of the stack's mlflow database into the
               managed one (sql/roles/mlflow_managed.sql, played by init), in a
               throw-away container on the stack's network, so neither the dump
               nor a password crosses PowerShell -- whose pipeline re-encodes
               text, and whose argument layer eats double quotes. Refused if
               the managed registry already has tables: a second copy would
               duplicate every row, and the first one is the record.
            The runs record their artifacts as mlflow-artifacts:/..., relative
            to --artifacts-destination: moving the destination rewrites no row.  #>
        Assert-Env
        Assert-Docker
        if (-not $PgRemote) {
            Write-Host "La base metier est locale : pas de serveur gere ou copier le registre." -ForegroundColor Yellow
            exit 1
        }
        if (-not $Rest -or $Rest.Count -lt 1 -or $Rest[0] -notmatch '^s3://[a-z0-9][a-z0-9.-]*[a-z0-9]$') {
            Write-Host "Usage : .\fd-manager.ps1 mlflow-migrate s3://<bucket>" -ForegroundColor Yellow
            exit 1
        }
        $bucket = $Rest[0]

        Invoke-Step 'artefacts MLflow vers le bucket' {
            Invoke-Compose exec -T mlflow python /opt/tools/mlflow_artifacts_push.py $bucket
        }

        # The managed registry, as fd_mlflow: empty, or refused.
        $env:PGUSER     = 'fd_mlflow'
        $env:PGDATABASE = 'mlflow'
        $env:PGPASSWORD = $env:MLFLOW_DB_PASSWORD
        $probe = & docker @remoteRun -e PGUSER -e PGDATABASE postgres:16 `
                     psql -tA -c 'SELECT to_regclass(''public.experiments'') IS NOT NULL'
        $env:PGPASSWORD = $env:POSTGRES_PASSWORD
        Remove-Item Env:PGUSER, Env:PGDATABASE
        if ($LASTEXITCODE -ne 0) {
            Write-Host "Le registre gere ne repond pas a fd_mlflow : .\fd-manager.ps1 init d'abord ?" -ForegroundColor Red
            exit 1
        }
        if ("$probe".Trim() -eq 't') {
            Write-Host "Le registre gere contient deja des tables : la copie est faite, ou un serveur MLflow" -ForegroundColor Red
            Write-Host "y a ecrit. Une seconde copie dupliquerait chaque ligne : rien n'est fait." -ForegroundColor Red
            exit 1
        }

        # Values reach the container by name (-e name), never on a command line.
        $env:FD_SRC = "postgresql://${LocalPgUser}:$($env:LOCAL_PG_PASSWORD)@postgres:5432/mlflow?sslmode=disable"
        $env:FD_DST_PASSWORD = $env:MLFLOW_DB_PASSWORD
        Invoke-Step 'registre MLflow vers la base geree (pg_dump | psql)' {
            Invoke-Compose run --rm --no-deps --entrypoint bash `
                -e FD_SRC -e FD_DST_PASSWORD -e PGHOST -e PGPORT -e PGSSLMODE -e PGSSLROOTCERT `
                -v "$($PWD.Path)/secrets:/opt/project/secrets:ro" `
                postgres -c 'set -o pipefail; pg_dump --no-owner --no-privileges $FD_SRC | PGUSER=fd_mlflow PGDATABASE=mlflow PGPASSWORD=$FD_DST_PASSWORD psql -v ON_ERROR_STOP=1 -q'
        }
        Remove-Item Env:FD_SRC, Env:FD_DST_PASSWORD
        Write-Host ""
        Write-Host "Copie faite. Sur l'instance, le serveur MLflow lit :" -ForegroundColor Green
        Write-Host "  MLFLOW_BACKEND_STORE_URI  le registre gere (fd_mlflow, base mlflow)"
        Write-Host ("  MLFLOW_ARTIFACT_ROOT      {0}/mlflow-artifacts" -f $bucket)
        Write-Host ""
    }

    'batches' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Lots presents dans la zone brute :" -ForegroundColor Cyan
        Write-Host "execs = nombre d'executions qui portent ce lot (chargement + rejeux)." -ForegroundColor DarkGray
        Write-Host ""
        & docker @Psql -f '/work/sql/checks/raw_batches.sql'
        Write-Host ""
        Write-Host "Rejouer :  .\fd-manager.ps1 replay -Batch <batch_id>" -ForegroundColor Cyan
        Write-Host ""
    }

    'purge' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        if ($Apply) {
            Write-Host "B3-S5 / B3-Q3 : la purge. Des lignes vont etre SUPPRIMEES." -ForegroundColor Yellow
        } else {
            Write-Host "B3-S5 / B3-Q2 : la purge a blanc. Rien n'est supprime." -ForegroundColor Cyan
        }
        Write-Host ""
        Write-Host "B3-S5 est le seul processus qui DETRUIT : ailleurs une erreur se" -ForegroundColor DarkGray
        Write-Host "repare par un rejeu, ici elle est definitive. Ce mode compte ce" -ForegroundColor DarkGray
        Write-Host "qui partirait, nomme les lots refuses faute d'empreinte relevee," -ForegroundColor DarkGray
        Write-Host "et signale le depassement de la part declaree." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "A 90 jours de conservation, la purge ne supprimerait rien avant" -ForegroundColor DarkGray
        Write-Host "fevrier 2027 : --before fixe une autre borne pour l'essayer." -ForegroundColor DarkGray
        Write-Host "  .\fd-manager.ps1 purge -Before 2026-11-01 [-Verify]" -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "Pour supprimer reellement : -Apply (et -Force si la part" -ForegroundColor DarkGray
        Write-Host "declaree est depassee). Rien d'autre ne supprime." -ForegroundColor DarkGray
        Write-Host ""
        $purgeArgs = @()
        if ($Before) { $purgeArgs += '--before'; $purgeArgs += $Before }
        if ($Verify) { $purgeArgs += '--verify' }
        if ($Force)  { $purgeArgs += '--force' }
        # Two runners, not one with a flag: a destructive command one
        # letter away from a harmless one gets typed by mistake.
        $purgeTool = if ($Apply) { 'purge_run.py' } else { 'purge_plan.py' }
        Invoke-Compose exec -T airflow-scheduler `
            python3 "/opt/project/tools/$purgeTool" @purgeArgs @Rest
        if ($LASTEXITCODE -ne 0) { throw "purge : code $LASTEXITCODE" }
        Write-Host ""
    }

    'digests' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-S5 / B3-Q1 : l'empreinte des lots de la zone brute." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "La purge refuse un lot dont l'empreinte n'a pas ete relevee : on ne" -ForegroundColor DarkGray
        Write-Host "detruit pas la preuve avant de l'avoir prise. Les ecritures actuelles" -ForegroundColor DarkGray
        Write-Host "la relevent d'elles-memes ; ceci releve celle des lots anterieurs." -ForegroundColor DarkGray
        Write-Host ""
        $digestArgs = @()
        if ($Apply) { $digestArgs += '--apply' }
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/digest_batches.py @digestArgs
        if ($LASTEXITCODE -ne 0) { throw "digests : code $LASTEXITCODE" }
        Write-Host ""
    }

    'psql' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Session psql. Quelques commandes :" -ForegroundColor Cyan
        Write-Host "  \dt              les tables"
        Write-Host "  \d fd_transactions  le schema d'une table"
        Write-Host "  \q               quitter"
        Write-Host ""
        # -it rather than -T: an interactive session needs a terminal.
        & docker @PsqlTty @PgArgs
    }

    'init' {
        Assert-Env; Assert-Docker
        foreach ($f in Get-ChildItem 'sql/ddl/*.sql' | Sort-Object Name) {
            $name = $f.Name          # captured: $_ does not exist in the block
            Invoke-Step "DDL $name" {
                & docker @Psql -f "/work/sql/ddl/$name"
            }
        }
        Invoke-Step 'fonction fd_client_features' {
            & docker @Psql -f '/work/sql/functions/fd_client_features.sql'
        }
        # The recorded paths follow the directories they name (B3-S6/B3-R13).
        # Idempotent: a path already under runtime/ matches nothing.
        Invoke-Step 'chemins enregistres sous runtime/' {
            & docker @Psql -f '/work/sql/maintenance/050_move_runtime_paths.sql'
        }
        # Relative to their root since B32-L5K: one row names the file on a disk
        # and in the bucket. Idempotent: a relative path matches nothing.
        Invoke-Step 'chemins enregistres relatifs a leur racine' {
            & docker @Psql -f '/work/sql/maintenance/060_relative_storage_paths.sql'
        }
        # The progress of the stream batches received before fd_stream_batches
        # existed (B32-L4B), read from the tables. Replayable and monotonic;
        # run with dag_ingest PAUSED, between the old code and the new one.
        Invoke-Step 'avancement des lots du flux' {
            & docker @Psql -f '/work/sql/maintenance/070_backfill_stream_batches.sql'
        }
        # The MLflow registry's database on the managed server (B32-L5F), when
        # the business database is remote. Empty until the cut-over: the
        # PC's MLflow keeps its registry on the stack's server.
        if ($PgRemote) {
            Invoke-Step 'base mlflow et role fd_mlflow sur le serveur gere' {
                & docker @Psql -v "mlflow_password=$($env:MLFLOW_DB_PASSWORD)" -f '/work/sql/roles/mlflow_managed.sql'
            }
        }
        # The dashboard's password lives in .env, never in sql/ddl (B3-S6/B3-R0).
        # Without it fd_dashboard exists but cannot log in -- said, not hidden.
        if ($env:DASHBOARD_PASSWORD) {
            if ($env:DASHBOARD_PASSWORD -notmatch '^[0-9a-f]{64}$') {
                Write-Host "DASHBOARD_PASSWORD n'a pas la forme attendue (64 caracteres hexadecimaux)." -ForegroundColor Red
                Write-Host "Videz la ligne dans .env puis relancez :  .\fd-manager.ps1 setup" -ForegroundColor Yellow
                exit 1
            }
            Invoke-Step 'mot de passe de fd_dashboard' {
                & docker @Psql -v "dashboard_password=$($env:DASHBOARD_PASSWORD)" -f '/work/sql/roles/dashboard_password.sql'
            }
        }
        else {
            Write-Host "--- fd_dashboard : pas de DASHBOARD_PASSWORD dans .env, le role ne peut pas se connecter" -ForegroundColor Yellow
            Write-Host "    Le generer :  .\fd-manager.ps1 setup   puis   .\fd-manager.ps1 init" -ForegroundColor Yellow
        }
        Write-Host "`nDDL applique. Le relancer ne doit produire aucune erreur.`n" -ForegroundColor Green
    }

    'load' {
        Assert-Env; Assert-Docker
        $null = Enable-Dag 'dag_load_history'
        Invoke-Step 'declenchement de B3-S1' {
            Invoke-Compose exec -T airflow-scheduler airflow dags trigger dag_load_history
        }
        Write-Host ""
        Write-Host "Suivre :  .\fd-manager.ps1 progress   Durees, une fois termine :  .\fd-manager.ps1 timings" -ForegroundColor Cyan
        Write-Host ""
    }

    'dashboard' {
        Assert-Env; Assert-Docker
        if ($Stop) {
            Invoke-Step 'arret du tableau de bord' { Invoke-Compose stop dashboard }
            return
        }
        # Without its password the service would start and every page would say
        # so. Saying it here, before building, costs nothing.
        if (-not $env:DASHBOARD_PASSWORD) {
            Write-Host ""
            Write-Host "DASHBOARD_PASSWORD est vide dans .env : fd_dashboard ne peut pas se connecter." -ForegroundColor Red
            Write-Host "  .\fd-manager.ps1 setup   puis   .\fd-manager.ps1 init" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        $env:BUILDKIT_PROGRESS = 'plain'
        # --force-recreate: always a new process. The code is mounted, but
        # Python keeps a module it has imported, and Streamlit re-reads the
        # PAGES on every run while fraud/ stays as it was when the container
        # started -- outside the app's directory, and no file event crosses a
        # Docker mount on Windows anyway. Without it, `up` leaves an unchanged
        # container running: a new page then calls a function the old module
        # does not have (AttributeError: rejects_view, 2026-11-17).
        Invoke-Step 'docker compose up --build --force-recreate dashboard' {
            Invoke-Compose up -d --build --force-recreate dashboard
        }
        Write-Host ""
        Write-Host "Tableau de bord : http://localhost:8501" -ForegroundColor Cyan
        Write-Host "  connecte en fd_dashboard : lecture de fd_reports, fd_frauds, fd_transactions et quelques autres, rien de plus"
        Write-Host "  journaux :  .\fd-manager.ps1 logs -Service dashboard"
        Write-Host ""
    }

    'forget' {
        Assert-Env; Assert-Docker
        if (-not $Batch) {
            Write-Host ""
            Write-Host "Indiquez le lot a oublier :" -ForegroundColor Red
            Write-Host "  .\fd-manager.ps1 forget -Batch <uuid> [-Apply]" -ForegroundColor Yellow
            Write-Host "Les lots :  .\fd-manager.ps1 batches" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        # Validated where it was typed, like replay: a malformed identifier
        # must not reach the container.
        if ($Batch -notmatch '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$') {
            Write-Host ""
            Write-Host "Ce n'est pas un identifiant de lot : $Batch" -ForegroundColor Red
            Write-Host ""
            exit 1
        }
        Write-Host ""
        if ($Apply) {
            # A different script, not a flag of the same one: the dry run has
            # no way to delete at all (tools/forget_plan.py).
            # -Force does not confirm the deletion (-Apply does): it lifts the
            # caution of a succeeded run, and only that.
            if ($Force) {
                Invoke-Compose exec -T airflow-scheduler python3 /opt/project/tools/forget_run.py $Batch --force --even-if-successful
            } else {
                Invoke-Compose exec -T airflow-scheduler python3 /opt/project/tools/forget_run.py $Batch --force
            }
            $code = $LASTEXITCODE
            Write-Host ""
            if ($code -eq 0) {
                Write-Host "Lot oublie, et journalise dans fd_purges." -ForegroundColor Green
            } elseif ($code -eq 2) {
                Write-Host "Refuse : rien n'a ete supprime." -ForegroundColor Yellow
                Write-Host "Si le refus est une precaution, -Force la leve ; un refus de donnee, non." -ForegroundColor DarkGray
            } else {
                Write-Host "Echec (code $code)." -ForegroundColor Red
            }
            Write-Host ""
            exit $code
        }
        Write-Host "Mode a blanc : rien ne sera supprime." -ForegroundColor Cyan
        Write-Host ""
        Invoke-Compose exec -T airflow-scheduler python3 /opt/project/tools/forget_plan.py $Batch
        $code = $LASTEXITCODE
        Write-Host ""
        if ($code -eq 1) { exit 1 }
    }

    'set-aside' {
        <#  B32-L4B. The queue is typed oldest first and stops at the first
            failure; a batch that fails at every run holds all the others, and
            the backlog control goes red. This sets it aside, with a reason,
            under the owner -- the pipeline never does it by itself -- and tells
            the operations channel. Nothing is deleted. Without -Apply the batch
            is shown and nothing changes (tools/set_aside_batch.py).  #>
        Assert-Env; Assert-Docker
        if (-not $Batch) {
            Write-Host ""
            Write-Host "Indiquez le lot a ecarter :" -ForegroundColor Red
            Write-Host "  .\fd-manager.ps1 set-aside -Batch <uuid> -Reason '<motif>' [-Apply]" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        # Validated where it was typed, like forget: a malformed identifier
        # must not reach the container.
        if ($Batch -notmatch '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$') {
            Write-Host ""
            Write-Host "Ce n'est pas un identifiant de lot : $Batch" -ForegroundColor Red
            Write-Host ""
            exit 1
        }
        # One argument, --reason=<motif>: a reason starting with a dash stays
        # a value, and spaces travel intact (Invoke-Compose quotes it for the
        # instance's shell).
        $toolArgs = @('exec', '-T', 'airflow-scheduler', 'python3',
                      '/opt/project/tools/set_aside_batch.py', $Batch,
                      "--reason=$Reason")
        if ($Apply) { $toolArgs += '--apply' }
        Write-Host ""
        Invoke-Compose @toolArgs
        $code = $LASTEXITCODE
        Write-Host ""
        if ($code -eq 2) {
            Write-Host "Refuse : rien n'a ete ecarte." -ForegroundColor Yellow
        } elseif ($code -ne 0) {
            Write-Host "Echec (code $code)." -ForegroundColor Red
        }
        exit $code
    }

    'replay' {
        Assert-Env; Assert-Docker
        if (-not $Batch) {
            Write-Host ""
            Write-Host "Indiquez le lot a rejouer :" -ForegroundColor Red
            Write-Host "  .\fd-manager.ps1 replay -Batch <uuid>" -ForegroundColor Yellow
            Write-Host "Les lots disponibles :  .\fd-manager.ps1 batches" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        # The identifier is validated here rather than inside the container: a
        # malformed value must fail where it was typed, and it is about to be
        # interpolated into a shell string.
        if ($Batch -notmatch '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$') {
            Write-Host ""
            Write-Host "Ce n'est pas un identifiant de lot : $Batch" -ForegroundColor Red
            Write-Host "Attendu : un UUID. Les lots :  .\fd-manager.ps1 batches" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }

        # No double quote crosses PowerShell. Its argument-passing layer eats
        # the double quotes of any string handed to a native command, and docker
        # is one -- so a JSON built here, or even a bash script holding quotes,
        # arrives mangled and Airflow refuses it. Escaping is not reliable
        # across versions either; the sound answer is to keep quotes out of the
        # strings PowerShell passes at all.
        #
        # The JSON is therefore written to a file, byte for byte, and bash reads
        # it back by UNQUOTED command substitution. Two properties make that
        # work, and both were verified rather than assumed:
        #   - bash does not apply quote removal to the result of an expansion,
        #     so the double quotes from the file survive;
        #   - the JSON holds NO SPACE, so it stays a single word. With a space
        #     after the colon it would split into three arguments.
        #
        # batch_id is the only key the DAG reads. A key it ignores would read as
        # a setting that does something.
        $confPath = Write-ConfFile 'replay-conf.json' @('batch_id') @($Batch)
        $script = 'airflow dags trigger dag_load_history --conf $(cat ' +
                  $confPath + ')'

        $null = Enable-Dag 'dag_load_history'
        Invoke-Step "rejeu du lot $Batch" {
            Invoke-Compose exec -T airflow-scheduler bash -c $script
        }
    }

    'tasklog' {
        Assert-Docker
        Write-Host ""
        # A script FILE, which also states the log's AGE. A stale log shown as
        # current is worse than no log: it cost a round of debugging at 02:00,
        # when an 80-minute-old failure read exactly like a fresh one.
        $global:LASTEXITCODE = 0
        Invoke-Compose exec -T airflow-scheduler `
            sh /opt/project/tools/tasklog.sh $TaskId
        if ($LASTEXITCODE -eq 2) {
            Write-Host ""
            Write-Host "La tache n'a peut-etre jamais demarre : une tache en amont" -ForegroundColor Yellow
            Write-Host "a echoue, et Airflow n'execute pas la suite." -ForegroundColor Yellow
            Write-Host "Voir l'ordre des taches :  .\fd-manager.ps1 progress" -ForegroundColor Cyan
        }
        Write-Host ""
    }

    'dag-test' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Execution de la tache '$TaskId' en direct." -ForegroundColor Cyan
        Write-Host "<< airflow tasks test >> execute la tache sans passer par"
        Write-Host "l'ordonnanceur ni par les fichiers de journal : la trace"
        Write-Host "complete arrive ici, a l'ecran."
        Write-Host ""
        $when = (Get-Date -Format 'yyyy-MM-dd')
        Invoke-Compose exec -T airflow-scheduler `
            airflow tasks test dag_load_history $TaskId $when
        if ($LASTEXITCODE -ne 0) {
            Write-Host ""
            Write-Host "La tache a echoue -- la cause est dans la trace ci-dessus." -ForegroundColor Yellow
            Write-Host ""
        }
    }

    'typology' {
        Assert-Env
        Assert-Docker
        # Run inside the container: the measurement needs psycopg and the
        # database, and the container already has both.
        Invoke-Step 'mesure des magasins' {
            Invoke-Compose exec -T airflow-scheduler `
                python /opt/project/tools/measure_stores.py --print
        }
        Write-Host ""
        Write-Host "Pour ecrire TYPOLOGY.md, lancez depuis votre venv :" -ForegroundColor Cyan
        Write-Host "  python tools/measure_stores.py"
        Write-Host ""
    }

    'test'         { Invoke-Step 'pytest' { & python -m pytest -q } }
    'lint'         { Invoke-Step 'ruff'   { & python -m ruff check . } }
    'traceability' { Invoke-Step 'tracabilite' { & python tools/build_traceability.py } }

    'accept' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Criteres d'acceptation. Tous doivent lire OK." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "=== B3-S1 : chargement historique (B3-L0 a B3-L8)"
        & docker @Psql -f '/work/sql/checks/s1_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S2 : jeu d'entrainement (B3-M0 a B3-M4)"
        & docker @Psql -f '/work/sql/checks/s2_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S2 : artefacts et chaine de tracabilite (B3-M5 a B3-M8)"
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s2.py /opt/project/runtime/datasets

        Write-Host ""
        Write-Host "=== B3-S3 : ingestion temps reel (B3-N1 a B3-N9)"
        & docker @Psql -f '/work/sql/checks/s3_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S4 : rapport du matin (B3-P1 a B3-P5)"
        & docker @Psql -f '/work/sql/checks/s4_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S4 : documents, empreintes et decomptes recalcules"
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s4.py

        Write-Host ""
        Write-Host "=== B3-S3 : fichiers et declarations (B3-N8)"
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s3.py

        Write-Host ""
        Write-Host "=== B3-S5 : purge et retention (B3-Q1 a B3-Q6)"
        & docker @Psql -f '/work/sql/checks/s5_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S5 : declaration, DAG et fichiers des jeux"
        Invoke-Compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s5.py

        Write-Host ""
        Write-Host "=== B3-S6 : le role fd_dashboard, lu dans le catalogue (B3-R0 a B3-R5)"
        & docker @Psql -f '/work/sql/checks/s6_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S6 : le conteneur du tableau de bord, tel qu'il tourne"
        # On the host, not in the scheduler: there is no Docker inside a container.
        & python tools/check_s6.py

        Write-Host ""
        Write-Host "=== Les fichiers Parquet sur le disque"
        if (Test-Path 'runtime/datasets') {
            Get-ChildItem -Path 'runtime/datasets' -Recurse -Filter '*.parquet' |
                ForEach-Object {
                    Write-Host ("  {0,12:N0} octets  {1}" -f $_.Length,
                                $_.FullName.Substring($PWD.Path.Length + 1))
                }
            if (-not (Get-ChildItem -Path 'runtime/datasets' -Recurse -Filter '*.parquet')) {
                Write-Host "  aucun fichier Parquet : B3-S2 n'a pas encore construit de jeu"
            }
        }
        else {
            Write-Host "  le dossier runtime/datasets/ n'existe pas encore"
        }
        Write-Host ""
    }

    'check' {
        Assert-Env; Assert-Docker
        Invoke-Step 'criteres d''acceptation de B3-S1' {
            & docker @Psql -f '/work/sql/checks/s1_acceptance.sql'
        }
        Invoke-Step 'criteres d''acceptation de B3-S2' {
            & docker @Psql -f '/work/sql/checks/s2_acceptance.sql'
        }
        Invoke-Step 'artefacts et chaine de B3-S2' {
            Invoke-Compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s2.py /opt/project/runtime/datasets
        }
        Invoke-Step 'criteres d''acceptation de B3-S3' {
            & docker @Psql -f '/work/sql/checks/s3_acceptance.sql'
        }
        Invoke-Step 'fichiers et declarations de B3-S3' {
            Invoke-Compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s3.py
        }
        Invoke-Step 'criteres d''acceptation de B3-S4' {
            & docker @Psql -f '/work/sql/checks/s4_acceptance.sql'
        }
        Invoke-Step 'documents et decomptes de B3-S4' {
            Invoke-Compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s4.py
        }
        Invoke-Step 'criteres d''acceptation de B3-S5' {
            & docker @Psql -f '/work/sql/checks/s5_acceptance.sql'
        }
        Invoke-Step 'declaration, DAG et fichiers de B3-S5' {
            Invoke-Compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s5.py
        }
        Invoke-Step 'criteres d''acceptation de B3-S6' {
            & docker @Psql -f '/work/sql/checks/s6_acceptance.sql'
        }
        Invoke-Step 'conteneur du tableau de bord (B3-S6)' {
            & python tools/check_s6.py
        }
        Invoke-Step 'absence de fuite du verdict' {
            Invoke-Compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_leak.py
        }
        Invoke-Step 'tracabilite (les deux sens)' {
            & python tools/build_traceability.py --check
        }
        Invoke-Step 'tests unitaires' { & python -m pytest -q }
        Invoke-Step 'concordance des deux modes (doit etre vide)' {
            & docker @Psql -f '/work/sql/checks/reconcile_features.sql'
        }
        Invoke-Step 'fermeture des compteurs (doit etre vide)' {
            & docker @Psql -f '/work/sql/checks/counters_close.sql'
        }
        Invoke-Step 'matins sans rapport (doit etre vide)' {
            & docker @Psql -f '/work/sql/checks/s4_absence.sql'
        }
        Invoke-Step 'volumetrie mesuree' {
            & docker @Psql -f '/work/sql/checks/volumetry.sql'
        }
        Write-Host "`nTous les criteres passent.`n" -ForegroundColor Green
    }
}
