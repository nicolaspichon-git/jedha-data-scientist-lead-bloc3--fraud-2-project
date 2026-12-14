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
                 'digests',
                 'purge',
                 'replay', 'forget', 'dashboard',
                 'tasklog', 'dag-test', 'accept', 'test', 'lint', 'traceability',
                 'typology',
                 'check')]
    [string]$Task = 'help',

    [string]$Batch,

    [ValidateSet('postgres', 'airflow-init', 'airflow-scheduler',
                 'airflow-webserver', 'mlflow',
                 'dashboard')]
    [string]$Service,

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

    # Only used by 'observe', to forward --calls / --burst to the script.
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
    # change it.
    [switch]$Apply,

    # Used by 'purge'. -Before moves the retention boundary for every
    # store at once: a tool of demonstration and of trial, since at 90
    # days nothing would be deleted before February 2027. -Force is the
    # explicit confirmation the guard asks for beyond the declared share.
    [string]$Before,
    [switch]$Verify,
    [switch]$Force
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
# a managed database) and is NOT a superuser. $LocalPgUser is the superuser of
# the stack's own postgres, which holds the airflow and mlflow databases.
$PgUser = if ($env:POSTGRES_USER) { $env:POSTGRES_USER } else { 'fd_owner' }
$LocalPgUser = if ($env:LOCAL_PG_USER) { $env:LOCAL_PG_USER } else { 'postgres' }
$PgDb   = if ($env:POSTGRES_DB)   { $env:POSTGRES_DB }   else { 'fraud-2' }
$PgArgs = @('-U', $PgUser, '-d', $PgDb)

# WHERE psql RUNS FOLLOWS WHERE THE DATABASE IS (B32-L2). Locally, inside the
# postgres container of the stack. With POSTGRES_HOST naming another host -- a
# managed database -- in a throw-away postgres:16 container that reaches it
# over the network: the stack's own postgres no longer holds the business
# data. The PG* variables are libpq's, read by psql itself; they are set in
# this process only and passed by name (-e NAME), so no value is written on a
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

function Enable-Dag {
    <#  A DAG is PAUSED when Airflow first sees it (dags_are_paused_at_creation,
        on by default), and after every `reset` it is seen for the first time
        again. A run triggered on a paused DAG is created all the same, in state
        queued, and never starts: no error anywhere, the run just waits. On
        2026-12-08 both history loads (local and Scaleway) sat queued that way.

        RETURNS WHETHER THE DAG WAS PAUSED, because unpausing is not neutral for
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
    $out = @(& docker compose exec -T airflow-scheduler airflow dags unpause $DagId 2>&1 |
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
    <#  B32-L2: the two service databases are created AT FIRST BOOT, by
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

        Shared by replay and train so the two cannot drift. NO double quote may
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

switch ($Task) {

    'help' {
        Write-Host "`nTaches disponibles`n" -ForegroundColor Yellow
        @(
            @{ n = 'setup';        d = 'cree .env et y inscrit un FRAUD_PEPPER (a lancer en premier)' }
            @{ n = 'pepper';       d = 'affiche un FRAUD_PEPPER sans toucher a .env' }
            @{ n = 'up';           d = 'demarre postgres, airflow, mlflow, streamlit' }
            @{ n = 'down';         d = 'arrete tout' }
            @{ n = 'reset';        d = 'DETRUIT les volumes et repart de zero' }
            @{ n = 'status';       d = 'etat des trois services, et journaux de ceux qui ont quitte' }
            @{ n = 'logs';         d = 'journaux : .\fd-manager.ps1 logs -Service airflow-scheduler [-Follow]' }
            @{ n = 'psql';         d = 'session psql interactive sur la base' }
            @{ n = 'airflow-user'; d = 'liste les comptes Airflow et remet admin / admin' }
            @{ n = 'init';         d = 'applique le DDL et la fonction (rejouable)' }
            @{ n = 'load';         d = 'declenche B3-S1 (chargement historique)' }
            @{ n = 'train';        d = 'declenche B3-S2 : .\fd-manager.ps1 train [-CutOff 2020-06-21T03:59:46Z] [-Drop none]' }
            @{ n = 'cleanup';      d = 'supprime roles et tables de l''ancien nommage (sans prefixe)' }
            @{ n = 'progress';     d = 'ou en sont les executions, tache par tache' }
            @{ n = 'timings';      d = 'duree de chaque tache de la derniere execution (dag_load_history par defaut)' }
            @{ n = 'latency';      d = 'aller-retour vers la base metier, locale ou distante' }
            @{ n = 'capacity';     d = 'verifie la capacite des analystes sur les 91 jours rejoues [-- --version v]' }
            @{ n = 'observe';      d = 'observe et mesure l''API [R4], rapporte sous runtime/observations/' }
            @{ n = 'ingest';       d = 'declenche un cycle temps reel : .\fd-manager.ps1 ingest [-Corrupt]' }
            @{ n = 'alerts';       d = 'etat des alertes et de leur notification' }
            @{ n = 'health';       d = 'les quatre controles du pipeline (-Notify pour envoyer)' }
            @{ n = 'abandoned';    d = 'liste lesexecutions restees en cours (-Apply pour les fermer)' }
            @{ n = 'report';       d = 'produit le rapport du matin (--date 2026-11-16)' }
            @{ n = 'verdicts';     d = 'ecrit les verdicts retenus, hors de tout scoring' }
            @{ n = 'check-leak';   d = 'exige le meme score avec is_fraud=0 et is_fraud=1' }
            @{ n = 'realtime';     d = 'etat du DAG a la minute : .\fd-manager.ps1 realtime [-Start|-Stop]' }
            @{ n = 'backfill';     d = 'recalcule les features stockees et reconcilie les deux modes' }
            @{ n = 'reference';    d = 'copie en base les mesures B3-M5 des run.json anterieurs a B3-R10 (-- --dry-run)' }
            @{ n = 'measure-hour'; d = 'ce que txn_hour fait au modele sur le flux' }
            @{ n = 'rechoose-threshold'; d = 'rechoisit le seuil sur la distribution du flux' }
            @{ n = 'compare-recipes';    d = 'compare deux recettes : --against <version>' }
            @{ n = 'lock';         d = 'releve les versions resolues dans airflow/requirements.lock' }
            @{ n = 'mlflow-reset'; d = 'recree le volume MLflow (detruit son historique)' }
            @{ n = 'batches';      d = 'liste les lots de la zone brute et leur execution' }
            @{ n = 'digests';      d = 'lots sans empreinte (-Apply pour la relever)' }
            @{ n = 'purge';        d = 'purge a blanc (-Before ; -Apply pour supprimer)' }
            @{ n = 'replay';       d = 'rejoue un lot : .\fd-manager.ps1 replay -Batch <uuid>' }
            @{ n = 'forget';       d = 'oublie un lot rate : forget -Batch <uuid> [-Apply]' }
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
            Copy-Item '.env.example' '.env'
            Write-Host "  .env cree depuis .env.example" -ForegroundColor Green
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

        # THE DASHBOARD'S PASSWORD (B3-S6/B3-R0). Generated like the pepper, and for
        # the same reason it is never versioned. The line is ADDED when absent:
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

        # THE TWO SERVICE DATABASE PASSWORDS (B32-L2). Same treatment as the
        # dashboard's, and for the same reason: a versioned file is not a place
        # for a secret. The line is ADDED when absent -- every .env made before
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
            & docker compose up -d --build --remove-orphans
        }
        Write-Host ""
        & docker compose ps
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
            & docker compose down --remove-orphans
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
            & docker compose down -v --remove-orphans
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
        & docker compose ps -a
        Write-Host ""
        # "ps -q" returns an identifier only for a RUNNING container, so empty
        # output means the service has exited. Safer than --filter
        # status=running, whose support varies.
        # airflow-init is absent from this list: it migrates the schema and
        # then exits. Seeing it as "Exited (0)" is the expected behaviour.
        $expected = @('postgres', 'airflow-scheduler', 'airflow-webserver', 'mlflow', 'dashboard')
        $up = 0
        foreach ($svc in $expected) {
            $id = @(& docker compose ps -q $svc) -join ''
            if ($id) {
                $up++
            }
            else {
                Write-Host "  $svc ne tourne pas. Ses dernieres lignes :" -ForegroundColor Red
                & docker compose logs --tail 15 $svc
                Write-Host ""
            }
        }
        if ($up -eq $expected.Count) {
            Write-Host "Les $($expected.Count) services tournent." -ForegroundColor Green
            Write-Host "(airflow-init apparait << Exited (0) >> : travail fini.)" -ForegroundColor DarkGray
            Write-Host ""
        }
    }

    'logs' {
        Assert-Docker
        $tail = if ($Service) { 200 } else { 60 }
        if ($Follow) {
            Write-Host "Suivi en continu. Ctrl+C pour sortir." -ForegroundColor DarkGray
            if ($Service) { & docker compose logs --tail $tail --follow $Service }
            else          { & docker compose logs --tail $tail --follow }
        }
        else {
            if ($Service) { & docker compose logs --tail $tail $Service }
            else          { & docker compose logs --tail $tail }
        }
    }

    'airflow-user' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "Utilisateurs connus d'Airflow :" -ForegroundColor Cyan
        & docker compose exec -T airflow-scheduler airflow users list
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
            & docker compose exec -T airflow-scheduler bash -c $cmd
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

            # Validated here only for shape. WHICH names are acceptable is the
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
                & docker compose exec -T airflow-scheduler bash -c $script
            }
        }
        else {
            Invoke-Step $label {
                & docker compose exec -T airflow-scheduler `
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
            & docker compose rm -sf mlflow
        }
        # The volume is NOT guessed from the folder name: docker names it
        # <project>_mlruns, and the project comes from the name: key of the
        # compose file (aia-fraud-2 since 2026-12-07), which is neither folder.
        #
        # IT IS LOOKED UP BY ITS COMPOSE LABELS, project AND volume, and no
        # longer by a '*mlruns*' pattern: on a machine that also runs
        # aia-ml4fd, or that still holds the volumes of this stack's former
        # name, the pattern matched THEIR mlruns too and deleted them.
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
        # THE REGISTRY IS IN POSTGRESQL SINCE B32-L2, not in the volume: dropping
        # the volume alone would leave experiments pointing at artifacts that no
        # longer exist. The database is dropped and recreated empty, owned by
        # fd_mlflow and closed to everyone else, as at first boot. Each -c runs
        # on its own: CREATE DATABASE refuses to run inside a transaction.
        # ALWAYS THE LOCAL SERVER, even when the business database is remote:
        # the mlflow database lives beside airflow's, in the stack's postgres.
        Invoke-Step 'base mlflow recreee vide' {
            & docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U $LocalPgUser -d postgres `
                -c 'DROP DATABASE IF EXISTS mlflow WITH (FORCE)' `
                -c 'CREATE DATABASE mlflow OWNER fd_mlflow' `
                -c 'REVOKE CONNECT ON DATABASE mlflow FROM PUBLIC'
        }
        Invoke-Step 'redemarrage' {
            & docker compose up -d --build mlflow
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
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
        Write-Host "Fraude par fraude, sur les memes 205 positifs : confronter" -ForegroundColor DarkGray
        Write-Host "deux rappels laisserait +/-0.048 de bruit sur l'ecart, de quoi" -ForegroundColor DarkGray
        Write-Host "rendre un gain de neuf fraudes indecidable." -ForegroundColor DarkGray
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
            Write-Host "Indiquez la recette candidate :" -ForegroundColor Red
            Write-Host "  .\fd-manager.ps1 compare-recipes --against <version>" -ForegroundColor Yellow
            Write-Host "Les versions presentes sont les dossiers de datasets/fraud_scoring/." -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/compare_recipes.py @Rest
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
                & docker compose exec -T airflow-scheduler `
                    airflow dags pause $watchId
            }
            Invoke-Step "mise en pause de $dagId" {
                & docker compose exec -T airflow-scheduler `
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
                & docker compose exec -T airflow-scheduler `
                    airflow dags unpause $dagId
            }
            Invoke-Step "activation de $watchId" {
                & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
            airflow dags details $dagId
        Write-Host ""
        Write-Host "Dix dernieres executions :" -ForegroundColor Cyan
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_leak.py @Rest
        Write-Host ""
    }

    'health' {
        Assert-Env
        Assert-Docker
        Write-Host ""
        Write-Host "B3-N9 : les quatre controles du pipeline, stade (3c)." -ForegroundColor Cyan
        Write-Host ""
        Write-Host "Fraicheur, executions vides, taux de rejet, invariant de volume." -ForegroundColor DarkGray
        Write-Host "Le DAG les passe chaque minute et ne notifie QUE les changements" -ForegroundColor DarkGray
        Write-Host "d'etat : sans cela une fraicheur cassee enverrait 1 440 messages" -ForegroundColor DarkGray
        Write-Host "identiques par jour. Ici les quatre verdicts sont affiches quel" -ForegroundColor DarkGray
        Write-Host "que soit leur etat, et rien n'est envoye sans -Notify." -ForegroundColor DarkGray
        Write-Host ""
        $opsArgs = @()
        if ($Notify) { $opsArgs += '--notify' }
        & docker compose exec -T airflow-scheduler `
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
        Write-Host "connaissance -- ils portent sur des paiements d'il y a 30 jours." -ForegroundColor DarkGray
        Write-Host "Les confondre rendrait le rapport faux sans lever d'erreur." -ForegroundColor DarkGray
        Write-Host ""
        Write-Host "La fenetre vient d'une DATE et jamais de l'horloge : deux" -ForegroundColor DarkGray
        Write-Host "executions sur la meme journee rendent le meme document a" -ForegroundColor DarkGray
        Write-Host "l'octet pres. Tout sous le role fd_report, sans acces a la" -ForegroundColor DarkGray
        Write-Host "zone brute." -ForegroundColor DarkGray
        Write-Host ""
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/observe_api.py @Rest
        Write-Host ""
    }

    'lock' {
        Assert-Docker
        Write-Host ""
        Write-Host "Releve des versions reellement resolues par pip." -ForegroundColor Cyan
        Write-Host "airflow/requirements.txt porte des PLANCHERS ; ce verrou dit" -ForegroundColor DarkGray
        Write-Host "ce qui a tourne. C'est lui qui fait la reproductibilite (B3-M8)." -ForegroundColor DarkGray
        Write-Host ""
        $out = Join-Path $PWD 'airflow/requirements.lock'
        $text = & docker compose exec -T airflow-scheduler python3 -m pip freeze
        if ($LASTEXITCODE -ne 0) {
            Write-Host "pip freeze a echoue dans le conteneur." -ForegroundColor Red
            exit 1
        }
        [System.IO.File]::WriteAllLines(
            $out, $text, (New-Object System.Text.UTF8Encoding($false)))
        Write-Host ("  ecrit : airflow/requirements.lock ({0} lignes)" -f $text.Count)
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
        & docker compose exec -T airflow-scheduler sh /opt/project/tools/progress.sh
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
        & docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U $LocalPgUser -d airflow `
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
        <#  B32-L2B: the model of a recipe, at ITS threshold, scored on the 91
            days the producer replays, held to the three declared figures
            (scoring.alert_capacity_mean / _p90 / _per_day) and to the
            notifier's rolling 24 hours. It VERIFIES the threshold chosen on
            the validation slice; it never chooses one. Needs fraudTest.csv in
            .local_cache (the producer's corpus).  #>
        Write-Host ""
        Write-Host "B32-L2B : capacite des analystes, verifiee sur le flux rejoue." -ForegroundColor Cyan
        Write-Host "Le seuil vient du manifeste de la recette : cette mesure ne le choisit pas." -ForegroundColor DarkGray
        Write-Host ""
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/measure_capacity.py @Rest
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
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
            & docker compose exec -T airflow-scheduler airflow dags trigger dag_load_history
        }
        Write-Host ""
        Write-Host "Suivre :  .\fd-manager.ps1 progress   Durees, une fois termine :  .\fd-manager.ps1 timings" -ForegroundColor Cyan
        Write-Host ""
    }

    'dashboard' {
        Assert-Env; Assert-Docker
        if ($Stop) {
            Invoke-Step 'arret du tableau de bord' { & docker compose stop dashboard }
            return
        }
        # WITHOUT ITS PASSWORD the service would start and every page would say
        # so. Saying it here, before building, costs nothing.
        if (-not $env:DASHBOARD_PASSWORD) {
            Write-Host ""
            Write-Host "DASHBOARD_PASSWORD est vide dans .env : fd_dashboard ne peut pas se connecter." -ForegroundColor Red
            Write-Host "  .\fd-manager.ps1 setup   puis   .\fd-manager.ps1 init" -ForegroundColor Yellow
            Write-Host ""
            exit 1
        }
        $env:BUILDKIT_PROGRESS = 'plain'
        # --force-recreate: ALWAYS a new process. The code is mounted, but
        # Python keeps a module it has imported, and Streamlit re-reads the
        # PAGES on every run while fraud/ stays as it was when the container
        # started -- outside the app's directory, and no file event crosses a
        # Docker mount on Windows anyway. Without it, `up` leaves an unchanged
        # container running: a new page then calls a function the old module
        # does not have (AttributeError: rejects_view, 2026-11-17).
        Invoke-Step 'docker compose up --build --force-recreate dashboard' {
            & docker compose up -d --build --force-recreate dashboard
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
            # A DIFFERENT SCRIPT, not a flag of the same one: the dry run has
            # no way to delete at all (tools/forget_plan.py).
            # -Force does not confirm the deletion (-Apply does): it lifts the
            # caution of a succeeded run, and only that.
            if ($Force) {
                & docker compose exec -T airflow-scheduler python3 /opt/project/tools/forget_run.py $Batch --force --even-if-successful
            } else {
                & docker compose exec -T airflow-scheduler python3 /opt/project/tools/forget_run.py $Batch --force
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
        & docker compose exec -T airflow-scheduler python3 /opt/project/tools/forget_plan.py $Batch
        $code = $LASTEXITCODE
        Write-Host ""
        if ($code -eq 1) { exit 1 }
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

        # NO double quote crosses PowerShell. Its argument-passing layer eats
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
            & docker compose exec -T airflow-scheduler bash -c $script
        }
    }

    'tasklog' {
        Assert-Docker
        Write-Host ""
        # A script FILE, which also states the log's AGE. A stale log shown as
        # current is worse than no log: it cost a round of debugging at 02:00,
        # when an 80-minute-old failure read exactly like a fresh one.
        $global:LASTEXITCODE = 0
        & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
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
            & docker compose exec -T airflow-scheduler `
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
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s2.py /opt/project/runtime/datasets

        Write-Host ""
        Write-Host "=== B3-S3 : ingestion temps reel (B3-N1 a B3-N9)"
        & docker @Psql -f '/work/sql/checks/s3_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S4 : rapport du matin (B3-P1 a B3-P5)"
        & docker @Psql -f '/work/sql/checks/s4_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S4 : documents, empreintes et decomptes recalcules"
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s4.py

        Write-Host ""
        Write-Host "=== B3-S3 : fichiers et declarations (B3-N8)"
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s3.py

        Write-Host ""
        Write-Host "=== B3-S5 : purge et retention (B3-Q1 a B3-Q6)"
        & docker @Psql -f '/work/sql/checks/s5_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S5 : declaration, DAG et fichiers des jeux"
        & docker compose exec -T airflow-scheduler `
            python3 /opt/project/tools/check_s5.py

        Write-Host ""
        Write-Host "=== B3-S6 : le role fd_dashboard, lu dans le catalogue (B3-R0 a B3-R5)"
        & docker @Psql -f '/work/sql/checks/s6_acceptance.sql'

        Write-Host ""
        Write-Host "=== B3-S6 : le conteneur du tableau de bord, tel qu'il tourne"
        # On the HOST, not in the scheduler: there is no Docker inside a container.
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
            & docker compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s2.py /opt/project/runtime/datasets
        }
        Invoke-Step 'criteres d''acceptation de B3-S3' {
            & docker @Psql -f '/work/sql/checks/s3_acceptance.sql'
        }
        Invoke-Step 'fichiers et declarations de B3-S3' {
            & docker compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s3.py
        }
        Invoke-Step 'criteres d''acceptation de B3-S4' {
            & docker @Psql -f '/work/sql/checks/s4_acceptance.sql'
        }
        Invoke-Step 'documents et decomptes de B3-S4' {
            & docker compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s4.py
        }
        Invoke-Step 'criteres d''acceptation de B3-S5' {
            & docker @Psql -f '/work/sql/checks/s5_acceptance.sql'
        }
        Invoke-Step 'declaration, DAG et fichiers de B3-S5' {
            & docker compose exec -T airflow-scheduler `
                python3 /opt/project/tools/check_s5.py
        }
        Invoke-Step 'criteres d''acceptation de B3-S6' {
            & docker @Psql -f '/work/sql/checks/s6_acceptance.sql'
        }
        Invoke-Step 'conteneur du tableau de bord (B3-S6)' {
            & python tools/check_s6.py
        }
        Invoke-Step 'absence de fuite du verdict' {
            & docker compose exec -T airflow-scheduler `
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
