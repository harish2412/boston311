<#
.SYNOPSIS
    Creates the GCS bucket and BigQuery datasets for Boston 311. Safe to re-run.

.DESCRIPTION
    Names come from common/config.py (which reads .env), so this script never
    hardcodes a project, bucket or dataset. Existing resources are left as is.

    Resources created (all free while empty):
      - APIs: bigquery, storage
      - GCS bucket (uniform access, public access prevention)
      - BigQuery datasets: raw, serving, monitoring

.PARAMETER Python
    Python interpreter that has the common/ requirements installed.

.PARAMETER WhatIf
    Print what would be created without changing anything.

.EXAMPLE
    .\infra\setup_gcp.ps1
    .\infra\setup_gcp.ps1 -WhatIf
#>
[CmdletBinding()]
param(
    [string]$Python = (Join-Path $PSScriptRoot "..\.venv\Scripts\python.exe"),
    [switch]$WhatIf
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")

function Invoke-Native {
    param([string]$Exe, [string[]]$Arguments)
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Exe $($Arguments -join ' ') failed with exit code $LASTEXITCODE" }
}

function Test-Native {
    param([string]$Exe, [string[]]$Arguments)
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "SilentlyContinue"
    & $Exe @Arguments *> $null
    $ok = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $prev
    return $ok
}

if (-not (Test-Path $Python)) { $Python = "python" }

# ---- Resolve names from common/config.py -----------------------------------
Push-Location $RepoRoot
try {
    $json = & $Python -m common.config
    if ($LASTEXITCODE -ne 0) { throw "Could not load settings from common/config.py" }
} finally {
    Pop-Location
}
$cfg = ($json -join "`n") | ConvertFrom-Json

$project    = $cfg.project_id
$bqLocation = $cfg.bq_location
$bucket     = $cfg.storage.bucket
$gcsLoc     = $cfg.storage.location
$datasets   = @($cfg.datasets.raw, $cfg.datasets.serving, $cfg.datasets.monitoring)

Write-Host "Project:      $project"
Write-Host "Bucket:       gs://$bucket ($gcsLoc)"
Write-Host "BQ location:  $bqLocation"
Write-Host "Datasets:     $($datasets -join ', ')"

if ($WhatIf) {
    Write-Host "WhatIf: no changes made."
    return
}

# ---- APIs ------------------------------------------------------------------
Write-Host "Enabling APIs (no-op if already enabled)..."
Invoke-Native gcloud @("services", "enable", "bigquery.googleapis.com", "storage.googleapis.com", "--project=$project")

# ---- GCS bucket ------------------------------------------------------------
if (Test-Native gcloud @("storage", "buckets", "describe", "gs://$bucket", "--project=$project")) {
    Write-Host "Bucket gs://$bucket already exists."
} else {
    Write-Host "Creating bucket gs://$bucket ..."
    Invoke-Native gcloud @(
        "storage", "buckets", "create", "gs://$bucket",
        "--project=$project",
        "--location=$gcsLoc",
        "--uniform-bucket-level-access",
        "--public-access-prevention"
    )
}

# ---- BigQuery datasets -----------------------------------------------------
foreach ($ds in $datasets) {
    if (Test-Native bq @("--project_id=$project", "show", "--format=none", "${project}:${ds}")) {
        Write-Host "Dataset $ds already exists."
    } else {
        Write-Host "Creating dataset $ds ..."
        Invoke-Native bq @("--project_id=$project", "--location=$bqLocation", "mk", "--dataset", "${project}:${ds}")
    }
}

Write-Host "Done."
