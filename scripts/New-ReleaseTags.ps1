#Requires -Version 7.0
<#
.SYNOPSIS
    Creates and pushes annotated Git tags for all 7 ServiceBroker.NET publishing workflows in dependency order.

.DESCRIPTION
    Creates annotated Git tags using a single SemVer 2.0 -Version and a single -Message reused across
    all 7 publishing workflows, grouped into 3 dependency tiers:

      Tier 1:
        - client/v<Version>   (.github/workflows/publish-nuget.yml)
        - service/v<Version>  (.github/workflows/publish-service-docker.yml)

      Tier 2:
        - sagas/v<Version>    (.github/workflows/publish-sagas-nuget.yml)
        - outbox/v<Version>   (.github/workflows/publish-outbox-nuget.yml)
        - aspire/v<Version>   (.github/workflows/publish-aspire-nuget.yml)

      Tier 3:
        - efcore/v<Version>   (.github/workflows/publish-efcore-nuget.yml)
        - testing/v<Version>  (.github/workflows/publish-testing-nuget.yml)

    Each tag is pushed individually via `git push <Remote> refs/tags/<tag>` (never `git push --tags`)
    to prevent accidentally triggering workflows for unrelated local tags.

.PARAMETER Version
    SemVer 2.0 version without a leading 'v' (for example: '6.0.0' or '6.0.0-preview.1').

.PARAMETER Message
    Annotated tag message reused verbatim for all 7 tags.

.PARAMETER Remote
    Git remote to push tags to. Defaults to 'origin'.

.PARAMETER Commit
    Commit-ish to tag. Defaults to 'HEAD'.

.PARAMETER WaitForWorkflows
    After pushing each tier, poll GitHub Actions (`gh run list` / `gh run watch --exit-status`)
    until every workflow in that tier completes successfully before moving to the next tier.

.PARAMETER TierDelaySeconds
    Optional delay in seconds between tiers when -WaitForWorkflows is not specified (0..3600).

.PARAMETER NoPush
    Create all 7 annotated tags locally in dependency order without pushing them to the remote,
    and print the ordered push commands afterward.

.PARAMETER SyncReferencesAfterRelease
    After all 3 release workflow tiers succeed, invoke ./scripts/Update-ReleaseReferences.ps1 to
    update pinned Helm, Aspire sample, and SECURITY.md references to -Version and verify the
    Aspire sample Release build. Requires -WaitForWorkflows and cannot be combined with -NoPush.

.PARAMETER SkipCleanCheck
    Skip the clean-working-tree and remote-commit-reachability pre-flight checks.

.EXAMPLE
    pwsh ./scripts/New-ReleaseTags.ps1 -Version 6.0.0 -Message "Release v6.0.0" -WhatIf

    Previews all 7 tags and push commands without creating or pushing any tags.

.EXAMPLE
    pwsh ./scripts/New-ReleaseTags.ps1 -Version 6.0.0 -Message "Release v6.0.0" -WaitForWorkflows

    Creates and pushes tags tier by tier, waiting for each tier's GitHub Actions runs to succeed
    before pushing the next tier.

.EXAMPLE
    pwsh ./scripts/New-ReleaseTags.ps1 -Version 6.1.0 -Message "Release v6.1.0" -WaitForWorkflows -SyncReferencesAfterRelease

    Creates and pushes tags tier by tier, waits for all workflows to succeed, then updates pinned
    Helm, Aspire sample, and SECURITY.md references and builds the Aspire sample.

.EXAMPLE
    pwsh ./scripts/New-ReleaseTags.ps1 -Version 6.0.0-preview.1 -Message "Preview release 6.0.0-preview.1" -NoPush

    Creates all 7 annotated tags locally without pushing them to origin.
#>
[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$')]
    [string]$Version,

    [Parameter(Mandatory)]
    [ValidateNotNullOrEmpty()]
    [string]$Message,

    [string]$Remote = 'origin',

    [string]$Commit = 'HEAD',

    [switch]$WaitForWorkflows,

    [ValidateRange(0, 3600)]
    [int]$TierDelaySeconds = 0,

    [switch]$NoPush,

    [switch]$SyncReferencesAfterRelease,

    [switch]$SkipCleanCheck
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

if ([string]::IsNullOrWhiteSpace($Message)) {
    throw 'Parameter -Message must not be empty or whitespace.'
}

$tiers = @(
    @{
        Number = 1
        Label  = 'Tier 1 (Core Client & Broker Service)'
        Items  = @(
            [pscustomobject]@{ Tier = 1; Tag = "client/v$Version";  Workflow = 'publish-nuget.yml' }
            [pscustomobject]@{ Tier = 1; Tag = "service/v$Version"; Workflow = 'publish-service-docker.yml' }
        )
    }
    @{
        Number = 2
        Label  = 'Tier 2 (Sagas, Outbox Abstractions & Aspire Hosting)'
        Items  = @(
            [pscustomobject]@{ Tier = 2; Tag = "sagas/v$Version";  Workflow = 'publish-sagas-nuget.yml' }
            [pscustomobject]@{ Tier = 2; Tag = "outbox/v$Version"; Workflow = 'publish-outbox-nuget.yml' }
            [pscustomobject]@{ Tier = 2; Tag = "aspire/v$Version"; Workflow = 'publish-aspire-nuget.yml' }
        )
    }
    @{
        Number = 3
        Label  = 'Tier 3 (EntityFrameworkCore & Testing Harness)'
        Items  = @(
            [pscustomobject]@{ Tier = 3; Tag = "efcore/v$Version";  Workflow = 'publish-efcore-nuget.yml' }
            [pscustomobject]@{ Tier = 3; Tag = "testing/v$Version"; Workflow = 'publish-testing-nuget.yml' }
        )
    }
)

$allItems = @($tiers | ForEach-Object { $_.Items })

# --- Pre-flight checks ---

if ($null -eq (Get-Command git -ErrorAction SilentlyContinue)) {
    throw "Required CLI 'git' was not found on PATH."
}

$isWorkTree = (& git rev-parse --is-inside-work-tree 2>$null)
if ($LASTEXITCODE -ne 0 -or $isWorkTree -ne 'true') {
    throw 'Current directory is not inside a Git working tree.'
}

$resolvedSha = (& git rev-parse --verify "$Commit^{commit}" 2>$null)
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($resolvedSha)) {
    throw "Could not resolve commit '$Commit'."
}
$resolvedSha = $resolvedSha.Trim()
$shortSha = $resolvedSha.Substring(0, 12)

if (-not $SkipCleanCheck) {
    $dirty = @(& git status --porcelain)
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to check Git working tree status.'
    }
    if ($dirty.Count -gt 0) {
        throw "Working tree has uncommitted changes ($($dirty.Count) entries). Commit or stash them first, or pass -SkipCleanCheck to bypass."
    }
}

if ($SyncReferencesAfterRelease -and ($NoPush -or -not $WaitForWorkflows)) {
    throw 'Parameter -SyncReferencesAfterRelease requires -WaitForWorkflows and cannot be combined with -NoPush so NuGet and GHCR artifacts are published before syncing and verifying references.'
}

if (-not $NoPush) {
    $null = & git remote get-url $Remote 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "Git remote '$Remote' does not exist."
    }

    if (-not $SkipCleanCheck) {
        $remoteBranches = @(& git branch -r --contains $resolvedSha 2>$null | ForEach-Object { $_.Trim() } | Where-Object { $_ -like "$Remote/*" -and $_ -notlike "$Remote/HEAD *" })
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to check remote branch reachability for commit $shortSha."
        }
        if ($remoteBranches.Count -eq 0) {
            throw "Commit $shortSha is not reachable from any '$Remote/*' branch. Push your branch to '$Remote' first (e.g. 'git push $Remote main'), or pass -SkipCleanCheck to bypass."
        }
    }

    if ($WaitForWorkflows -and -not $WhatIfPreference) {
        if ($null -eq (Get-Command gh -ErrorAction SilentlyContinue)) {
            throw "Parameter -WaitForWorkflows requires GitHub CLI ('gh') on PATH."
        }
        $null = & gh auth status 2>$null
        if ($LASTEXITCODE -ne 0) {
            throw "GitHub CLI ('gh') is not authenticated. Run 'gh auth login' before using -WaitForWorkflows."
        }
    }
}

# Ensure none of the 7 tags already exist locally
$existingLocal = [System.Collections.Generic.List[string]]::new()
foreach ($item in $allItems) {
    $null = & git rev-parse -q --verify "refs/tags/$($item.Tag)" 2>$null
    if ($LASTEXITCODE -eq 0) {
        $existingLocal.Add($item.Tag)
    }
}
if ($existingLocal.Count -gt 0) {
    throw "The following tag(s) already exist locally: $($existingLocal -join ', '). Remove or choose a new -Version."
}

# Ensure none of the 7 tags already exist on the remote
if (-not $NoPush) {
    $tagRefs = @($allItems | ForEach-Object { "refs/tags/$($_.Tag)" })
    $remoteTagLines = @(& git ls-remote --tags $Remote @tagRefs 2>$null)
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to query existing tags on remote '$Remote'."
    }
    if ($remoteTagLines.Count -gt 0) {
        $existingRemote = @(
            $remoteTagLines |
                ForEach-Object { ($_ -split '\s+')[1] } |
                ForEach-Object { $_ -replace '^refs/tags/', '' -replace '\^\{\}$', '' } |
                Sort-Object -Unique
        )
        throw "The following tag(s) already exist on remote '$Remote': $($existingRemote -join ', '). Choose a new -Version."
    }
}

if ($Version -notmatch '-' -and -not $SyncReferencesAfterRelease) {
    $chartYamlPath = Join-Path $PSScriptRoot '..\deploy\helm\servicebroker\Chart.yaml'
    if (Test-Path -LiteralPath $chartYamlPath -PathType Leaf) {
        $chartContent = [System.IO.File]::ReadAllText($chartYamlPath)
        $appVersionMatch = [System.Text.RegularExpressions.Regex]::Match($chartContent, '(?m)^appVersion:\s*"([^"]+)"$')
        if ($appVersionMatch.Success -and $appVersionMatch.Groups[1].Value -ne $Version) {
            Write-Host "Note: deploy/helm/servicebroker/Chart.yaml appVersion is '$($appVersionMatch.Groups[1].Value)', not '$Version'." -ForegroundColor Yellow
            Write-Host "      You can run './scripts/Update-ReleaseReferences.ps1 -Version $Version' before committing, or pass -SyncReferencesAfterRelease with -WaitForWorkflows." -ForegroundColor Yellow
        }
    }
}

# --- Banner ---

$mode = if ($NoPush) {
    'Local only (-NoPush)'
} elseif ($WaitForWorkflows) {
    "Create, push to '$Remote', and wait for workflows per tier"
} else {
    "Create and push to '$Remote'"
}

Write-Host ''
Write-Host 'ServiceBroker.NET Release Tagging Plan' -ForegroundColor Cyan
Write-Host "  Version : $Version"
Write-Host "  Message : $Message"
Write-Host "  Commit  : $resolvedSha ($shortSha)"
Write-Host "  Remote  : $Remote"
Write-Host "  Mode    : $mode"
if ($SyncReferencesAfterRelease) {
    Write-Host '  SyncRefs: Enabled (post-Tier-3)'
}
Write-Host ''

# --- Helper: wait for GitHub Actions run ---

function Wait-ForTagWorkflow {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Tag,
        [Parameter(Mandatory)][string]$Workflow,
        [Parameter(Mandatory)][string]$ExpectedSha
    )

    Write-Host "  Waiting for '$Workflow' run on tag '$Tag'..." -ForegroundColor Yellow
    $timeoutSeconds = 60
    $pollIntervalSeconds = 3
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds($timeoutSeconds)
    $runId = $null

    while ([DateTimeOffset]::UtcNow -lt $deadline) {
        $json = (& gh run list --workflow $Workflow --event push --limit 10 --json databaseId,headBranch,headSha 2>$null)
        if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($json)) {
            $runs = @($json | ConvertFrom-Json)
            $match = $runs | Where-Object { $_.headBranch -eq $Tag -and $_.headSha -eq $ExpectedSha } | Select-Object -First 1
            if ($null -ne $match) {
                $runId = [string]$match.databaseId
                break
            }
        }
        Start-Sleep -Seconds $pollIntervalSeconds
    }

    if ([string]::IsNullOrWhiteSpace($runId)) {
        throw "Timed out after ${timeoutSeconds}s waiting for workflow '$Workflow' to appear for tag '$Tag' ($($ExpectedSha.Substring(0, 12)))."
    }

    Write-Host "  Watching run #$runId ($Workflow for $Tag)..." -ForegroundColor Yellow
    & gh run watch $runId --exit-status
    if ($LASTEXITCODE -ne 0) {
        throw "Workflow '$Workflow' (run #$runId) failed for tag '$Tag'. Aborting remaining tiers."
    }

    Write-Host "  Workflow '$Workflow' (run #$runId) succeeded for '$Tag'." -ForegroundColor Green
}

# --- Execute tiers in dependency order ---

$results = [System.Collections.Generic.List[pscustomobject]]::new()

for ($tierIndex = 0; $tierIndex -lt $tiers.Count; $tierIndex++) {
    $tier = $tiers[$tierIndex]
    $isLastTier = ($tierIndex -eq ($tiers.Count - 1))

    Write-Host "=== $($tier.Label) ===" -ForegroundColor Cyan

    foreach ($item in $tier.Items) {
        $created = $false
        $pushed = $false

        if ($PSCmdlet.ShouldProcess($item.Tag, "Create annotated git tag on $shortSha with message '$Message'")) {
            & git tag -a $item.Tag -m $Message $resolvedSha
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to create annotated tag '$($item.Tag)'."
            }
            $created = $true
            Write-Host "  Created tag: $($item.Tag) -> $shortSha" -ForegroundColor Green
        }

        if (-not $NoPush) {
            if ($PSCmdlet.ShouldProcess("$Remote/$($item.Tag)", "Push tag to $Remote")) {
                & git push $Remote "refs/tags/$($item.Tag)"
                if ($LASTEXITCODE -ne 0) {
                    throw "Failed to push tag '$($item.Tag)' to remote '$Remote'."
                }
                $pushed = $true
                Write-Host "  Pushed tag : $($item.Tag) -> $Remote" -ForegroundColor Green
            }
        }

        $status = if ($WhatIfPreference) {
            'Previewed (-WhatIf)'
        } elseif ($NoPush) {
            if ($created) { 'Created (local only)' } else { 'Skipped' }
        } elseif ($pushed) {
            'Created & pushed'
        } elseif ($created) {
            'Created (push skipped)'
        } else {
            'Skipped'
        }

        $results.Add([pscustomobject]@{
            Tier     = $item.Tier
            Tag      = $item.Tag
            Workflow = $item.Workflow
            Status   = $status
        })
    }

    if (-not $NoPush -and -not $WhatIfPreference) {
        if ($WaitForWorkflows) {
            foreach ($item in $tier.Items) {
                Wait-ForTagWorkflow -Tag $item.Tag -Workflow $item.Workflow -ExpectedSha $resolvedSha
            }
        } elseif ($TierDelaySeconds -gt 0 -and -not $isLastTier) {
            Write-Host "  Waiting ${TierDelaySeconds}s before starting next tier..." -ForegroundColor DarkGray
            Start-Sleep -Seconds $TierDelaySeconds
        }
    }

    Write-Host ''
}

# --- Summary ---

Write-Host 'Summary:' -ForegroundColor Cyan
$results | Format-Table -AutoSize | Out-String | Write-Host

if ($NoPush) {
    Write-Host 'Next step — push tags in dependency order (wait for each tier to succeed on GitHub Actions):' -ForegroundColor Yellow
    foreach ($tier in $tiers) {
        Write-Host "  # $($tier.Label)"
        foreach ($item in $tier.Items) {
            Write-Host "  git push $Remote refs/tags/$($item.Tag)"
        }
    }
    Write-Host ''
}

if ($SyncReferencesAfterRelease -and -not $WhatIfPreference) {
    if ($Version -match '-') {
        Write-Host "Skipping release reference sync for prerelease version '$Version'." -ForegroundColor Yellow
    } else {
        $syncScriptPath = Join-Path $PSScriptRoot 'Update-ReleaseReferences.ps1'
        & $syncScriptPath -Version $Version -VerifyAspireBuild
        Write-Host "Review 'git diff' and commit/push the updated release references for v$Version." -ForegroundColor Yellow
    }
}
