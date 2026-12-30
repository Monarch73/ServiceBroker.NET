#Requires -Version 7.0
<#
.SYNOPSIS
    Updates pinned ServiceBroker.NET release version references across Helm, Aspire sample, and security docs.

.DESCRIPTION
    Replaces pinned release version strings in lockstep with a single SemVer 2.0 -Version across:
      - deploy/helm/servicebroker/Chart.yaml (version and appVersion)
      - deploy/helm/servicebroker/values.yaml (default appVersion comment)
      - deploy/docker-compose.quickstart.yml (default GHCR image tag and comment)
      - src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerContainerImageTags.cs
      - src/ServiceBroker.Net.Aspire.Hosting/README.md
      - samples/ServiceBroker.Net.Aspire/Contracts/ServiceBroker.Aspire.Contracts.csproj
      - samples/ServiceBroker.Net.Aspire/OrderWorker/ServiceBroker.Aspire.OrderWorker.csproj
      - samples/ServiceBroker.Net.Aspire/PublisherApi/ServiceBroker.Aspire.PublisherApi.csproj
      - samples/ServiceBroker.Net.Aspire/ServiceDefaults/ServiceBroker.Aspire.ServiceDefaults.csproj
      - samples/ServiceBroker.Net.Aspire/README.md
      - SECURITY.md

    Files are written only when content changes, normalized to LF line endings and UTF-8 without BOM.

.PARAMETER Version
    SemVer 2.0 version without a leading 'v' (for example: '6.0.5' or '6.1.0').

.PARAMETER AllowPrerelease
    Allow updating stable Helm, Aspire sample, and SECURITY.md references to a prerelease version.

.PARAMETER VerifyAspireBuild
    Run `dotnet build samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx --configuration Release`
    after updating files. Use after the target version is published on NuGet.org.

.PARAMETER SkipHelmLint
    Skip running `helm lint --strict deploy/helm/servicebroker` after updating files.

.EXAMPLE
    pwsh ./scripts/Update-ReleaseReferences.ps1 -Version 6.0.5 -WhatIf

    Previews all reference updates without modifying any files.

.EXAMPLE
    pwsh ./scripts/Update-ReleaseReferences.ps1 -Version 6.0.5 -VerifyAspireBuild

    Updates all pinned release references to 6.0.5, runs `helm lint --strict`, and verifies the Aspire Release build.
#>
[CmdletBinding(SupportsShouldProcess)]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$')]
    [string]$Version,

    [switch]$AllowPrerelease,

    [Alias('Verify')]
    [switch]$VerifyAspireBuild,

    [switch]$SkipHelmLint
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

if ($Version -match '-' -and -not $AllowPrerelease) {
    throw "Refusing to point stable Helm, Aspire sample, and SECURITY.md references at prerelease version '$Version'. Pass -AllowPrerelease to override."
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
$majorVersion = ($Version -split '\.')[0]

$securityRules = [System.Collections.Generic.List[pscustomobject]]::new()
$securityRules.Add([pscustomobject]@{
    Description = 'SECURITY.md VERSION variable'
    Pattern     = '(?m)^(VERSION=")[^"]+(" # Replace with target release tag)$'
    Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
})
$securityRules.Add([pscustomobject]@{
    Description = 'SECURITY.md nupkg attestation example'
    Pattern     = '(ServiceBroker\.Net\.Client\.)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\.nupkg)'
    Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
})
if ($Version -notmatch '-') {
    $securityRules.Add([pscustomobject]@{
        Description = 'SECURITY.md supported NuGet major version'
        Pattern     = '(?m)^(\| NuGet packages \(`ServiceBroker\.Net\.\*`\) \| `)[0-9]+(\.x` \| `< )[0-9]+(\.0` \|)$'
        Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $majorVersion + $m.Groups[2].Value + $majorVersion + $m.Groups[3].Value }
    })
    $securityRules.Add([pscustomobject]@{
        Description = 'SECURITY.md supported container image major version'
        Pattern     = '(?m)^(\| Container image \(`ghcr\.io/monarch73/servicebroker\.net`\) \| `service/v)[0-9]+(\.x` \| `< service/v)[0-9]+(\.0` \|)$'
        Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $majorVersion + $m.Groups[2].Value + $majorVersion + $m.Groups[3].Value }
    })
    $securityRules.Add([pscustomobject]@{
        Description = 'SECURITY.md advisory release line major version'
        Pattern     = '(?m)^(\s*-\s*\*\*Coordinated fix & advisory:\*\* patched via a new `)[0-9]+(\.x` release before public disclosure\.)$'
        Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $majorVersion + $m.Groups[2].Value }
    })
}

$fileRules = @(
    [pscustomobject]@{
        RelativePath = 'deploy/helm/servicebroker/Chart.yaml'
        Rules        = @(
            [pscustomobject]@{
                Description = 'Helm chart version'
                Pattern     = '(?m)^(version:\s+)\S+$'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version }
            }
            [pscustomobject]@{
                Description = 'Helm chart appVersion'
                Pattern     = '(?m)^(appVersion:\s+")[^"]+(")$'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'deploy/helm/servicebroker/values.yaml'
        Rules        = @(
            [pscustomobject]@{
                Description = 'Helm values appVersion comment'
                Pattern     = '(?m)^(\s*# Overrides the image tag whose default is the chart appVersion \(")[^"]+("\)\.)$'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'deploy/docker-compose.quickstart.yml'
        Rules        = @(
            [pscustomobject]@{
                Description = 'Quickstart compose GHCR image tag comment'
                Pattern     = '(?m)^(# pulls the pre-built ServiceBroker\.Net\.Service image from GHCR \()[^)]+(\), and builds/starts)$'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + ', overridable via SERVICEBROKER_IMAGE_TAG' + $m.Groups[2].Value }
            }
            [pscustomobject]@{
                Description = 'Quickstart compose GHCR image tag'
                Pattern     = '(?m)^(\s*image:\s*ghcr\.io/monarch73/servicebroker\.net:)(?:latest|[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?|\$\{SERVICEBROKER_IMAGE_TAG:-[^}]+\})$'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + '${SERVICEBROKER_IMAGE_TAG:-' + $Version + '}' }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'src/ServiceBroker.Net.Aspire.Hosting/ApplicationModel/ServiceBrokerContainerImageTags.cs'
        Rules        = @(
            [pscustomobject]@{
                Description = 'Aspire Hosting default broker container image tag'
                Pattern     = '(?m)^(\s*public\s+const\s+string\s+DefaultTag\s*=\s*")[^"]+(";)$'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'src/ServiceBroker.Net.Aspire.Hosting/README.md'
        Rules        = @(
            [pscustomobject]@{
                Description = 'Aspire Hosting README current default image tag'
                Pattern     = '(?m)(sourced from `ServiceBrokerContainerImageTags`, currently `)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`, kept synchronized with each release)'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'samples/ServiceBroker.Net.Aspire/Contracts/ServiceBroker.Aspire.Contracts.csproj'
        Rules        = @(
            [pscustomobject]@{
                Description = 'ServiceBroker.Net.Abstractions package reference'
                Pattern     = '(<PackageReference\s+Include="ServiceBroker\.Net\.Abstractions"\s+Version=")[^"]+("\s*/>)'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'samples/ServiceBroker.Net.Aspire/OrderWorker/ServiceBroker.Aspire.OrderWorker.csproj'
        Rules        = @(
            [pscustomobject]@{
                Description = 'ServiceBroker.Net.Client package reference'
                Pattern     = '(<PackageReference\s+Include="ServiceBroker\.Net\.Client"\s+Version=")[^"]+("\s*/>)'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'samples/ServiceBroker.Net.Aspire/PublisherApi/ServiceBroker.Aspire.PublisherApi.csproj'
        Rules        = @(
            [pscustomobject]@{
                Description = 'ServiceBroker.Net.Client package reference'
                Pattern     = '(<PackageReference\s+Include="ServiceBroker\.Net\.Client"\s+Version=")[^"]+("\s*/>)'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'samples/ServiceBroker.Net.Aspire/ServiceDefaults/ServiceBroker.Aspire.ServiceDefaults.csproj'
        Rules        = @(
            [pscustomobject]@{
                Description = 'ServiceBroker.Net.Abstractions package reference'
                Pattern     = '(<PackageReference\s+Include="ServiceBroker\.Net\.Abstractions"\s+Version=")[^"]+("\s*/>)'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version + $m.Groups[2].Value }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'samples/ServiceBroker.Net.Aspire/README.md'
        Rules        = @(
            [pscustomobject]@{
                Description = 'Aspire README broker image tag'
                Pattern     = '(ghcr\.io/monarch73/servicebroker\.net:)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?'
                Evaluator   = [System.Text.RegularExpressions.MatchEvaluator]{ param($m) $m.Groups[1].Value + $Version }
            }
        )
    }
    [pscustomobject]@{
        RelativePath = 'SECURITY.md'
        Rules        = $securityRules.ToArray()
    }
)

Write-Host ''
Write-Host "Updating ServiceBroker.NET release references to $Version" -ForegroundColor Cyan
Write-Host ''

$results = [System.Collections.Generic.List[pscustomobject]]::new()

foreach ($entry in $fileRules) {
    $fullPath = Join-Path $repoRoot $entry.RelativePath
    if (-not (Test-Path -LiteralPath $fullPath -PathType Leaf)) {
        throw "Expected file was not found: $($entry.RelativePath)"
    }

    $original = [System.IO.File]::ReadAllText($fullPath, $utf8NoBom)
    $normalizedOriginal = $original -replace "`r`n", "`n"
    $updated = $normalizedOriginal

    foreach ($rule in $entry.Rules) {
        $regex = [System.Text.RegularExpressions.Regex]::new($rule.Pattern)
        $matchesFound = $regex.Matches($updated)
        if ($matchesFound.Count -eq 0) {
            throw "Rule '$($rule.Description)' matched 0 occurrences in '$($entry.RelativePath)'."
        }
        $updated = $regex.Replace($updated, $rule.Evaluator)
    }

    if ($updated -ceq $original) {
        $status = 'Already up to date'
    } elseif ($PSCmdlet.ShouldProcess($entry.RelativePath, "Update pinned release references to $Version")) {
        [System.IO.File]::WriteAllText($fullPath, $updated, $utf8NoBom)
        $status = 'Updated'
    } else {
        $status = 'Previewed (-WhatIf)'
    }

    $results.Add([pscustomobject]@{
        File   = $entry.RelativePath
        Status = $status
    })
}

$results | Format-Table -AutoSize | Out-String | Write-Host

if (-not $WhatIfPreference) {
    if (-not $SkipHelmLint) {
        $helmCmd = Get-Command helm -ErrorAction SilentlyContinue
        if ($null -ne $helmCmd) {
            $chartPath = Join-Path $repoRoot 'deploy/helm/servicebroker'
            Write-Host "Running helm lint --strict on deploy/helm/servicebroker..." -ForegroundColor Cyan
            & $helmCmd.Source lint --strict $chartPath
            if ($LASTEXITCODE -ne 0) {
                throw "helm lint --strict failed with exit code $LASTEXITCODE."
            }
            Write-Host ''
        } else {
            Write-Host "Note: 'helm' was not found on PATH; skipping helm lint --strict." -ForegroundColor Yellow
            Write-Host ''
        }
    }

    if ($VerifyAspireBuild) {
        $dotnetCmd = Get-Command dotnet -ErrorAction SilentlyContinue
        if ($null -eq $dotnetCmd) {
            throw "Parameter -VerifyAspireBuild requires 'dotnet' on PATH."
        }
        $aspireSln = Join-Path $repoRoot 'samples/ServiceBroker.Net.Aspire/ServiceBroker.Net.Aspire.slnx'
        Write-Host "Building Aspire sample (Release)..." -ForegroundColor Cyan
        & $dotnetCmd.Source build $aspireSln --configuration Release
        if ($LASTEXITCODE -ne 0) {
            throw "Aspire sample build failed with exit code $LASTEXITCODE."
        }
        Write-Host ''
    }
}
