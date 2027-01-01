<#
.SYNOPSIS
    tools/dev_hub.ps1 - Launch the PiFitness native desktop Developer Hub GUI.

.DESCRIPTION
    Starts tools/workflow/dev_hub_gui.py using pythonw.exe (or python.exe with -Foreground).

.EXAMPLE
    .\tools\dev_hub.ps1
    .\tools\dev_hub.ps1 -Foreground
#>

[CmdletBinding()]
param(
    [switch]$Foreground
)

$repoRoot = (Resolve-Path "$PSScriptRoot\..").Path
$guiScript = "$PSScriptRoot\workflow\dev_hub_gui.py"

if ($Foreground) {
    $python = "$repoRoot\.venv\Scripts\python.exe"
    if (-not (Test-Path $python)) { $python = "python" }
    Write-Host "Starting PiFitness DevHub GUI in foreground..." -ForegroundColor Cyan
    Set-Location $repoRoot
    & $python $guiScript
    return
}

$pythonw = "$repoRoot\.venv\Scripts\pythonw.exe"
if (-not (Test-Path $pythonw)) { $pythonw = "pythonw.exe" }
Start-Process -FilePath $pythonw -ArgumentList "`"$guiScript`"" -WorkingDirectory $repoRoot
