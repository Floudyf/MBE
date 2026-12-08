[CmdletBinding()]
param(
    [ValidateRange(1, 65535)]
    [int]$Port = 8000,
    [switch]$CheckOnly
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$expectedPython = Join-Path $projectRoot '.venv\Scripts\python.exe'
$endpoint = "http://127.0.0.1:$Port"
$uvicornCommand = '(?:^|\s)-m\s+uvicorn\s+backend\.app\.main:app(?:\s|$)'

function Get-Listener {
    $listeners = @(Get-NetTCPConnection -State Listen | Where-Object LocalPort -eq $Port)
    if ($listeners.Count -eq 0) {
        return
    }
    if ($listeners.Count -ne 1 -or $listeners[0].LocalAddress -ne '127.0.0.1') {
        throw "Port $Port is not a single loopback listener. No process was stopped."
    }
    Get-ProcessIdentity $listeners[0].OwningProcess
}

function Get-ProcessIdentity([uint32]$ProcessId) {
    $process = Get-CimInstance Win32_Process -Filter "ProcessId = $ProcessId"
    if ($null -eq $process) {
        throw "PID $ProcessId disappeared during inspection. Try again."
    }
    $process
}

function Test-CheckoutLaunch($Process) {
    if ($Process.CommandLine -notmatch $uvicornCommand) {
        return $false
    }
    if ($Process.CommandLine -match '(?:^|\s)--app-dir\s+(?:"([^"]+)"|(\S+))') {
        $appDir = if ($Matches[1]) { $Matches[1] } else { $Matches[2] }
        return [IO.Path]::IsPathRooted($appDir) -and
            [IO.Path]::GetFullPath($appDir).TrimEnd('\', '/') -eq $projectRoot.TrimEnd('\', '/')
    }
    return $Process.ExecutablePath -eq $expectedPython
}

# On Windows, the venv Python can launch the actual listener as a child.
function Get-BackendRoot($Listener) {
    if ($Listener.CommandLine -notmatch $uvicornCommand) {
        throw "Port $Port is not served by an MBE Uvicorn process. No process was stopped."
    }
    if ($Listener.ParentProcessId) {
        $parent = Get-CimInstance Win32_Process -Filter "ProcessId = $($Listener.ParentProcessId)"
        if ($null -ne $parent -and $parent.CreationDate -le $Listener.CreationDate -and (Test-CheckoutLaunch $parent)) {
            return $parent
        }
    }
    if (Test-CheckoutLaunch $Listener) {
        return $Listener
    }
    throw "The listener does not belong to the MBE checkout at $projectRoot. No process was stopped."
}

function Assert-NoActiveRuns {
    $health = Invoke-RestMethod "$endpoint/health" -TimeoutSec 5
    if ($health.status -ne 'ok') {
        throw 'The MBE health check could not be verified. No process was stopped.'
    }
    foreach ($status in 'queued', 'starting', 'running', 'cancelling') {
        $result = Invoke-RestMethod "$endpoint/api/v5/formal/run-groups/summaries?status=$status&limit=1&include_tests=true" -TimeoutSec 5
        if ($null -eq $result -or $null -eq $result.PSObject.Properties['items']) {
            throw 'The experiment status could not be verified. No process was stopped.'
        }
        if (@($result.items | Where-Object { $_ }).Count -gt 0) {
            throw "A formal run group is $status. Cancel it from the run center or wait for it to finish, then retry."
        }
    }
}

function Assert-NoRuntimeChildren($Backend) {
    $pending = [System.Collections.Generic.Queue[object]]::new()
    $pending.Enqueue($Backend)
    $processes = @(Get-CimInstance Win32_Process)
    while ($pending.Count -gt 0) {
        $parent = $pending.Dequeue()
        foreach ($child in $processes | Where-Object {
            $_.ParentProcessId -eq $parent.ProcessId -and $_.CreationDate -ge $parent.CreationDate
        }) {
            if ($child.Name -match '^(?:go|mbe-(?:supervisor|node|client|management))(?:\.exe)?$' -or
                $child.CommandLine -match '(?:mbe-supervisor|mbe-node|mbe-client|mbe-management)(?:\.exe|\s|$)') {
                throw 'An MBE runtime process is still active. Wait for it to finish before stopping the backend.'
            }
            $pending.Enqueue($child)
        }
    }
}

try {
    $listener = Get-Listener
    if ($null -eq $listener) {
        Write-Host "MBE backend is already stopped on port $Port."
        exit 0
    }
    $backend = Get-BackendRoot $listener
    Assert-NoActiveRuns
    Assert-NoRuntimeChildren $backend
    if ($CheckOnly) {
        Write-Host "Verified idle MBE backend on port $Port (PID $($backend.ProcessId)). No process was stopped."
        exit 0
    }

    $currentListener = Get-Listener
    if ($null -eq $currentListener -or $currentListener.ProcessId -ne $listener.ProcessId -or
        $currentListener.CreationDate -ne $listener.CreationDate) {
        throw 'The listening process changed. Try again.'
    }
    $currentBackend = Get-BackendRoot $currentListener
    if ($currentBackend.ProcessId -ne $backend.ProcessId -or $currentBackend.CreationDate -ne $backend.CreationDate) {
        throw 'The backend process changed. Try again.'
    }

    & taskkill.exe /PID $backend.ProcessId /T /F
    if ($LASTEXITCODE -ne 0) {
        throw "Windows could not stop the verified backend (PID $($backend.ProcessId))."
    }
    for ($attempt = 0; $attempt -lt 10; $attempt++) {
        if (-not (Get-Listener)) {
            Write-Host "MBE backend stopped on port $Port. The frontend remains open."
            exit 0
        }
        Start-Sleep -Milliseconds 150
    }
    throw "Port $Port is still listening after the stop request."
} catch {
    Write-Host "[ERROR] $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
