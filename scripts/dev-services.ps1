param(
    [Parameter(Mandatory=$true)][string]$Server,
    [string]$User = 'root'
)
$ErrorActionPreference = 'Stop'
if ($Server -notmatch '^[a-zA-Z0-9][a-zA-Z0-9.-]*$' -or $User -notmatch '^[a-zA-Z0-9_][a-zA-Z0-9_-]*$') {
    throw 'Use a hostname or IPv4 address and a valid SSH username.'
}
foreach ($port in @(18888,18300)) {
    if (Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue) {
        throw "Local port $port is already listening. Reuse or close the existing tunnel first."
    }
}
Write-Host 'Mem0: http://127.0.0.1:18888; Langfuse: http://127.0.0.1:18300'
Write-Host 'Keep this terminal open. Ctrl+C closes only this tunnel.'
& ssh -N -o BatchMode=yes -o StrictHostKeyChecking=yes -o ExitOnForwardFailure=yes `
    -o ServerAliveInterval=30 -o ServerAliveCountMax=3 `
    -L 127.0.0.1:18888:127.0.0.1:18888 `
    -L 127.0.0.1:18300:127.0.0.1:18300 "${User}@${Server}"
if ($LASTEXITCODE -ne 0) { throw 'SSH tunnel exited with an error; check connectivity and SSH credentials.' }
