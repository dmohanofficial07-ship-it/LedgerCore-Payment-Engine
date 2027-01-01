param(
    [ValidateNotNullOrEmpty()]
    [string]$BaseUrl = "http://127.0.0.1:8000"
)

$base = $BaseUrl.TrimEnd('/')
$failed = $false

foreach ($path in @('/healthz', '/readyz')) {
    try {
        $body = Invoke-RestMethod -Method Get -Uri "$base$path" -TimeoutSec 5
        if ($body.status -ne 'ok') {
            throw "endpoint reported status '$($body.status)'"
        }

        if ($path -eq '/readyz') {
            if ($null -eq $body.dependencies) {
                throw 'response did not include dependency status'
            }
            $failedDependencies = @(
                $body.dependencies.PSObject.Properties |
                    Where-Object { $_.Value -ne $true } |
                    ForEach-Object { $_.Name }
            )
            if ($failedDependencies.Count -gt 0) {
                throw "dependencies not ready: $($failedDependencies -join ', ')"
            }
        }

        Write-Host "PASS $path"
    }
    catch {
        Write-Host "FAIL $path - $($_.Exception.Message)"
        $failed = $true
    }
}

if ($failed) {
    exit 1
}

Write-Host 'PASS LedgerCore read-only smoke checks'
exit 0
