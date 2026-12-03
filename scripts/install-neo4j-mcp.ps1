# Installs the pinned Neo4j MCP server used by the `neo4j-schema` entry of .kiro/settings/mcp.json (checkpoint 5,
# decided by the user on 2026-12-02). Downloads the official release asset, verifies its SHA-256 against the value in
# DEPENDENCIES.lock.md, and extracts it to a versioned directory, so mcp.json points at exactly this build.
#
#   powershell -ExecutionPolicy Bypass -File scripts/install-neo4j-mcp.ps1
#
# Windows x86_64 only (the development machine). The checksum is the asset digest GitHub publishes for the release.
$ErrorActionPreference = 'Stop'
$Version = '1.6.1'
$Asset = 'neo4j-mcp_Windows_x86_64.zip'
$Sha256 = '478318a187305fe69a136d4393dcecf90d899206485fd5cc46e50a69f19ca3e3'
$Url = "https://github.com/neo4j/mcp/releases/download/v$Version/$Asset"
$Target = Join-Path $env:LOCALAPPDATA "Programs\neo4j-mcp\$Version"
$Exe = Join-Path $Target 'neo4j-mcp.exe'

if (Test-Path $Exe) {
    Write-Output "neo4j-mcp $Version is already installed: $Exe"
    exit 0
}
$Zip = Join-Path ([IO.Path]::GetTempPath()) "$([guid]::NewGuid())-$Asset"
try {
    Invoke-WebRequest -Uri $Url -OutFile $Zip -UseBasicParsing
    $Actual = (Get-FileHash -Algorithm SHA256 -Path $Zip).Hash.ToLowerInvariant()
    if ($Actual -ne $Sha256) {
        throw "checksum mismatch for $Asset (expected $Sha256, got $Actual); nothing was installed"
    }
    New-Item -ItemType Directory -Force -Path $Target | Out-Null
    Expand-Archive -Path $Zip -DestinationPath $Target -Force
    if (-not (Test-Path $Exe)) {
        throw "the archive did not contain neo4j-mcp.exe"
    }
    Write-Output "installed neo4j-mcp $Version (sha256 $Sha256): $Exe"
} finally {
    Remove-Item -Force -ErrorAction SilentlyContinue $Zip
}
