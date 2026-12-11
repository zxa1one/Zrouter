param(
    [string] $Bundle = (Join-Path $PSScriptRoot '../src-tauri/target/release/bundle/nsis')
)

$ErrorActionPreference = 'Stop'
$installer = @(Get-ChildItem -Path $Bundle -File -Filter '*-setup.exe')
if ($installer.Count -ne 1) { throw "Expected one setup.exe, found $($installer.Count)" }

$root = Join-Path ([IO.Path]::GetTempPath()) "zrouter-smoke-$([Guid]::NewGuid())"
$install = Join-Path $root 'install'
$env:CC_SWITCH_TEST_HOME = Join-Path $root 'home'
$legacy = Join-Path $env:CC_SWITCH_TEST_HOME '.cc-switch'
New-Item -ItemType Directory -Path $legacy -Force | Out-Null
$sentinel = Join-Path $legacy 'cc-switch.db'
[IO.File]::WriteAllText($sentinel, 'CC Switch isolation fixture')
$zrouter = $null
try {
    # NSIS requires /D=path to be last and unquoted, even when the path contains spaces.
    $setup = Start-Process -FilePath $installer[0].FullName -ArgumentList "/S /D=$install" -Wait -PassThru
    if ($setup.ExitCode -ne 0) { throw "NSIS setup failed with exit code $($setup.ExitCode)" }

    $exe = Join-Path $install 'zrouter.exe'
    $header = [IO.File]::ReadAllBytes($exe)
    $pe = [BitConverter]::ToInt32($header, 60)
    if ([BitConverter]::ToUInt32($header, $pe) -ne 0x4550 -or
        [BitConverter]::ToUInt16($header, $pe + 4) -ne 0x8664) {
        throw 'Zrouter is not a Windows x64 executable'
    }

    $zrouter = Start-Process -FilePath $exe -PassThru
    $db = Join-Path $env:CC_SWITCH_TEST_HOME '.zrouter/cc-switch.db'
    $ready = $false
    for ($i = 0; $i -lt 60; $i++) {
        $zrouter.Refresh()
        if ($zrouter.HasExited) { throw "Zrouter exited with code $($zrouter.ExitCode)" }
        if ((Test-Path $db) -and $zrouter.MainWindowTitle -eq 'Zrouter') {
            $ready = $true
            break
        }
        Start-Sleep -Seconds 1
    }
    if (!$ready) { throw 'Zrouter did not create its isolated database and visible main window' }
    if ([IO.File]::ReadAllText($sentinel) -ne 'CC Switch isolation fixture') {
        throw 'Zrouter changed the CC Switch fixture'
    }
    Write-Host 'Windows x64 NSIS installation, main window launch and CC Switch storage isolation passed.'
} finally {
    if ($zrouter -and !$zrouter.HasExited) { Stop-Process -Id $zrouter.Id }
    if (Test-Path $install) {
        $uninstall = Get-ChildItem $install -Filter 'uninstall.exe' | Select-Object -First 1
        if ($uninstall) { Start-Process -FilePath $uninstall.FullName -ArgumentList '/S' -Wait }
    }
    Remove-Item $root -Recurse -Force -ErrorAction SilentlyContinue
}
