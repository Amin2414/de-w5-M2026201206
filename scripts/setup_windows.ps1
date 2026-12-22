# setup_windows.ps1 - Spark-in Windows-da fayl sistemi ile islemeyi ucun winutils.exe ve hadoop.dll endirir.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\setup_windows.ps1
#
# Fayllar tools\hadoop\bin qovluguna yazilir (tools\ .gitignore-dadir).
# src\w5_pipeline.py ise salanda HADOOP_HOME=repo\tools\hadoop ve PATH-e tools\hadoop\bin elave edir.

param([string]$Version = "hadoop-3.3.5")

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$dest = Join-Path $root "tools\hadoop\bin"
New-Item -ItemType Directory -Force -Path $dest | Out-Null
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/$Version/bin"

foreach ($f in @("winutils.exe", "hadoop.dll")) {
    $out = Join-Path $dest $f
    if (Test-Path $out) {
        Write-Host "var  : $out"
        continue
    }
    Write-Host "endir: $f"
    Invoke-WebRequest -Uri "$base/$f" -OutFile $out
}

Write-Host ""
Write-Host "Hazir: $dest"
Get-ChildItem $dest | Select-Object Name, Length
