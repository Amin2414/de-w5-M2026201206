# capture_shots.ps1 - terminal ekran görüntüləri (whoami + tarix + ID başlığı ilə).
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\capture_shots.ps1
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\capture_shots.ps1 -Filter git_log
#
# Hər görüntüdə birinci sətir: whoami | tarix | ID: M2026201206 · qrup: M656a2

param(
    [string]$Root = (Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)),
    [string]$Filter = ""
)

$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Drawing
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;
public class Win32Cap {
  [StructLayout(LayoutKind.Sequential)] public struct RECT { public int Left, Top, Right, Bottom; }
  [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
  [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h, int c);
  [DllImport("user32.dll")] public static extern bool MoveWindow(IntPtr h, int x, int y, int w, int hh, bool repaint);
  [DllImport("user32.dll")] public static extern int GetSystemMetrics(int n);
  [DllImport("user32.dll")] public static extern bool SetProcessDPIAware();
  [DllImport("user32.dll")] public static extern bool EnumWindows(EnumProc cb, IntPtr l);
  [DllImport("user32.dll")] public static extern int GetWindowText(IntPtr h, StringBuilder s, int n);
  public delegate bool EnumProc(IntPtr h, IntPtr l);
  public static IntPtr ByTitle(string part) {
    IntPtr found = IntPtr.Zero;
    EnumWindows(delegate(IntPtr h, IntPtr l) {
      StringBuilder sb = new StringBuilder(512);
      GetWindowText(h, sb, 512);
      if (sb.ToString().Contains(part)) { found = h; return false; }
      return true;
    }, IntPtr.Zero);
    return found;
  }
}
'@
[Win32Cap]::SetProcessDPIAware() | Out-Null

$shots = @(
    @{ name = "01_env_id"; wait = 9; desc = "Mühit: whoami, tarix, ID, maşın (CPU/RAM), repo faylları";
       body = "Write-Host ('Qovluq : ' + (Get-Location)); Write-Host ('Fayllar: ' + ((Get-ChildItem -Name) -join '  ')); Write-Host ''; python scripts\show_measurements.py meta" }

    @{ name = "02_gen_data"; wait = 16; desc = "Dataset generasiyası: cd data; python ..\scripts\gen_w5.py 2026201206";
       body = "Push-Location data; python ..\scripts\gen_w5.py 2026201206; Pop-Location; Write-Host ''; Get-ChildItem data\trips_2026201206\*.parquet, data\zones_2026201206.csv | Select-Object Name, Length | Format-Table -AutoSize | Out-String | Write-Host" }

    @{ name = "03_prep"; wait = 38; desc = "1. Hazırlıq: sətir sayı, partition sayı (rdd.getNumPartitions), sxem";
       body = "python -u -m src.w5_pipeline --steps 1 --out reports\_shot_prep.json 2>`$null | Select-String -Pattern '^Spark UI|^\[1\]|^    ' | ForEach-Object { `$_.Line }" }

    @{ name = "04_clean"; wait = 48; desc = "2. Təmizləmə: etibarsız gedişlər + ödəniş yazılışları (Python UDF yoxdur)";
       body = "python -u -m src.w5_pipeline --steps 1,2 --out reports\_shot_clean.json 2>`$null | Select-String -Pattern '^\[1\]|^\[2\]|^    ' | ForEach-Object { `$_.Line }" }

    @{ name = "05_join"; wait = 9; desc = "3. Broadcast join, Spark SQL, SMJ müqayisəsi + explain (join tipləri)";
       body = "python scripts\show_measurements.py join; Write-Host ''; Write-Host '--- explain fayllarından join tipləri ---'; Select-String -Path reports\explain\step3_broadcast.txt, reports\explain\step3_sql.txt, reports\explain\step3_nobroadcast.txt -Pattern 'BroadcastHashJoin|SortMergeJoin' | Select-Object -First 4 | ForEach-Object { Write-Host ('  ' + `$_.Filename + ': ' + `$_.Line.Trim()) }" }

    @{ name = "06_skew"; wait = 9; desc = "4. Skew: hot zona, task müddəti paylanması, salting ilə iki mərhələli aqreqasiya";
       body = "python scripts\show_measurements.py skew; Write-Host ''; python scripts\skew_tasks.py" }

    @{ name = "07_perf"; wait = 9; desc = "5. Performans: shuffle.partitions 200 vs 8; cache() ilə və onsuz";
       body = "python scripts\show_measurements.py perf" }

    @{ name = "08_lake"; wait = 10; desc = "6. Data lake: gün üzrə Parquet, partition pruning, DuckDB müqayisəsi";
       body = "python scripts\show_measurements.py lake; Write-Host ''; Write-Host '--- reports\explain\step6_pruning.txt ---'; Select-String -Path reports\explain\step6_pruning.txt -Pattern 'Scan parquet|PartitionFilters|Location|ReadSchema' | ForEach-Object { Write-Host ('  ' + `$_.Line.Trim()) }; Write-Host ''; Write-Host ('Lake: ' + (Get-ChildItem data\lake\district_day -Directory).Count + ' qovluq, ' + (Get-ChildItem data\lake\district_day -Recurse -Filter *.parquet).Count + ' parquet fayl')" }

    @{ name = "09_git_log"; wait = 8; desc = "Git prosesi — commit tarixçəsi";
       body = "git log --oneline; Write-Host ''; git status --short; Write-Host '(bos = her sey commit olunub)'" }
)

$outDir = Join-Path $Root "screenshots"
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$tmpDir = Join-Path $env:TEMP "de-w5-shots"
New-Item -ItemType Directory -Force -Path $tmpDir | Out-Null

$utf8Bom = New-Object System.Text.UTF8Encoding($true)
$results = @()

foreach ($shot in $shots) {
    if ($Filter -and -not $shot.name.Contains($Filter)) { continue }

    $title = "de-w5-M2026201206 :: $($shot.name)"
    $script = @"
`$Host.UI.RawUI.WindowTitle = '$title'
chcp 65001 > `$null
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
`$env:PYTHONIOENCODING = 'utf-8'
`$env:PYTHONUTF8 = '1'
Clear-Host
Write-Host ('whoami : ' + (whoami) + '   |   ' + (Get-Date -Format 'dd.MM.yyyy HH:mm:ss') + '   |   ID: M2026201206 · qrup: M656a2')
Write-Host ('mövzu  : $($shot.desc)')
Write-Host ('-' * 110)
$($shot.body)
Write-Host ''
Write-Host ('[ ' + (whoami) + '  |  ' + (Get-Date -Format 'dd.MM.yyyy HH:mm') + '  |  M2026201206 ]')
"@
    $tmp = Join-Path $tmpDir "$($shot.name).ps1"
    [System.IO.File]::WriteAllText($tmp, $script, $utf8Bom)

    $p = Start-Process powershell -ArgumentList @('-NoExit', '-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $tmp) `
        -WorkingDirectory $Root -PassThru
    Start-Sleep -Seconds $shot.wait

    $h = [IntPtr]::Zero
    for ($i = 0; $i -lt 24; $i++) {
        $h = [Win32Cap]::ByTitle($shot.name)
        if ($h -ne [IntPtr]::Zero) { break }
        Start-Sleep -Milliseconds 400
    }
    if ($h -eq [IntPtr]::Zero) { $p.Refresh(); $h = $p.MainWindowHandle }
    if ($h -eq [IntPtr]::Zero) {
        Write-Host "  XETA: pencere tapilmadi ($($shot.name))"
        Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        continue
    }
    [Win32Cap]::ShowWindow($h, 9) | Out-Null
    [Win32Cap]::SetForegroundWindow($h) | Out-Null

    Add-Type -AssemblyName System.Windows.Forms -ErrorAction SilentlyContinue
    Start-Sleep -Milliseconds 300
    [System.Windows.Forms.SendKeys]::SendWait("{ESC}")
    Start-Sleep -Milliseconds 200

    $r0 = New-Object Win32Cap+RECT
    [Win32Cap]::GetWindowRect($h, [ref]$r0) | Out-Null
    $screenH = [Win32Cap]::GetSystemMetrics(1)
    $screenW = [Win32Cap]::GetSystemMetrics(0)
    $targetH = [Math]::Min(1010, $screenH - 60)
    $targetW = [Math]::Min($screenW - 16, 1880)
    $top = $r0.Top
    if ($top + $targetH -gt $screenH - 40) { $top = [Math]::Max(0, $screenH - 40 - $targetH) }
    [Win32Cap]::MoveWindow($h, 4, $top, $targetW, $targetH, $true) | Out-Null
    Start-Sleep -Milliseconds 1300

    $r = New-Object Win32Cap+RECT
    [Win32Cap]::GetWindowRect($h, [ref]$r) | Out-Null
    $inset = 10
    $x = $r.Left + $inset; $y = $r.Top + $inset
    $w = ($r.Right - $r.Left) - 2 * $inset; $hh = ($r.Bottom - $r.Top) - 2 * $inset
    $file = Join-Path $outDir "$($shot.name).png"

    foreach ($pass in 1..2) {
        $bmp = New-Object System.Drawing.Bitmap($w, $hh)
        $g = [System.Drawing.Graphics]::FromImage($bmp)
        $g.CopyFromScreen($x, $y, 0, 0, $bmp.Size)
        $bmp.Save($file, [System.Drawing.Imaging.ImageFormat]::Png)
        $g.Dispose(); $bmp.Dispose()
        Start-Sleep -Milliseconds 450
    }
    Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue

    $kb = [math]::Round((Get-Item $file).Length / 1kb)
    Write-Host ("  OK  {0,-18} {1,4} KB  {2}x{3}" -f $shot.name, $kb, $w, $hh)
    $results += [pscustomobject]@{ fayl = "$($shot.name).png"; olcu = "${w}x${hh}"; kb = $kb }
}

Write-Host ""
Write-Host "Hazir: $($results.Count) görüntü -> $outDir"
