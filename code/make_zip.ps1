# Build the group submission ZIP: CS323L_Project_Group_<LeaderRegNo>.zip
# with README.md, code/, dashboard/, data_sample/ (guideline Section 6).
# Usage (Windows PowerShell, from anywhere):
#   powershell -ExecutionPolicy Bypass -File "E:\BDA proje\code\make_zip.ps1"
param([string]$LeaderRegNo = "233511")

$project = Split-Path -Parent $PSScriptRoot
$zip = Join-Path $project "CS323L_Project_Group_$LeaderRegNo.zip"
$items = "README.md", "code", "dashboard", "data_sample" | ForEach-Object { Join-Path $project $_ }

foreach ($i in $items) { if (-not (Test-Path $i)) { throw "Missing: $i" } }
if (Test-Path $zip) { Remove-Item $zip }
Compress-Archive -Path $items -DestinationPath $zip
"{0}  ({1:N1} MB)" -f $zip, ((Get-Item $zip).Length / 1MB)
