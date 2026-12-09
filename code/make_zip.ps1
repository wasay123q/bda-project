# Build the submission ZIP: CS323L_Project_<RegNo>.zip with README.md, code/, dashboard/, data_sample/
# Usage (Windows PowerShell, from anywhere):
#   powershell -ExecutionPolicy Bypass -File "E:\BDA proje\code\make_zip.ps1" -RegNo 123456
param([Parameter(Mandatory = $true)][string]$RegNo)

$project = Split-Path -Parent $PSScriptRoot
$zip = Join-Path $project "CS323L_Project_$RegNo.zip"
$items = "README.md", "code", "dashboard", "data_sample" | ForEach-Object { Join-Path $project $_ }

foreach ($i in $items) { if (-not (Test-Path $i)) { throw "Missing: $i" } }
if (Test-Path $zip) { Remove-Item $zip }
Compress-Archive -Path $items -DestinationPath $zip
"{0}  ({1:N1} MB)" -f $zip, ((Get-Item $zip).Length / 1MB)
