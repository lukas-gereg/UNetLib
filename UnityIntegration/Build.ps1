param([string]$Editor = 'C:\Program Files\Unity\Hub\Editor\5.5.5p1\Editor\Unity.exe')
$ErrorActionPreference = 'Stop'
$project = Join-Path $PSScriptRoot 'bin\UnityProject'
New-Item -ItemType Directory -Force "$project\Assets", "$project\Player", "$project\ProjectSettings" | Out-Null
Copy-Item "$PSScriptRoot\Client\*" "$project\Assets" -Recurse -Force
$process = Start-Process -FilePath $Editor -ArgumentList "-batchmode -nographics -quit -projectPath `"$project`" -executeMethod BuildProbe.Build -logFile `"$project\build.log`"" -WindowStyle Hidden -PassThru -Wait
if ($process.ExitCode -ne 0 -or !(Test-Path "$project\Player\Probe.exe")) {
    Get-Content "$project\build.log" -Tail 30
    throw "Unity build failed. See $project\build.log"
}
