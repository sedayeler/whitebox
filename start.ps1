$uvCommand = Get-Command uv -CommandType Application -ErrorAction SilentlyContinue
$uvPath = if ($uvCommand) {
    $uvCommand.Source
} else {
    Join-Path $env:USERPROFILE '.local\bin\uv.exe'
}

if (!(Test-Path -LiteralPath $uvPath)) {
    throw 'uv bulunamadı. Önce uv kurulumunu tamamla.'
}

$python = Join-Path $env:LOCALAPPDATA 'Python\pythoncore-3.15-64\python.exe'
if (!(Test-Path -LiteralPath $python)) {
    $python = '3.15'
}

& $uvPath run --locked --directory $PSScriptRoot --no-managed-python --no-python-downloads --python $python python -m backend.launcher
exit $LASTEXITCODE
