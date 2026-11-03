# docker-remote.ps1 — обёртка над удалённым Docker-хостом (ДЗ №9 «Репликация»)
# Все docker-операции ДЗ выполняются через этот скрипт: compose-файлы живут на
# удалённом хосте (bind-монты резолвятся на стороне демона), Windows-хост только
# управляет по SSH.
#
# Использование:
#   .\scripts\docker-remote.ps1 -Compose <имя-файла> -Command "up -d"
#   .\scripts\docker-remote.ps1 -Exec -Container social_master -Cmd "psql -U postgres -Atc 'SELECT 1'"
#   .\scripts\docker-remote.ps1 -Sync   # синхронизация исходников из текущего репо на хост
param(
    [Parameter(Mandatory=$false)][string]$Compose,
    [Parameter(Mandatory=$false)][string]$Command,
    [switch]$Exec,
    [string]$Container,
    [string]$Cmd,
    [switch]$Sync
)

$ErrorActionPreference = 'Stop'
$SSH_HOST = '<REMOTE_USER>@<REMOTE_HOST>'
$REMOTE_DIR = '/home/<REMOTE_USER>/<REMOTE_DIR>'

if ($Sync) {
    $local = Split-Path -Parent $PSScriptRoot  # корень репо
    $stamp = "$local\.superpowers\sdd\2026-11-03-replication\sync-bundle.tar"
    tar --exclude=venv --exclude=.git --exclude=.superpowers --exclude=__pycache__ --exclude=reports `
        -cf $stamp -C $local .
    if ($LASTEXITCODE -ne 0) { throw 'tar failed' }
    scp -q $stamp "${SSH_HOST}:${REMOTE_DIR}/sync-bundle.tar"
    ssh $SSH_HOST "tar -xf ${REMOTE_DIR}/sync-bundle.tar -C ${REMOTE_DIR} && rm ${REMOTE_DIR}/sync-bundle.tar"
    Remove-Item $stamp -Force
    Write-Host "Synced repo -> ${SSH_HOST}:${REMOTE_DIR}"
    return
}

if ($Compose -and $Command) {
    Write-Host "== ssh ${SSH_HOST} docker compose -f /home/<REMOTE_USER>/<REMOTE_DIR>/$Compose $Command"
    ssh $SSH_HOST "cd ${REMOTE_DIR} && docker compose -f $Compose $Command"
    if ($LASTEXITCODE -ne 0) { Write-Error "remote compose failed ($LASTEXITCODE)" }
    return
}

if ($Exec -and $Container -and $Cmd) {
    Write-Host "== ssh ${SSH_HOST} docker exec $Container $Cmd"
    ssh $SSH_HOST "docker exec $Container $Cmd"
    if ($LASTEXITCODE -ne 0) { Write-Error "remote exec failed ($LASTEXITCODE)" }
    return
}

Write-Host 'Usage: -Sync | (-Compose X -Command Y) | (-Exec -Container C -Cmd ''D'')'
