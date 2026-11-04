# promote_replica.ps1 — ДЗ №9 «Репликация», часть A: ручной промоушен
# самой продвинутой реплики после kill мастера. Без параметров.
#
# 1-2. pg_last_wal_replay_lsn() обеих реплик (пустой вывод -> 0/0)
# 3.   Числовое сравнение LSN (X/Y -> X*2^32 + Y, hex); ничья -> social_replica1
# 4.   pg_promote(wait_seconds := 60) на выбранном узле, ждём t
# 5.   Цикл до pg_is_in_recovery() = f (таймаут 30 c, шаг 1 c, статус в stdout)
# 6.   wal_keep_size = 1GB + pg_reload_conf() на новом мастере
# 7.   Финальные строки stdout: PROMOTED=<container>, MASTER_PORT=<5433|5434>

$ErrorActionPreference = 'Stop'
$SSH_HOST = '<REMOTE_USER>@<REMOTE_HOST>'

function Get-ReplayLsn([string]$Container) {
    # psql -Atc: одна строка вида X/Y; пусто -> 0/0
    $out = ssh $SSH_HOST "docker exec $Container psql -U postgres -d social_network -Atc 'SELECT pg_last_wal_replay_lsn();'"
    $out = ("$out").Trim()
    if (-not $out) { $out = '0/0' }
    return $out
}

function Get-LsnSum([string]$Lsn) {
    $p = $Lsn.Split('/')
    return [Convert]::ToUInt64($p[0], 16) * 0x100000000 + [Convert]::ToUInt64($p[1], 16)
}

# Шаги 1-2 — позиции воспроизведения WAL на обеих репликах
$lsn1 = Get-ReplayLsn 'social_replica1'
$lsn2 = Get-ReplayLsn 'social_replica2'
Write-Output ("social_replica1: pg_last_wal_replay_lsn = {0}" -f $lsn1)
Write-Output ("social_replica2: pg_last_wal_replay_lsn = {0}" -f $lsn2)

# Шаг 3 — числовое сравнение; ничья -> social_replica1
$sum1 = Get-LsnSum $lsn1
$sum2 = Get-LsnSum $lsn2
if ($sum2 -gt $sum1) { $target = 'social_replica2'; $port = '5434' }
else                 { $target = 'social_replica1'; $port = '5433' }
Write-Output ("promotion target: {0} ({1} vs {2})" -f $target, $lsn1, $lsn2)

# Шаг 4 — промоушен выбранного узла (ожидаем t)
$p = ("$(ssh $SSH_HOST "docker exec $target psql -U postgres -d social_network -Atc 'SELECT pg_promote(wait_seconds := 60);'")").Trim()
Write-Output ("pg_promote -> {0}" -f $p)
if ($p -ne 't') { throw "pg_promote did not return t (got: '$p')" }

# Шаг 5 — ждём выхода из recovery (таймаут 30 c, шаг 1 c)
$deadline = (Get-Date).AddSeconds(30)
$inRecovery = $null
while ((Get-Date) -lt $deadline) {
    $inRecovery = ("$(ssh $SSH_HOST "docker exec $target psql -U postgres -d social_network -Atc 'SELECT pg_is_in_recovery();'")").Trim()
    Write-Output ("[{0:HH:mm:ss}] pg_is_in_recovery = {1}" -f (Get-Date), $inRecovery)
    if ($inRecovery -eq 'f') { break }
    Start-Sleep -Seconds 1
}
if ($inRecovery -ne 'f') { throw "$target still in recovery after 30 s" }

# Шаг 6 — wal_keep_size на новом мастере (SQL через stdin: вложенные кавычки
# pwsh->ssh->bash непроверяемы, Task 6 обжигался)
$sql = @'
ALTER SYSTEM SET wal_keep_size = '1GB';
SELECT pg_reload_conf();
'@
$sql | ssh $SSH_HOST "docker exec -i $target psql -U postgres -d social_network"

# Шаг 7 — итог
Write-Output "PROMOTED=$target"
Write-Output "MASTER_PORT=$port"
