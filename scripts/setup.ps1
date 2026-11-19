<#
.SYNOPSIS
  Windows/PowerShell equivalent of the makefile (no `make` needed).

.EXAMPLE
  .\scripts\setup.ps1 network       # create elt_mysql_net + attach mysql-8.0.36
  .\scripts\setup.ps1 up            # network + astro dev start
  .\scripts\setup.ps1 mysql_check   # row counts in MySQL olist
  .\scripts\setup.ps1 mysql_setup   # (re)load olist from ./dataset (DESTRUCTIVE for olist db)
  .\scripts\setup.ps1 psql          # open psql on the warehouse
#>
param([Parameter(Position = 0)][string]$Command = "help")

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

# --- load .env into a hashtable ---------------------------------------------
$envFile = Join-Path $Root ".env"
if (-not (Test-Path $envFile)) { Copy-Item (Join-Path $Root ".env.example") $envFile }
$cfg = @{}
Get-Content $envFile | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    $cfg[$k.Trim()] = $v.Trim()
}
$Mysql   = $cfg["CONTAINER_NAME_MYSQL"]
$Network = if ($cfg["ELT_DOCKER_NETWORK"]) { $cfg["ELT_DOCKER_NETWORK"] } else { "elt_mysql_net" }
$MyUser  = $cfg["MYSQL_ROOT_USER"]; $MyPass = $cfg["MYSQL_ROOT_PASSWORD"]; $MyDb = $cfg["MYSQL_DATABASE"]

function Invoke-Network {
    $exists = docker network ls --format "{{.Name}}" | Where-Object { $_ -eq $Network }
    if (-not $exists) { docker network create $Network | Out-Null; Write-Host "created network $Network" }
    $state = docker inspect $Mysql --format "{{.State.Running}}"
    if ($state -ne "true") { docker start $Mysql | Out-Null; Write-Host "started $Mysql" }
    $nets = docker inspect $Mysql --format "{{range `$k,`$v := .NetworkSettings.Networks}}{{`$k}} {{end}}"
    if ($nets -notmatch [regex]::Escape($Network)) {
        docker network connect $Network $Mysql
        Write-Host "connected $Mysql to $Network"
    }
    Write-Host "$Mysql networks: $(docker inspect $Mysql --format "{{range `$k,`$v := .NetworkSettings.Networks}}{{`$k}} {{end}}")"
}

function Invoke-MysqlCheck {
    docker exec $Mysql mysql -u"$MyUser" -p"$MyPass" $MyDb -e "SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE(); SELECT 'orders' t, COUNT(*) n FROM orders UNION ALL SELECT 'order_items', COUNT(*) FROM order_items UNION ALL SELECT 'customers', COUNT(*) FROM customers UNION ALL SELECT 'geolocation', COUNT(*) FROM geolocation;"
}

switch ($Command) {
    "network"     { Invoke-Network }
    "mysql_start" { docker start $Mysql }
    "mysql_check" { Invoke-MysqlCheck }
    "mysql_setup" {
        Write-Warning "This DROPS and reloads the '$MyDb' database in $Mysql."
        docker exec $Mysql mysql -u"$MyUser" -p"$MyPass" -e "SET GLOBAL local_infile = 1; DROP DATABASE IF EXISTS $MyDb; CREATE DATABASE $MyDb;"
        docker exec $Mysql mkdir -p /tmp/dataset /tmp/load_dataset
        docker cp ./dataset/. "${Mysql}:/tmp/dataset"
        docker cp ./load_dataset_into_mysql/. "${Mysql}:/tmp/load_dataset"
        docker exec $Mysql mysql --local_infile=1 -u"$MyUser" -p"$MyPass" $MyDb -e "source /tmp/load_dataset/olist.sql"
        docker exec $Mysql mysql --local_infile=1 -u"$MyUser" -p"$MyPass" $MyDb -e "source /tmp/load_dataset/load_data.sql"
        Invoke-MysqlCheck
    }
    "up"      { Invoke-Network; astro dev start }
    "down"    { astro dev stop }
    "restart" { astro dev restart }
    "logs"    { astro dev logs -f }
    "parse"   { astro dev parse }
    "test"    { astro dev pytest }
    "psql"    { docker exec -it de_psql psql -U $cfg["POSTGRES_USER"] -d $cfg["POSTGRES_DB"] }
    "reset_warehouse" {
        docker exec de_psql psql -U $cfg["POSTGRES_USER"] -d $cfg["POSTGRES_DB"] -c "DROP SCHEMA IF EXISTS staging CASCADE; DROP SCHEMA IF EXISTS warehouse CASCADE; DROP SCHEMA IF EXISTS audit CASCADE;"
    }
    default {
        Get-Help $PSCommandPath -Detailed
    }
}
