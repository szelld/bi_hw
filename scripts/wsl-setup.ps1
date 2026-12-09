# Az Elasticsearch-nek vm.max_map_count >= 262144 kell a WSL2-ben futó Docker-motorban.
# Futtatás:  powershell -File scripts/wsl-setup.ps1
# (A beállítás a WSL újraindításáig él; tartóssá a %UserProfile%\.wslconfig [wsl2] kernelCommandLine sorával tehető.)

$current = wsl -d docker-desktop sysctl -n vm.max_map_count
Write-Host "Jelenlegi vm.max_map_count: $current"
if ([int]$current -lt 262144) {
    wsl -d docker-desktop sysctl -w vm.max_map_count=262144
    Write-Host "Beállítva: 262144"
} else {
    Write-Host "Megfelelő, nincs teendő."
}
