param([ValidateSet('Todos','W01','W02','W03','W04')][string]$Workload='Todos',[int]$Repeticoes=3,[switch]$Piloto)
$ErrorActionPreference='Stop'
$root=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $root
if($Repeticoes -lt 1){throw 'Repeticoes deve ser positiva'}
if($Piloto){$Repeticoes=1}
$resultsRoot=Join-Path $root 'benchmarks/campanhas/results'
New-Item -ItemType Directory -Force -Path $resultsRoot | Out-Null
do {
 $tag=(Get-Date -Format 'yyyyMMdd-HHmmss')
 $base=Join-Path $resultsRoot $tag
 if(Test-Path -LiteralPath $base){Start-Sleep -Seconds 1}
} while(Test-Path -LiteralPath $base)
New-Item -ItemType Directory -Path $base | Out-Null
$bin=Join-Path $base 'bin'; New-Item -ItemType Directory $bin | Out-Null
& go build -o "$bin/broker.exe" ./cmd/broker; if($LASTEXITCODE){throw 'Build broker falhou'}
& go build -o "$bin/loadgen.exe" ./cmd/loadgen; if($LASTEXITCODE){throw 'Build loadgen falhou'}
@(& go version; & git rev-parse HEAD; & git status --short; Get-CimInstance Win32_ComputerSystem | Select-Object TotalPhysicalMemory,NumberOfLogicalProcessors | Format-List | Out-String) | Set-Content "$base/environment.txt"
function Start-Broker($id,$dir,$suffix){
 $port=9000+$id; $peer=9003-$id
 Start-Process -FilePath "$bin/broker.exe" -ArgumentList @("-id=$id","-listen=127.0.0.1:$port","-peer=127.0.0.1:$peer","-log-throughput-interval") -RedirectStandardOutput "$dir/B$id-$suffix.out.log" -RedirectStandardError "$dir/B$id-$suffix.err.log" -PassThru -NoNewWindow
}
function Stop-Owned($p){if($null -ne $p){$p.Refresh();if(-not $p.HasExited){Stop-Process -Id $p.Id -Force; $p.WaitForExit()}}}
function Run-Case($name,$scenario,$pub,$sub,$rate,$placement,$duration,$pubBroker=1){
 $dir=Join-Path $base $name; New-Item -ItemType Directory $dir | Out-Null
 $b1=$null;$b2=$null;$load=$null;$restart=$null
 try{
  $b1=Start-Broker 1 $dir 'initial';$b2=Start-Broker 2 $dir 'initial';Start-Sleep -Seconds 3
  $b1.Refresh();$b2.Refresh();if($b1.HasExited -or $b2.HasExited){throw 'Broker encerrou; confira portas e logs'}
  $argsLoad=@("-scenario=$scenario","-publishers=$pub","-subscribers=$sub","-rate=$rate","-subscriber-broker=$placement","-publisher-broker=$pubBroker","-duration=${duration}s","-burst-rate=1000","-burst-duration=1s","-burst-period=5s","-run-id=$name","-output=result.csv")
  if($scenario -eq 'failover'){$argsLoad+='-fault-file=fault.txt'}
  $load=Start-Process -FilePath "$bin/loadgen.exe" -WorkingDirectory $dir -ArgumentList $argsLoad -RedirectStandardOutput "$dir/load.out.log" -RedirectStandardError "$dir/load.err.log" -PassThru -NoNewWindow
  $null = $load.Handle
  if($scenario -eq 'failover'){
   $deadline=(Get-Date).AddSeconds(90)
   while(-not (Select-String -Path "$dir/load.out.log" -Pattern '^START run=' -Quiet -ErrorAction SilentlyContinue)){
    $load.Refresh();if($load.HasExited -or (Get-Date) -gt $deadline){throw 'Loadgen nao iniciou'};Start-Sleep -Milliseconds 100
   }
   Start-Sleep -Seconds 20
   $before=[DateTimeOffset]::UtcNow; Stop-Owned $b1; $after=[DateTimeOffset]::UtcNow
   $before.ToString('o') | Set-Content -Encoding ASCII "$dir/fault.txt"
   @("stop_requested=$($before.ToString('o'))","stop_confirmed=$($after.ToString('o'))") | Set-Content "$dir/timeline.txt"
   Start-Sleep -Seconds 20
   $restart=Start-Broker 1 $dir 'restart'; "restart_requested=$([DateTimeOffset]::UtcNow.ToString('o'))" | Add-Content "$dir/timeline.txt"
  }
  if (-not $load.WaitForExit(($duration+90)*1000)) {
    throw 'Timeout loadgen'
}

$load.WaitForExit()
$load.Refresh()

$exitCode = $load.ExitCode
$resultExists = Test-Path -LiteralPath (Join-Path $dir 'result.csv')

Write-Host "ExitCode: $exitCode | CSV encontrado: $resultExists"

if ($exitCode -ne 0 -or -not $resultExists) {
    throw "Falha $name; ExitCode=$exitCode; CSV=$resultExists"
}
  Write-Host "Concluido $name"
 }finally{Stop-Owned $load;Stop-Owned $restart;Stop-Owned $b1;Stop-Owned $b2;Start-Sleep -Milliseconds 500}
}
for($i=1;$i -le $Repeticoes;$i++){
 if($Workload -in @('Todos','W01')){foreach($s in @(20,50,100)){foreach($r in @(20,100,200)){foreach($p in @('1','2','mixed')){if($Piloto -and ($s -ne 20 -or $r -ne 20 -or $p -ne 'mixed')){continue};Run-Case "W01-S$s-R$r-B$p-E$i" fanout 1 $s $r $p 15}}}}
 if($Workload -in @('Todos','W02')){Run-Case "W02-E$i" burst 5 20 50 mixed 60}
 if($Workload -in @('Todos','W03')){Run-Case "W03-baseline-E$i" fairness 1 20 50 mixed 60;Run-Case "W03-agressor-E$i" fairness 2 20 50 mixed 60}
 if($Workload -in @('Todos','W04')){Run-Case "W04-E$i" failover 1 20 50 1 60 2}
}
Write-Host "Campanha: $base"
