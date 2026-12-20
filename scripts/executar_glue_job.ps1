# Publica um script no S3, cria o Glue Job (se ainda nao existir), executa e acompanha.
# Uso: powershell -ExecutionPolicy Bypass -File scripts\executar_glue_job.ps1 02_bronze_silver
param([Parameter(Mandatory = $true)][string]$Script)

$conta = aws sts get-caller-identity --query Account --output text
if (-not $conta) { Write-Error "Credenciais invalidas ou expiradas"; exit 1 }

$bucket  = "state-of-data-brasil-$conta"
$job     = "state-of-data-$Script"
$arquivo = Join-Path $PSScriptRoot "$Script.py"
$destino = "s3://$bucket/scripts/$Script.py"

# 1. Envia o codigo para o S3
aws s3 cp $arquivo $destino
if ($LASTEXITCODE -ne 0) { exit 1 }

# 2. Cria o job apenas na primeira vez
$existe = aws glue get-jobs --query "Jobs[?Name=='$job'].Name" --output text
if (-not $existe) {
  aws glue create-job --name $job --role LabRole `
    --command "Name=glueetl,ScriptLocation=$destino,PythonVersion=3" `
    --glue-version 5.0 --worker-type G.1X --number-of-workers 2 --timeout 15 `
    --default-arguments="--BUCKET=$bucket,--enable-glue-datacatalog=true"
  if ($LASTEXITCODE -ne 0) { exit 1 }
}

# 3. Executa e acompanha ate o fim
$run = aws glue start-job-run --job-name $job --query JobRunId --output text
if (-not $run) { exit 1 }
do {
  Start-Sleep -Seconds 15
  $status = aws glue get-job-run --job-name $job --run-id $run --query JobRun.JobRunState --output text
  Write-Host "$(Get-Date -Format HH:mm:ss)  $status"
} while ($status -in "STARTING", "RUNNING", "WAITING", "STOPPING")

if ($status -ne "SUCCEEDED") {
  aws glue get-job-run --job-name $job --run-id $run --query JobRun.ErrorMessage --output text
  exit 1
}
# Lista as tabelas da camada gerada (silver ou gold)
$camada = $Script.Split("_")[-1]
aws glue get-tables --database-name "state_of_data_$camada" --query "TableList[].Name" --output table
