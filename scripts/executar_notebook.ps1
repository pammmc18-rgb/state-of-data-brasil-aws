# Executa um notebook no AWS Glue (sessao interativa) pelo terminal, sem usar o navegador.
# O Spark roda na AWS; os resultados e graficos ficam salvos no proprio .ipynb.
# Uso: powershell -ExecutionPolicy Bypass -File scripts\executar_notebook.ps1 04_analises_gold
param([Parameter(Mandatory = $true)][string]$Notebook)

$raiz    = Split-Path $PSScriptRoot
$venv    = Join-Path $raiz ".venv"
$py      = Join-Path $venv "Scripts\python.exe"
$arquivo = Join-Path $raiz "notebooks\$Notebook.ipynb"

$conta = aws sts get-caller-identity --query Account --output text
if (-not $conta) { Write-Error "Credenciais invalidas ou expiradas"; exit 1 }

# 1. Prepara o ambiente Python (apenas na primeira vez)
if (-not (Test-Path (Join-Path $venv "share\jupyter\kernels\glue_pyspark"))) {
  Write-Host "Instalando o kernel do Glue (pode levar alguns minutos)..."
  python -m venv $venv
  & $py -m pip install --quiet --disable-pip-version-check aws-glue-sessions nbconvert ipykernel
  if ($LASTEXITCODE -ne 0) { exit 1 }
  $kernel = Join-Path $venv "Lib\site-packages\aws_glue_interactive_sessions_kernel\glue_pyspark"
  & $py -m jupyter kernelspec install $kernel --sys-prefix --name glue_pyspark
  if ($LASTEXITCODE -ne 0) { exit 1 }
}

# 2. Role e regiao usadas pela sessao
$env:GLUE_ROLE_ARN = "arn:aws:iam::${conta}:role/LabRole"
$env:AWS_REGION    = "us-east-1"

# 3. Executa todas as celulas e salva os resultados no proprio arquivo
Write-Host "Executando $Notebook no Glue..."
& $py -m jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=1200 $arquivo
$codigo = $LASTEXITCODE

# 4. Confere se sobrou alguma sessao consumindo credito
$ativas = aws glue list-sessions --query "Sessions[?Status=='READY' || Status=='PROVISIONING'].Id" --output text
if ($ativas) { Write-Warning "Sessao ainda ativa: $ativas" } else { Write-Host "Nenhuma sessao Glue ativa" }

# 5. Confere os resultados: o kernel do Glue pode registrar um erro e seguir para a proxima celula
& $py (Join-Path $PSScriptRoot "conferir_notebook.py") $arquivo
if ($LASTEXITCODE -ne 0) { $codigo = 1 }
exit $codigo
