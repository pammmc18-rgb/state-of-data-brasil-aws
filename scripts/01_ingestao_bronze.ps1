# Etapa 1 - Ingestao: CSVs originais -> S3 (camada Bronze)

# Descobre o numero da conta, usado para deixar o nome do bucket unico
$conta = aws sts get-caller-identity --query Account --output text
if (-not $conta) { Write-Error "Credenciais invalidas ou expiradas"; exit 1 }

$bucket = "tech-challenge-f3-$conta"
$dados  = Join-Path $PSScriptRoot "..\dados"

# Cria o bucket
aws s3 mb "s3://$bucket" --region us-east-1

# Envia cada pesquisa para a particao do seu ano
foreach ($ano in 2023, 2024, 2025) {
  aws s3 cp "$dados\state_of_data_$ano.csv" "s3://$bucket/bronze/state_of_data/ano_pesquisa=$ano/state_of_data_$ano.csv"
}

# Confere o resultado
aws s3 ls "s3://$bucket/bronze/" --recursive --human-readablepowershell -ExecutionPolicy Bypass -File scripts\01_ingestao_bronze.ps1