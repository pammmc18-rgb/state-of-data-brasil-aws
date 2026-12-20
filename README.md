# Tech Challenge Fase 3: State of Data Brasil na AWS

**Autoria:** Pâmela Cristina da Silva (RM 376103)

Pipeline de dados na AWS que analisa o mercado brasileiro de dados com base nas 3 últimas edições da pesquisa State of Data Brasil (Data Hackers e Bain). O foco é o mercado como um todo e sua evolução de 2023 a 2025, para orientar uma instituição financeira em contratação, capacitação e investimento em Dados, Analytics e IA.

## Arquitetura

![Arquitetura da solução](diagrama/arquitetura_aws.png)

| Camada | Conteúdo | Formato |
|---|---|---|
| **Bronze** | Arquivos originais, sem alteração | CSV, separado por ano |
| **Silver** | 2 tabelas limpas e padronizadas entre os anos | Parquet, particionado por ano |
| **Gold** | 14 tabelas com indicadores de negócio | Parquet |

Serviços usados: Amazon S3, AWS Glue (Jobs, Interactive Sessions e Data Catalog) e IAM.

## Notebooks

| Ordem | Notebook | Etapa | Onde roda |
|---|---|---|---|
| 1 | [01_ingestao_bronze](notebooks/01_ingestao_bronze.ipynb) | Ingestão no S3 | Máquina local |
| 2 | [02_bronze_silver](notebooks/02_bronze_silver.ipynb) | Tratamento, transformação e catalogação | AWS Glue (PySpark) |
| 3 | [03_silver_gold](notebooks/03_silver_gold.ipynb) | Indicadores de negócio e catalogação | AWS Glue (PySpark) |
| 4 | [04_analises_gold](notebooks/04_analises_gold.ipynb) | Consultas SQL, gráficos e recomendações | AWS Glue (Spark SQL) |

A pasta `scripts/` traz a versão para produção das etapas 1 a 3: a ingestão em PowerShell e os dois Glue Jobs. A lógica é a mesma dos notebooks.

## Como executar

**Pré-requisitos:** Windows com PowerShell, Python 3, AWS CLI e credenciais do AWS Academy Learner Lab (região `us-east-1`, role `LabRole`).

1. Baixe as 3 bases no [Kaggle do Data Hackers](https://www.kaggle.com/datahackers/datasets) e salve em `dados/` como `state_of_data_2023.csv`, `state_of_data_2024.csv` e `state_of_data_2025.csv`. O ano é o de início da pesquisa.
2. Execute os notebooks em ordem:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\executar_notebook.ps1 01_ingestao_bronze
powershell -ExecutionPolicy Bypass -File scripts\executar_notebook.ps1 02_bronze_silver
powershell -ExecutionPolicy Bypass -File scripts\executar_notebook.ps1 03_silver_gold
powershell -ExecutionPolicy Bypass -File scripts\executar_notebook.ps1 04_analises_gold
```

Para rodar as etapas 2 e 3 como Glue Jobs:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\executar_glue_job.ps1 02_bronze_silver
powershell -ExecutionPolicy Bypass -File scripts\executar_glue_job.ps1 03_silver_gold
```

## Problemas de qualidade encontrados na fonte

| Problema | Tratamento |
|---|---|
| Em 2023, as colunas 0/1 de AWS, Azure e Google Cloud estão com os rótulos trocados | Uso do texto original da resposta |
| A coluna "Java" também conta JavaScript, e "Looker" também conta Looker Studio | Uso do texto original da resposta |
| Em 2025, cientistas de dados aparecem como "Outra atuação" | Reclassificação pela função informada |
| O código de algumas perguntas muda entre os anos | Mapeamento de colunas por ano |
| 3 respostas enviadas em duplicidade (2 em 2024 e 1 em 2025) | Remoção |
| Erros de digitação em faixas de salário e de número de funcionários | Correção |

## Principais resultados (2025)

- **IA:** 98% dos profissionais usam IA generativa no trabalho, mas só 28% dos gestores veem projetos em produção gerando resultados. Dados não prontos e falta de expertise são as maiores barreiras.
- **Perfis valorizados:** engenharia de ML e IA tem o maior salário médio estimado entre os cargos técnicos (R$ 18,0 mil, 51% acima de 2023). A experiência pesa mais que a formação: mais de 10 anos pagam 51% acima de profissionais com a mesma formação.
- **Mercado mais maduro:** juniores caíram de 22% para 16% desde 2023, e quem tem 35 anos ou mais passou de 30% para 38%.
- **Diversidade:** mulheres são 22% e ganham 6,5% menos que profissionais equivalentes; 62% sentem a carreira prejudicada pelo gênero. Pessoas com deficiência são 3,8% e têm mais que o dobro de desemprego (11% contra 5%).
- **Idade:** o salário cresce até os 50 a 54 anos, mas o desemprego chega a 20% entre quem tem 55 anos ou mais (amostra pequena).
- **Atração e retenção:** salário (83%) e trabalho remoto (57%) pesam mais na escolha do emprego; 72% buscariam outra vaga se a empresa exigisse presencial.
- **Gestores:** contratar deixou de ser um grande desafio (16% para 9%); crescem coordenar projetos com várias áreas e mantê-los em produção.
- **Setores:** Finanças paga 13% acima de profissionais equivalentes, mas só 32% trabalham 100% remoto, contra 61% em Tecnologia e 65% em Consultoria.

As oportunidades e os desafios estão na seção 13 do notebook [04_analises_gold](notebooks/04_analises_gold.ipynb), e as recomendações, na seção 15. Os gráficos estão na pasta [graficos](graficos).

## Limites da análise

- A pesquisa é voluntária: os resultados descrevem quem respondeu, não todo o mercado.
- Salários são estimativas pelo ponto médio da faixa informada, sem correção pela inflação.
- A Gold considera apenas respondentes que vivem no Brasil.
- Grupos com menos de 30 respondentes são marcados como amostra pequena.
- As relações encontradas são associações, não causa e efeito.
- Pessoas com deficiência (109 a 148 por ano) e faixas de 50 anos ou mais (menos de 100 pessoas) têm amostras pequenas: os números são alertas, não conclusões.
