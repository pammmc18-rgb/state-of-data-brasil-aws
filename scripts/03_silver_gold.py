"""
Etapa 3 - Glue Job (PySpark): Silver -> Gold

Le as tabelas da Silver e gera as tabelas analiticas que respondem as perguntas de negocio:

  perfil_mercado        Como esta estruturado o mercado?
  indicadores_segmento  Salario, satisfacao, rotatividade e modelo de trabalho por segmento
  remuneracao_cruzada   Salario por cargo, regiao, setor e modelo, dentro da mesma senioridade
  diversidade_genero    Participacao feminina e diferenca salarial
  adocao_tecnologias    Linguagens, bancos de dados, cloud e ferramentas de BI
  adocao_ia             Uso de IA, prioridade, resultados e barreiras
  impacto_ia            Salario e satisfacao conforme a forma de uso de IA

Regras comuns:
  - So entram respondentes que vivem no Brasil (foco no mercado brasileiro).
  - Percentuais sao calculados sobre quem respondeu a pergunta.
  - Salarios sao estimativas pelo ponto medio da faixa informada.
  - amostra_pequena = true quando ha menos de 30 respondentes: nao tirar conclusoes.
"""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

AMOSTRA_MINIMA = 30
NAO_USA_IA = "Não uso soluções de AI Generativa com foco em produtividade"

# Respostas longas, com redacao que varia entre os anos -> (inicio do texto, rotulo curto)
ROTULOS_GESTOR = {
    "prioridade_ia_empresa": [
        ("Sim, é nossa principal", "Principal prioridade"),
        ("Sim, está entre", "Entre as principais prioridades"),
        ("Mais ou menos", "Uma das várias iniciativas"),
        ("Não é uma iniciativa", "Não é prioridade"),
        ("Não sei", "Não sabe opinar"),
    ],
    "resultado_ia_empresa": [
        ("Sim.", "Projetos em produção, gerando resultados"),
        ("Em partes", "Alguns projetos-piloto"),
        ("Não. Os projetos", "Projetos em fase de investigação"),
        ("Não, ainda não", "Nenhum projeto iniciado"),
        ("Não sei", "Não sabe opinar"),
    ],
}

DIMENSOES_PERFIL = [
    "atuacao", "cargo", "senioridade", "cargo_gestor", "setor", "numero_funcionarios",
    "regiao", "uf", "faixa_idade", "genero", "cor_raca", "nivel_ensino", "area_formacao",
    "experiencia_dados", "situacao_trabalho", "faixa_salarial",
    "modelo_trabalho_atual", "modelo_trabalho_ideal", "planos_mudar_emprego", "layoff",
]
DIMENSOES_SEGMENTO = [
    "atuacao", "cargo", "cargo_gestor", "senioridade", "setor", "numero_funcionarios", "regiao",
    "genero", "nivel_ensino", "experiencia_dados", "modelo_trabalho_atual",
]
DIMENSOES_RECORTE = ["atuacao", "senioridade", "regiao", "setor", "modelo_trabalho_atual"]


def por_dimensao(df, dimensoes, com_geral=True):
    """Repete cada linha uma vez por dimensao, criando as colunas 'dimensao' e 'valor'."""
    pares = [F.struct(F.lit(d).alias("dimensao"), F.col(d).alias("valor")) for d in dimensoes]
    if com_geral:
        pares.append(F.struct(F.lit("geral").alias("dimensao"), F.lit("Todos").alias("valor")))
    return (df.withColumn("_d", F.explode(F.array(*pares)))
              .withColumn("dimensao", F.col("_d.dimensao"))
              .withColumn("valor", F.col("_d.valor"))
              .drop("_d").where(F.col("valor").isNotNull()))


def pct(condicao):
    """Percentual de linhas em que a condicao e verdadeira (nulos ficam fora da conta)."""
    return F.round(F.avg(condicao.cast("int")) * 100, 1)


def metricas_salario():
    return [
        F.count("salario_estimado").alias("respondentes_com_salario"),
        F.round(F.avg("salario_estimado"), 0).alias("salario_medio_estimado"),
        F.percentile_approx("salario_estimado", 0.5).alias("salario_mediano_estimado"),
        pct(F.col("faixa_salarial_ordem") >= 8).alias("pct_acima_12_mil"),
    ]


def marcar_amostra(df, coluna="respondentes"):
    return df.withColumn("amostra_pequena", F.col(coluna) < AMOSTRA_MINIMA)


def perfil_mercado(prof):
    base = por_dimensao(prof, DIMENSOES_PERFIL, com_geral=False)
    cont = base.groupBy("ano_pesquisa", "dimensao", "valor").agg(F.count("*").alias("respondentes"))
    total = cont.groupBy("ano_pesquisa", "dimensao").agg(F.sum("respondentes").alias("total"))
    return (cont.join(total, ["ano_pesquisa", "dimensao"])
                .withColumn("percentual", F.round(F.col("respondentes") / F.col("total") * 100, 1))
                .drop("total"))


def indicadores_segmento(prof):
    base = por_dimensao(prof.where("salario_estimado IS NOT NULL"), DIMENSOES_SEGMENTO)
    return marcar_amostra(base.groupBy("ano_pesquisa", "dimensao", "valor").agg(
        F.count("*").alias("respondentes"),
        *metricas_salario()[1:],
        pct(F.col("satisfeito") == 1).alias("pct_satisfeitos"),
        pct(F.col("planos_mudar_emprego").startswith("Estou em busca")).alias("pct_buscando_emprego"),
        pct(F.col("modelo_trabalho_atual") == "Remoto").alias("pct_remoto"),
        pct(F.col("modelo_trabalho_ideal") == "Remoto").alias("pct_prefere_remoto"),
        pct(F.col("modelo_trabalho_atual") == "Presencial").alias("pct_presencial"),
        pct(F.col("modelo_trabalho_ideal") == "Presencial").alias("pct_prefere_presencial"),
    ))


def remuneracao_cruzada(prof):
    base = por_dimensao(prof.where("salario_estimado IS NOT NULL AND senioridade IS NOT NULL"),
                        ["cargo", "regiao", "setor", "modelo_trabalho_atual"], com_geral=False)
    return marcar_amostra(base.groupBy("ano_pesquisa", "dimensao", "valor", "senioridade").agg(
        F.count("*").alias("respondentes"), *metricas_salario()[1:]))


def diversidade_genero(prof):
    """Diferenca salarial = quanto as mulheres ganham a menos (negativo) ou a mais que os homens, em %."""
    base = por_dimensao(prof, ["senioridade", "cargo", "cargo_gestor", "atuacao", "regiao", "setor"])
    fem, masc = F.col("genero") == "Feminino", F.col("genero") == "Masculino"
    sal = F.col("salario_estimado")
    df = base.groupBy("ano_pesquisa", "dimensao", "valor").agg(
        F.count("*").alias("respondentes"),
        F.sum(fem.cast("int")).alias("mulheres"),
        F.sum(masc.cast("int")).alias("homens"),
        pct(fem).alias("pct_mulheres"),
        F.count(F.when(fem, sal)).alias("mulheres_com_salario"),
        F.count(F.when(masc, sal)).alias("homens_com_salario"),
        F.round(F.avg(F.when(fem, sal)), 0).alias("salario_medio_mulheres"),
        F.round(F.avg(F.when(masc, sal)), 0).alias("salario_medio_homens"),
    )
    return (df.withColumn("diferenca_salarial_pct", F.round(
                (F.col("salario_medio_mulheres") / F.col("salario_medio_homens") - 1) * 100, 1))
              .withColumn("amostra_pequena",
                          F.least("mulheres_com_salario", "homens_com_salario") < AMOSTRA_MINIMA))


def adocao(respostas, prof):
    """% que selecionou cada opcao, no geral e por recorte."""
    base = respostas.join(prof.select("id_respondente", *DIMENSOES_RECORTE), "id_respondente")
    return marcar_amostra(
        por_dimensao(base, DIMENSOES_RECORTE)
        .groupBy("ano_pesquisa", "categoria", "item", "dimensao", "valor")
        .agg(F.count("*").alias("respondentes"),
             F.sum("selecionado").alias("selecionaram"),
             pct(F.col("selecionado") == 1).alias("percentual")))


def adocao_tecnologias(prof, resp):
    return adocao(resp.where(F.col("categoria").isin("linguagem", "banco_dados", "cloud", "ferramenta_bi")), prof)


def usuarios_ia(resp):
    """1 linha por respondente: usa IA e de que forma."""
    r = resp.where("categoria = 'uso_ia_profissional'")

    def marcou(trecho):
        return F.max(F.when(F.col("item").startswith(trecho), F.col("selecionado"))) == 1

    return r.groupBy("id_respondente", "ano_pesquisa").agg(
        F.max(F.when(F.col("item") != NAO_USA_IA, F.col("selecionado"))).alias("usa_ia"),
        F.when(marcou("A empresa que trabalho paga"), "1. Empresa paga")
         .when(marcou("Uso e pago"), "2. Paga do próprio bolso")
         .when(marcou("Uso soluções do tipo Copilot"), "3. IA para código (sem informar quem paga)")
         .when(marcou("Uso soluções gratuitas"), "4. Só soluções gratuitas")
         .when(marcou("Não uso"), "5. Não usa").alias("forma_uso_ia"))


def adocao_ia(prof, resp):
    multiplas = resp.where(F.col("categoria").contains("ia_")).select(
        "id_respondente", "ano_pesquisa", "categoria", "item", "selecionado")
    indice = usuarios_ia(resp).select(
        "id_respondente", "ano_pesquisa", F.lit("indice_adocao").alias("categoria"),
        F.lit("Usa IA generativa no trabalho").alias("item"), F.col("usa_ia").alias("selecionado"))
    todas = multiplas.unionByName(indice)

    # Perguntas de resposta unica, respondidas por gestores: cada alternativa vira uma opcao 0/1
    for coluna, rotulos in ROTULOS_GESTOR.items():
        curto = F.col(coluna)
        for inicio, rotulo in rotulos:
            curto = F.when(F.col(coluna).startswith(inicio), rotulo).otherwise(curto)
        validas = prof.where(F.col(coluna).isNotNull()).withColumn(coluna, curto)
        alternativas = validas.select("ano_pesquisa", F.col(coluna).alias("item")).distinct()
        unica = (validas.select("id_respondente", "ano_pesquisa", F.col(coluna).alias("resposta"))
                 .join(alternativas, "ano_pesquisa")
                 .select("id_respondente", "ano_pesquisa", F.lit(coluna).alias("categoria"), "item",
                         (F.col("resposta") == F.col("item")).cast("int").alias("selecionado")))
        todas = todas.unionByName(unica)
    return adocao(todas, prof)


def impacto_ia(prof, resp):
    """Associacao entre uso de IA, salario e satisfacao. Nao prova causa e efeito."""
    base = (prof.where("salario_estimado IS NOT NULL")
            .join(usuarios_ia(resp).drop("ano_pesquisa"), "id_respondente")
            .where("forma_uso_ia IS NOT NULL"))
    return marcar_amostra(por_dimensao(base, ["senioridade", "atuacao"])
                          .groupBy("ano_pesquisa", "dimensao", "valor", "forma_uso_ia")
                          .agg(F.count("*").alias("respondentes"), *metricas_salario()[1:],
                               pct(F.col("satisfeito") == 1).alias("pct_satisfeitos")))


def construir_gold(prof, resp):
    prof = prof.where("vive_no_brasil = 1").cache()
    resp = resp.cache()
    return {
        "perfil_mercado": perfil_mercado(prof),
        "indicadores_segmento": indicadores_segmento(prof),
        "remuneracao_cruzada": remuneracao_cruzada(prof),
        "diversidade_genero": diversidade_genero(prof),
        "adocao_tecnologias": adocao_tecnologias(prof, resp),
        "adocao_ia": adocao_ia(prof, resp),
        "impacto_ia": impacto_ia(prof, resp),
    }


def main():
    from awsglue.utils import getResolvedOptions

    bucket = getResolvedOptions(sys.argv, ["BUCKET"])["BUCKET"]
    spark = SparkSession.builder.appName("silver_gold").enableHiveSupport().getOrCreate()

    silver, gold = "tech_challenge_silver", "tech_challenge_gold"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {gold} LOCATION 's3://{bucket}/gold/'")

    tabelas = construir_gold(spark.table(f"{silver}.profissionais"), spark.table(f"{silver}.respostas_multiplas"))
    for nome, df in tabelas.items():
        (df.coalesce(1).write.mode("overwrite").format("parquet")
           .option("path", f"s3://{bucket}/gold/{nome}/").saveAsTable(f"{gold}.{nome}"))
        linhas = spark.table(f"{gold}.{nome}").count()
        if linhas == 0:
            raise ValueError(f"Tabela {nome} ficou vazia")
        print(f"Tabela {gold}.{nome}: {linhas} linhas")


if __name__ == "__main__":
    main()
