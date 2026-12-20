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
  perfil_grupos         Pessoas com deficiencia, faixas de idade e setores: carreira e condicoes de trabalho
  comparacao_salarial   Salario em relacao a profissionais equivalentes (mesma senioridade e experiencia)
  formacao_experiencia  Salario por nivel de ensino e tempo de experiencia
  percepcao_carreira    Quem sente a carreira prejudicada e em quais aspectos
  atracao_retencao      Criterios para escolher emprego, insatisfacao, retorno ao presencial, desafios dos gestores
  maturidade_dados      Data Lake, Data Warehouse e tamanho do time de dados
  entrada_mercado       Quem busca entrar na area: objetivo, vaga buscada, tempo e dificuldades

Regras comuns:
  - So entram respondentes que vivem no Brasil (foco no mercado brasileiro).
  - Percentuais sao calculados sobre quem respondeu a pergunta.
  - Salarios sao estimativas pelo ponto medio da faixa informada.
  - amostra_pequena = true quando ha menos de 30 respondentes: nao tirar conclusoes.
"""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import Window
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

# Perguntas de resposta unica tratadas como opcoes -> (inicio do texto, rotulo curto)
ROTULOS_RESPOSTA_UNICA = {
    "atitude_retorno_presencial": [
        ("Vou aceitar", "Aceitaria voltar ao presencial"),
        ("Vou procurar outra oportunidade no modelo híbrido", "Buscaria vaga híbrida ou remota"),
        ("Vou procurar outra oportunidade no modelo 100% remoto", "Buscaria vaga 100% remota"),
    ],
    "objetivo_area_dados": [
        ("Migração de carreira", "Migração de carreira"),
        ("Preparação profissional", "Preparação para atuar no futuro"),
        ("Primeiro emprego", "Primeiro emprego"),
        ("Apenas conhecimentos", "Só conhecimento, sem atuar na área"),
    ],
    "experiencia_processos_seletivos": [
        ("Ainda não me candidatei", "Ainda não se candidatou"),
        ("Já me candidatei, mas nunca", "Candidatou-se, mas nunca foi chamado"),
        ("Já participei de 1 a 3", "1 a 3 entrevistas, sem contratação"),
        ("Participei de mais de 3 entrevistas, mas", "Mais de 3 entrevistas, sem contratação"),
    ],
}
# Respostas digitadas pela propria pessoa (campo "outro") nao entram nas perguntas acima
SO_OPCOES_DO_QUESTIONARIO = ["objetivo_area_dados", "experiencia_processos_seletivos"]

# Comparacao com profissionais equivalentes: dimensao -> caracteristicas que os pares compartilham
COMPARACOES = {
    "setor": ["senioridade", "experiencia_dados"],
    "pcd": ["senioridade", "experiencia_dados"],
    "genero": ["senioridade", "experiencia_dados"],
    "regiao": ["senioridade", "experiencia_dados"],
    "nivel_ensino": ["experiencia_dados"],
    "area_formacao": ["experiencia_dados"],
    "experiencia_dados": ["nivel_ensino"],
    "faixa_idade": ["experiencia_dados"],
}
FAIXAS_EXPERIENCIA = {
    "Não tenho experiência na área de dados": "Até 2 anos", "Menos de 1 ano": "Até 2 anos",
    "de 1 a 2 anos": "Até 2 anos", "de 3 a 4 anos": "3 a 6 anos", "de 5 a 6 anos": "3 a 6 anos",
    "de 7 a 10 anos": "7 anos ou mais", "Mais de 10 anos": "7 anos ou mais",
}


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
    base = por_dimensao(prof, ["senioridade", "cargo", "cargo_gestor", "atuacao", "regiao", "setor", "faixa_idade"])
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


def resposta_unica(prof, coluna, rotulos=None, so_opcoes=False):
    """Pergunta de resposta unica no mesmo formato das multiplas: cada alternativa vira uma opcao 0/1.
    rotulos: (inicio do texto, rotulo curto). so_opcoes: descarta respostas digitadas pela pessoa."""
    curto = F.lit(None).cast("string") if so_opcoes else F.col(coluna).cast("string")
    for inicio, rotulo in rotulos or []:
        curto = F.when(F.col(coluna).startswith(inicio), rotulo).otherwise(curto)
    validas = prof.withColumn(coluna, curto).where(F.col(coluna).isNotNull())
    alternativas = validas.select("ano_pesquisa", F.col(coluna).alias("item")).distinct()
    return (validas.select("id_respondente", "ano_pesquisa", F.col(coluna).alias("resposta"))
            .join(alternativas, "ano_pesquisa")
            .select("id_respondente", "ano_pesquisa", F.lit(coluna).alias("categoria"), "item",
                    (F.col("resposta") == F.col("item")).cast("int").alias("selecionado")))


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

    # Perguntas de resposta unica, respondidas por gestores
    for coluna, rotulos in ROTULOS_GESTOR.items():
        todas = todas.unionByName(resposta_unica(prof, coluna, rotulos))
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


def perfil_grupos(prof):
    """Carreira e condicoes de trabalho de pessoas com deficiencia, faixas de idade e setores.
    Inclui quem nao tem salario (desempregados, estudantes), ao contrario de indicadores_segmento."""
    base = por_dimensao(prof.withColumn("deficiencia", F.when(F.col("pcd") == "Sim", "PcD")
                                        .when(F.col("pcd") == "Não", "Sem deficiência")),
                        ["deficiencia", "faixa_idade", "setor", "senioridade"])
    situacao, sen = F.col("situacao_trabalho"), F.col("senioridade")
    return marcar_amostra(base.groupBy("ano_pesquisa", "dimensao", "valor").agg(
        F.count("*").alias("respondentes"),
        pct(F.when(F.col("pcd").isin("Sim", "Não"), F.col("pcd") == "Sim")).alias("pct_pcd"),
        pct(F.col("genero") == "Feminino").alias("pct_mulheres"),
        pct(sen == "Júnior").alias("pct_junior"),
        pct(sen == "Gestor").alias("pct_gestores"),
        pct(F.col("experiencia_dados").isin(*[k for k, v in FAIXAS_EXPERIENCIA.items() if v == "Até 2 anos"]))
            .alias("pct_ate_2_anos_em_dados"),
        pct(situacao.startswith("Desempregado")).alias("pct_desempregados"),
        pct(situacao == "Empregado (CLT)").alias("pct_clt"),
        pct(situacao.startswith("Empreendedor")).alias("pct_pj"),
        pct(F.col("satisfeito") == 1).alias("pct_satisfeitos"),
        pct(F.col("planos_mudar_emprego").startswith("Estou em busca")).alias("pct_buscando_emprego"),
        pct(F.col("modelo_trabalho_ideal") == "Remoto").alias("pct_prefere_remoto"),
    ))


def comparacao_salarial(prof):
    """Quanto cada grupo ganha a mais (positivo) ou a menos (negativo) que profissionais equivalentes,
    isto e, com as mesmas caracteristicas listadas em 'pares'. Media de salario / media dos pares."""
    sal = prof.where("salario_estimado IS NOT NULL")
    partes = []
    for dimensao, controles in COMPARACOES.items():
        pares = Window.partitionBy("ano_pesquisa", *controles)
        d = (sal.where(F.col(dimensao).isNotNull())
                .where(" AND ".join(f"{c} IS NOT NULL" for c in controles))
                .withColumn("razao", F.col("salario_estimado") / F.avg("salario_estimado").over(pares)))
        partes.append(d.groupBy("ano_pesquisa", F.col(dimensao).alias("valor")).agg(
            F.count("*").alias("respondentes"),
            F.round(F.avg("salario_estimado"), 0).alias("salario_medio_estimado"),
            F.round((F.avg("razao") - 1) * 100, 1).alias("diferenca_vs_pares_pct"),
        ).select("ano_pesquisa", F.lit(dimensao).alias("dimensao"), "valor",
                 F.lit(" e ".join(controles)).alias("pares"), "respondentes",
                 "salario_medio_estimado", "diferenca_vs_pares_pct"))
    resultado = partes[0]
    for p in partes[1:]:
        resultado = resultado.unionByName(p)
    return marcar_amostra(resultado)


def formacao_experiencia(prof):
    faixa = F.lit(None).cast("string")
    for origem, destino in FAIXAS_EXPERIENCIA.items():
        faixa = F.when(F.col("experiencia_dados") == origem, destino).otherwise(faixa)
    base = (prof.where("salario_estimado IS NOT NULL AND nivel_ensino IS NOT NULL")
                .withColumn("faixa_experiencia", faixa).where("faixa_experiencia IS NOT NULL"))
    return marcar_amostra(base.groupBy("ano_pesquisa", "nivel_ensino", "faixa_experiencia").agg(
        F.count("*").alias("respondentes"), *metricas_salario()[1:]))


def percepcao_carreira(prof, resp):
    """Quem acredita que a carreira foi prejudicada por raca, genero ou deficiencia, e em quais aspectos.
    Grupos: todos, pessoas com deficiencia e mulheres. Os aspectos de cada grupo consideram so quem
    apontou o proprio grupo como motivo (deficiencia para PcD, genero para mulheres)."""
    motivo = resp.where("categoria = 'carreira_prejudicada'")

    def marcou(trecho):
        return F.max(F.when(F.col("item").contains(trecho), F.col("selecionado"))) == 1

    pessoa = (prof.select("id_respondente", "pcd", "genero")
              .join(motivo.groupBy("id_respondente").agg(marcou("PCD").alias("por_pcd"),
                                                         marcou("gênero").alias("por_genero")),
                    "id_respondente", "left"))
    grupos = F.array(
        F.struct(F.lit("Todos").alias("grupo"), F.lit(True).alias("no_grupo"), F.lit(True).alias("no_aspecto")),
        F.struct(F.lit("PcD").alias("grupo"), (F.col("pcd") == "Sim").alias("no_grupo"),
                 F.coalesce(F.col("por_pcd"), F.lit(False)).alias("no_aspecto")),
        F.struct(F.lit("Mulheres").alias("grupo"), (F.col("genero") == "Feminino").alias("no_grupo"),
                 F.coalesce(F.col("por_genero"), F.lit(False)).alias("no_aspecto")),
    )
    base = (resp.where(F.col("categoria").isin("carreira_prejudicada", "aspecto_prejudicado"))
                .join(pessoa, "id_respondente")
                .withColumn("g", F.explode(grupos))
                .where("g.no_grupo AND (categoria = 'carreira_prejudicada' OR g.no_aspecto)"))
    return marcar_amostra(base.groupBy("ano_pesquisa", F.col("g.grupo").alias("grupo"), "categoria", "item").agg(
        F.count("*").alias("respondentes"),
        F.sum("selecionado").alias("selecionaram"),
        pct(F.col("selecionado") == 1).alias("percentual")))


def atracao_retencao(prof, resp):
    multiplas = resp.where(F.col("categoria").isin("criterio_emprego", "motivo_insatisfacao", "desafio_gestor"))
    retorno = resposta_unica(prof, "atitude_retorno_presencial", ROTULOS_RESPOSTA_UNICA["atitude_retorno_presencial"])
    return adocao(multiplas.unionByName(retorno), prof)


def maturidade_dados(prof, resp):
    """Perguntas feitas a engenheiros de dados (Data Lake e Data Warehouse) e a gestores (tamanho do time)."""
    sim_nao = prof
    for c in ["possui_data_lake", "possui_data_warehouse"]:
        sim_nao = sim_nao.withColumn(c, F.when(F.col(c) == 1, "Sim").when(F.col(c) == 0, "Não"))
    todas = None
    for coluna in ["possui_data_lake", "possui_data_warehouse", "tamanho_time_dados"]:
        r = resposta_unica(sim_nao, coluna)
        todas = r if todas is None else todas.unionByName(r)
    return adocao(todas, prof)


def entrada_mercado(prof, resp):
    """Perguntas feitas a quem ainda busca a primeira vaga ou a migracao para a area de dados."""
    todas = None
    for coluna in ["objetivo_area_dados", "oportunidade_buscada", "tempo_busca_emprego",
                   "experiencia_processos_seletivos"]:
        r = resposta_unica(prof, coluna, ROTULOS_RESPOSTA_UNICA.get(coluna),
                           so_opcoes=coluna in SO_OPCOES_DO_QUESTIONARIO)
        todas = r if todas is None else todas.unionByName(r)
    return adocao(todas, prof)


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
        "perfil_grupos": perfil_grupos(prof),
        "comparacao_salarial": comparacao_salarial(prof),
        "formacao_experiencia": formacao_experiencia(prof),
        "percepcao_carreira": percepcao_carreira(prof, resp),
        "atracao_retencao": atracao_retencao(prof, resp),
        "maturidade_dados": maturidade_dados(prof, resp),
        "entrada_mercado": entrada_mercado(prof, resp),
    }


def main():
    from awsglue.utils import getResolvedOptions

    bucket = getResolvedOptions(sys.argv, ["BUCKET"])["BUCKET"]
    spark = SparkSession.builder.appName("silver_gold").enableHiveSupport().getOrCreate()

    silver, gold = "state_of_data_silver", "state_of_data_gold"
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
