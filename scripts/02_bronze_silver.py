"""
Etapa 2 - Glue Job (PySpark): Bronze -> Silver

Le os CSVs das 3 pesquisas State of Data Brasil, padroniza e grava em Parquet,
catalogando 2 tabelas no Glue Data Catalog:

  profissionais       1 linha por respondente (perfil, cargo, salario, modelo de trabalho...)
  respostas_multiplas 1 linha por respondente x opcao das perguntas de multipla escolha
                      (linguagens, bancos, cloud, BI, IA, criterios para escolher emprego,
                      motivos de insatisfacao, desafios dos gestores e carreira prejudicada).
                      selecionado = 1 ou 0.
                      Quem nao recebeu a pergunta nao aparece, entao
                      AVG(selecionado) e a taxa de adocao entre quem respondeu.
"""
import re
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ANOS = [2023, 2024, 2025]

# ---------------------------------------------------------------------------
# 1. Mapeamento: nome padronizado -> codigo da pergunta
#    A letra de algumas perguntas muda entre os anos, por isso ha excecoes.
# ---------------------------------------------------------------------------
COLUNAS = {
    "idade": "1.a", "faixa_idade": "1.a.1", "genero": "1.b", "cor_raca": "1.c",
    "pcd": "1.d", "vive_no_brasil": "1.g", "uf": "1.i.1", "regiao": "1.i.2",
    "nivel_ensino": "1.l", "area_formacao": "1.m", "situacao_trabalho": "2.a",
    "setor": "2.b", "numero_funcionarios": "2.c", "gestor": "2.d",
    "cargo_gestor": "2.e", "cargo": "2.f", "nivel": "2.g", "faixa_salarial": "2.h",
    "experiencia_dados": "2.i", "experiencia_ti": "2.j", "satisfeito": "2.k",
    "entrevistas_6m": "2.m", "planos_mudar_emprego": "2.n", "layoff": "2.q",
    "modelo_trabalho_atual": "2.r", "modelo_trabalho_ideal": "2.s",
    "atitude_retorno_presencial": "2.t", "prioridade_ia_empresa": "3.e",
    "tamanho_time_dados": "3.a", "funcao_atuacao": "4.a", "atuacao": "4.a.1",
    # Quem busca entrar na area (bloco 5) e maturidade de dados (bloco 6, engenharia)
    "objetivo_area_dados": "5.a", "oportunidade_buscada": "5.b",
    "tempo_busca_emprego": "5.c", "experiencia_processos_seletivos": "5.d",
    "possui_data_lake": "6.c", "possui_data_warehouse": "6.e",
}
COLUNAS_EXCECOES = {
    2025: {"layoff": "2.p", "modelo_trabalho_atual": "2.q",
           "modelo_trabalho_ideal": "2.r", "atitude_retorno_presencial": "2.s"},
}
# Pergunta que so existe em 2025
SO_2025 = {"resultado_ia_empresa": "3.g"}

# Perguntas de multipla escolha: categoria -> codigo
MULTIPLAS = {
    "linguagem": "4.d", "banco_dados": "4.g", "cloud": "4.h", "ferramenta_bi": "4.j",
    "uso_ia_empresa": "4.l", "uso_ia_profissional": "4.m",
    "uso_ia_empresa_gestor": "3.f", "barreira_ia_gestor": "3.g",
    "carreira_prejudicada": "1.e", "aspecto_prejudicado": "1.f",
    "motivo_insatisfacao": "2.l", "criterio_emprego": "2.o", "desafio_gestor": "3.d",
}
MULTIPLAS_EXCECOES = {
    2025: {"linguagem": "4.c", "banco_dados": "4.d", "cloud": "4.e", "ferramenta_bi": "4.g",
           "uso_ia_empresa": "4.i", "uso_ia_profissional": "4.j", "barreira_ia_gestor": "3.h"},
}
# Opcoes com redacao diferente entre os anos
ITENS_PADRAO = {
    "Não utilizo nenhuma linguagem": "Não utilizo nenhuma das linguagens listadas",
    "AI Generativa e LLMs para melhorar produtos externos":
        "AI Generativa e LLMs para melhorar produtos externos para os clientes finais",
    # 2023 usa outra redacao; padronizada com os textos de 2024 e 2025
    "Experiencia prejudicada devido a minha Cor Raça Etnia": "Sim, devido a minha Cor/Raça/Etnia",
    "Experiencia prejudicada devido a minha identidade de gênero": "Sim, devido a minha identidade de gênero",
    "Experiencia prejudicada devido ao fato de ser PCD": "Sim, devido ao fato de ser PCD",
    "Atenção dada diante das minhas opiniões e ideias": "Atenção dada pelas pessoas diante das minhas opiniões e ideias",
    "Relação com outros membros da empresa, em momentos de trabalho":
        "Relação com outras pessoas da empresa, em momentos de trabalho",
    "Relação com outros membros da empresa, em momentos de integração e outros momentos fora do trabalho":
        "Relação com outras pessoas da empresa, em momentos de integração e outros momentos fora do trabalho",
    "Oportunidade de aprendizado e trabalhar com referências na área":
        "Oportunidade de aprendizado e trabalhar com referências",
    "Plano de carreira e oportunidades de crescimento profissional":
        "Plano de carreira e oportunidades de crescimento",
    # Motivos de insatisfacao: 2023 tinha 7 opcoes, com outra redacao
    "Falta de oportunidade de crescimento no emprego atual": "Oportunidades de crescimento",
    "Salário atual não corresponde ao mercado": "Remuneração/Salário",
    "Não tenho uma boa relação com meu líder/gestor": "Relação com os gestores e líderes",
    "Gostaria de trabalhar em em outra área de atuação": "Gostaria de trabalhar em outra área",
    "Gostaria de receber mais benefícios": "Benefícios",
    "O clima de trabalho/ambiente não é bom": "Ambiente e clima de trabalho",
    "Falta de maturidade analítica na empresa": "Maturidade da empresa em termos de tecnologia e dados",
    # Desafios dos gestores: em 2023 as opcoes tem letra no inicio e frase completa
    "a Contratar novos talentos.": "Contratar talentos",
    "b Reter talentos.": "Reter talentos",
    "c Convencer a empresa a aumentar os investimentos na área de dados.":
        "Convencer a empresa a aumentar investimentos",
    "d Gestão de equipes no ambiente remoto.": "Gestão de equipes no ambiente remoto",
    "e Gestão de projetos envolvendo áreas multidisciplinares da empresa.":
        "Gestão de projetos envolvendo áreas multidisciplinares",
    "f Organizar as informações e garantir a qualidade e confiabilidade.":
        "Organizar as informações com qualidade e confiabilidade",
    "g Conseguir processar e armazenar um alto volume de dados.":
        "Processar e armazenar um alto volume de dados",
    "h Conseguir gerar valor para as áreas de negócios através de estudos e experimentos.":
        "Gerar valor para as áreas de negócios",
    "i Desenvolver e manter modelos Machine Learning em produção.":
        "Desenvolver e manter modelos Machine Learning em produção",
    "j Gerenciar a expectativa das áreas de negócio em relação as entregas das equipes de dados.":
        "Gerenciar a expectativa das áreas",
    "k Garantir a manutenção dos projetos e modelos em produção, em meio ao crescimento da empresa.":
        "Garantir a manutenção dos projetos e modelos em produção",
    "Conseguir levar inovação para a empresa através dos dados.": "Conseguir levar inovação para a empresa",
    "Garantir retorno do investimento (ROI) em projetos de dados.": "Garantir (ROI) em projetos de dados",
    "Dividir o tempo entre entregas técnicas e gestão.": "Dividir o tempo entre entregas técnicas e gestão",
}

# Nas perguntas de tecnologia as colunas 0/1 da fonte tem erros:
#   - cloud 2023: rotulos de AWS, Azure e GCP trocados entre si
#   - "Java" tambem conta JavaScript; "Looker" tambem conta Looker Studio
#   - "nao utilizo linguagem" zerada em 2024
# Por isso, nestas categorias, usamos o texto original da resposta.
CATEGORIAS_PELO_TEXTO = ["linguagem", "banco_dados", "cloud", "ferramenta_bi"]
# opcao -> outras formas como ela aparece no texto da resposta
SINONIMOS_TEXTO = {
    "Não utilizo nenhuma das linguagens listadas": ["Não utilizo linguagem de programação no trabalho"],
    "ElasticSearch": ["Elasticsearch"],
    "Looker Studio(Google Data Studio)": ["Looker Studio (antigo Google Data Studio)"],
}

# ---------------------------------------------------------------------------
# 2. Padronizacao de valores
# ---------------------------------------------------------------------------
# faixa -> (ordem, ponto medio em R$). Faixas abertas usam o proprio limite.
SALARIOS = {
    "Menos de R$ 1.000/mês": (1, 1000.0),
    "de R$ 1.001/mês a R$ 2.000/mês": (2, 1500.0),
    "de R$ 2.001/mês a R$ 3.000/mês": (3, 2500.0),
    "de R$ 3.001/mês a R$ 4.000/mês": (4, 3500.0),
    "de R$ 4.001/mês a R$ 6.000/mês": (5, 5000.0),
    "de R$ 6.001/mês a R$ 8.000/mês": (6, 7000.0),
    "de R$ 8.001/mês a R$ 12.000/mês": (7, 10000.0),
    "de R$ 12.001/mês a R$ 16.000/mês": (8, 14000.0),
    "de R$ 16.001/mês a R$ 20.000/mês": (9, 18000.0),
    "de R$ 20.001/mês a R$ 25.000/mês": (10, 22500.0),
    "de R$ 25.001/mês a R$ 30.000/mês": (11, 27500.0),
    "de R$ 30.001/mês a R$ 40.000/mês": (12, 35000.0),
    "Acima de R$ 40.001/mês": (13, 40001.0),
}

CORRECOES = {
    # Erros de digitacao na fonte
    "faixa_salarial": {
        "de R$ 101/mês a R$ 2.000/mês": "de R$ 1.001/mês a R$ 2.000/mês",
        "de R$ 25.001/mês a R$ 3000/mês": "de R$ 25.001/mês a R$ 30.000/mês",
    },
    "numero_funcionarios": {"de 501 a 100": "de 501 a 1.000"},
    # 2023 tem "4 a 6" e "5 a 6"; os outros anos so "5 a 6"
    "experiencia_dados": {"de 4 a 6 anos": "de 5 a 6 anos"},
    "experiencia_ti": {
        "Não tive experiência na área de TI/Engenharia de Software antes de começar a trabalhar na área de dados":
            "Sem experiência em TI",
    },
    "entrevistas_6m": {
        "Sim, fiz entrevistas mas não fui aprovado":
            "Sim, fiz entrevistas mas não fui aprovado (ou ainda aguardo resposta)",
    },
    # 2023 tinha engenheiro e arquiteto na mesma opcao; unificado nos 3 anos
    "cargo": {
        "Engenheiro de Dados/Arquiteto de Dados/Data Engineer/Data Architect": "Engenheiro/Arquiteto de Dados",
        "Engenheiro de Dados/Data Engineer/Data Architect": "Engenheiro/Arquiteto de Dados",
        "Arquiteto de Dados/Data Architect": "Engenheiro/Arquiteto de Dados",
    },
    "oportunidade_buscada": {
        "Engenheiro de Dados/Arquiteto de Dados/Data Engineer/Data Architect": "Engenheiro/Arquiteto de Dados",
        "Engenheiro de Machine Learning/ML Engineer": "Engenheiro de Machine Learning/ML Engineer/AI Engineer",
    },
    "area_formacao": {
        "Ciências Sociais": "Marketing / Publicidade / Comunicação / Jornalismo / Ciências Sociais",
        "Marketing / Publicidade / Comunicação / Jornalismo":
            "Marketing / Publicidade / Comunicação / Jornalismo / Ciências Sociais",
        "Outras Engenharias (não incluir engenharia de software ou TI)": "Outras Engenharias",
    },
}


def codigo_e_texto(cabecalho):
    """('P4_d_1 ', 'SQL') ou 4.d.1_SQL  ->  ('4.d.1', 'SQL')"""
    m = re.match(r"^\('P(\d+)_([a-z])(?:_(\d+))?\s*',\s*['\"](.*)['\"]\)$", cabecalho)
    if not m:
        m = re.match(r"^(\d+)\.([a-z])(?:\.(\d+))?[_ ](.*)$", cabecalho)
    if not m:
        return None, None
    return ".".join(p for p in m.groups()[:3] if p), m.group(4).strip()


def booleano(coluna):
    """2023 e 2025 usam 1/0; 2024 usa TRUE/FALSE em parte das colunas."""
    v = F.upper(F.trim(coluna))
    return F.when(v.isin("1", "1.0", "TRUE"), 1).when(v.isin("0", "0.0", "FALSE"), 0)


def corrigir(coluna, mapa):
    expr = coluna
    for errado, certo in mapa.items():
        expr = F.when(coluna == errado, certo).otherwise(expr)
    return expr


def ler_bronze(spark, caminho, ano):
    """Le o CSV original. Devolve o DataFrame (colunas c0, c1...) e o indice codigo -> (coluna, texto)."""
    df = (spark.read.option("header", True).option("quote", '"').option("escape", '"')
          .option("encoding", "UTF-8").csv(caminho))
    indice = {}
    for i, nome in enumerate(df.columns):
        codigo, texto = codigo_e_texto(nome)
        if codigo:
            indice[codigo] = (f"c{i}", texto)
    df = df.toDF(*[f"c{i}" for i in range(len(df.columns))])
    # c0 e o identificador do respondente; remove envios duplicados
    df = df.dropDuplicates(["c0"]).withColumn("id_respondente", F.concat_ws("_", F.lit(str(ano)), "c0"))
    return df, indice


def montar_profissionais(df, indice, ano):
    codigos = {**COLUNAS, **COLUNAS_EXCECOES.get(ano, {})}
    if ano == 2025:
        codigos.update(SO_2025)

    selecao = [F.col("id_respondente")]
    for nome, codigo in codigos.items():
        if codigo not in indice:
            raise ValueError(f"Pergunta {codigo} ({nome}) nao encontrada na base de {ano}")
        valor = F.trim(F.col(indice[codigo][0]))
        valor = F.when(valor != "", valor)  # vazio vira nulo
        selecao.append(corrigir(valor, CORRECOES.get(nome, {})).alias(nome))
    df = df.select(*selecao)
    if ano != 2025:
        df = df.withColumn("resultado_ia_empresa", F.lit(None).cast("string"))

    df = df.withColumn("idade", F.col("idade").cast("int"))
    for c in ["vive_no_brasil", "gestor", "satisfeito", "possui_data_lake", "possui_data_warehouse"]:
        df = df.withColumn(c, booleano(F.col(c)))

    # Nomes curtos para os modelos de trabalho
    for c in ["modelo_trabalho_atual", "modelo_trabalho_ideal"]:
        df = df.withColumn(c, F.when(F.col(c).contains("presencial") & F.col(c).contains("100%"), "Presencial")
                           .when(F.col(c).contains("100% remoto"), "Remoto")
                           .when(F.col(c).contains("dias fixos"), "Híbrido com dias fixos")
                           .when(F.col(c).contains("flexível"), "Híbrido flexível"))

    # Na base de 2025 os cientistas de dados vieram como "Outra atuação";
    # a resposta original (funcao_atuacao) permite recuperar a classificacao
    df = df.withColumn("atuacao", F.when(F.col("funcao_atuacao").contains("Ciência de Dados"), "Ciência de Dados")
                       .otherwise(F.col("atuacao"))).drop("funcao_atuacao")

    # Gestores nao respondem o nivel (junior/pleno/senior)
    df = df.withColumn("senioridade", F.when(F.col("gestor") == 1, "Gestor").otherwise(F.col("nivel")))

    ordem, medio = F.lit(None).cast("int"), F.lit(None).cast("double")
    for faixa, (o, m) in SALARIOS.items():
        ordem = F.when(F.col("faixa_salarial") == faixa, F.lit(o)).otherwise(ordem)
        medio = F.when(F.col("faixa_salarial") == faixa, F.lit(m)).otherwise(medio)
    return (df.withColumn("faixa_salarial_ordem", ordem)
              .withColumn("salario_estimado", medio)
              .withColumn("ano_pesquisa", F.lit(ano)))


def montar_respostas_multiplas(df, indice, ano):
    codigos = {**MULTIPLAS, **MULTIPLAS_EXCECOES.get(ano, {})}
    opcoes = []
    for categoria, codigo in codigos.items():
        itens = [(c, t) for k, (c, t) in indice.items() if k.startswith(codigo + ".")]
        if not itens:
            raise ValueError(f"Opcoes da pergunta {codigo} ({categoria}) nao encontradas em {ano}")
        resposta = F.col(indice[codigo][0])
        for coluna, texto in itens:
            item = ITENS_PADRAO.get(texto, texto)
            if categoria in CATEGORIAS_PELO_TEXTO:
                formas = F.array(*[F.lit(x) for x in [item] + SINONIMOS_TEXTO.get(item, [])])
                escolhidas = F.split(F.trim(resposta), r",\s*")
                selecionado = F.when(F.trim(resposta) != "", F.arrays_overlap(escolhidas, formas).cast("int"))
            else:
                selecionado = booleano(F.col(coluna))
            opcoes.append(F.struct(F.lit(categoria).alias("categoria"), F.lit(item).alias("item"),
                                   selecionado.alias("selecionado")))
    return (df.select("id_respondente", F.explode(F.array(*opcoes)).alias("o"))
              .select("id_respondente", "o.categoria", "o.item", "o.selecionado")
              .where(F.col("selecionado").isNotNull())
              .withColumn("ano_pesquisa", F.lit(ano)))


def transformar(spark, base_bronze):
    prof, resp = None, None
    for ano in ANOS:
        df, indice = ler_bronze(spark, f"{base_bronze}/ano_pesquisa={ano}/", ano)
        p = montar_profissionais(df, indice, ano)
        r = montar_respostas_multiplas(df, indice, ano)
        prof = p if prof is None else prof.unionByName(p)
        resp = r if resp is None else resp.unionByName(r)
    return prof, resp


def validar(prof):
    """Interrompe o job se algo essencial estiver errado."""
    total, unicos = prof.count(), prof.select("id_respondente").distinct().count()
    if total != unicos:
        raise ValueError(f"Respondentes duplicados: {total} linhas, {unicos} unicos")
    sem_faixa = prof.where("faixa_salarial IS NOT NULL AND faixa_salarial_ordem IS NULL").count()
    if sem_faixa:
        raise ValueError(f"{sem_faixa} linhas com faixa salarial nao reconhecida")
    prof.groupBy("ano_pesquisa").count().orderBy("ano_pesquisa").show()


def main():
    from awsglue.utils import getResolvedOptions

    bucket = getResolvedOptions(sys.argv, ["BUCKET"])["BUCKET"]
    spark = SparkSession.builder.appName("bronze_silver").enableHiveSupport().getOrCreate()

    prof, resp = transformar(spark, f"s3://{bucket}/bronze/state_of_data")
    prof.cache()
    validar(prof)

    banco = "state_of_data_silver"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {banco} LOCATION 's3://{bucket}/silver/'")
    for nome, df in {"profissionais": prof, "respostas_multiplas": resp}.items():
        (df.coalesce(1).write.mode("overwrite").format("parquet").partitionBy("ano_pesquisa")
           .option("path", f"s3://{bucket}/silver/{nome}/").saveAsTable(f"{banco}.{nome}"))
        print(f"Tabela {banco}.{nome} gravada e catalogada")


if __name__ == "__main__":
    main()
