"""Conta graficos e aponta celulas com erro em um notebook executado. Uso: conferir_notebook.py arquivo.ipynb"""
import re
import sys

import nbformat

ERRO = re.compile(r"Traceback|Exception encountered|^\w*(Error|Exception)\b", re.MULTILINE)

graficos, sem_execucao, erros = 0, 0, []
for celula in nbformat.read(sys.argv[1], as_version=4).cells:
    if celula.cell_type != "code":
        continue
    sem_execucao += celula.get("execution_count") is None
    for saida in celula.outputs:
        graficos += "image/png" in saida.get("data", {})
        texto = str(saida.get("text", ""))
        if saida.output_type == "error" or ERRO.search(texto):
            erros.append((celula.id, (texto or str(saida.get("evalue", "")))[:300]))

print(f"Graficos salvos no notebook: {graficos}")
print(f"Celulas com erro: {len(erros)}")
for identificador, mensagem in erros:
    print(f"  {identificador}: {mensagem}")
if sem_execucao:
    print(f"Celulas nao executadas: {sem_execucao}")
sys.exit(1 if erros or sem_execucao else 0)
