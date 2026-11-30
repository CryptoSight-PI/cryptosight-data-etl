# from configenvironment import s3 , bucket_silver , bucket_gold
import mysql.connector
from dotenv import load_dotenv
import os
import requests
# import json
import datetime

# from concurrent.futures import ThreadPoolExecutor
# import pandas as pd

FUSO_LOCAL = "America/Sao_Paulo"
PREFIXO_GOLD = "/financeiro"
PENDENTES = []
TRABALHADORES = 16

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "database": os.getenv("DB_DATABASE")
}

def extrair_pagamentos(id_empresa, tempo):
    conexao = mysql.connector.connect(**DB_CONFIG)

    try:
        cursor = conexao.cursor()

        consulta = f"SELECT f.nome, u.nome, p.valor, p.categoria, p.data_hora_pagamento, f.id FROM pagamento p JOIN usuario u on p.id_usuario = u.id JOIN farm f on p.id_farm = f.id WHERE f.id_empresa = {id_empresa} && p.data_hora_pagamento >= DATE_SUB(CURDATE(), INTERVAL {tempo} DAY)"

        cursor.execute(consulta)
        pagamentos = cursor.fetchall()

        return pagamentos

    finally:
        if 'cursor' in locals():
            cursor.close()

        conexao.close()

def extrair_aluguel(id_empresa):
    conexao = mysql.connector.connect(**DB_CONFIG)

    try:
        cursor = conexao.cursor()

        consulta = f"SELECT id, aluguel, dia_pagamento_aluguel FROM farm WHERE id_empresa = {id_empresa}"

        cursor.execute(consulta)
        alugueis = cursor.fetchall()

        return alugueis

    finally:
        if 'cursor' in locals():
            cursor.close()

        conexao.close()

def extrair_rendimento(id_empresa, tempo):
    conexao = mysql.connector.connect(**DB_CONFIG)

    try:
        cursor = conexao.cursor()

        consulta = f"SELECT e.id_maquina, m.id_sessao, s.id_farm, round(avg(e.hashrate), 2), date(e.timestamp_medicao) FROM eficiencia_maquina e JOIN maquina m on e.id_maquina = m.id JOIN sessao s on m.id_sessao = s.id JOIN farm f on s.id_farm = f.id WHERE f.id_empresa = {id_empresa}  && date(e.timestamp_medicao) >= DATE_SUB(CURDATE(), INTERVAL {tempo} DAY) group by date(e.timestamp_medicao), e.id_maquina;"

        cursor.execute(consulta)
        hashrate = cursor.fetchall()

        dados_blockchain = requests.get("https://pro.startmining.io/api/market-summary").json()

        jsons = []
        for dados in hashrate:
            hash = (float(dados[3] * 86400) / (dados_blockchain["difficulty"] * (2**32))) * dados_blockchain["blockReward"]
            dados_preco = requests.get("https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=brl").json()
            brl = dados_preco['bitcoin']['brl']

            json = {
                "tipo": "rendimento",
                "maquina": dados[0],
                "sessao": dados[1],
                "farm": dados[2],
                "hashrate": float(dados[3]),
                "rendimento": hash*brl,
                "dia": dados[4]
            }

            jsons.append(json)

        return jsons
        
    finally:
        if 'cursor' in locals():
            cursor.close()

        conexao.close()

def juntarTudo(empresa_id, tempo):
    jsons = []

    listaGastos = []
    listaGanhos = []
    
    pagamentos = extrair_pagamentos(empresa_id, tempo)
    alugueis = extrair_aluguel(empresa_id)
    rendimentos = extrair_rendimento(empresa_id, tempo)
    for dado in pagamentos:
        json = {
            "tipo":"compra",
            "farm": dado[5],
            "nome_farm": dado[0],
            "responsavel":dado[1],
            "valor":dado[2],
            "categoria":dado[3],
            "data":dado[4]
        }
        listaGastos.append(json)

    for aluguel in alugueis:
        intervalo = tempo
        hoje = datetime.date.today()
        dias_validos = {(hoje - datetime.timedelta(days=i)).day for i in range(intervalo + 1)}
        while True:
            if intervalo < 7:
                break

            dias_validos = {(hoje - datetime.timedelta(days=i)).day for i in range(intervalo + 1)}
            if aluguel[2] in dias_validos:
                json = {
                    "tipo":"aluguel",
                    "farm": aluguel[0],
                    "aluguel": aluguel[1],
                    "diaPagamento": aluguel[2]
                }
                listaGastos.append(json)

            intervalo -= 30
    
    for rendimento in rendimentos:
        listaGanhos.append(rendimento)
    jsons.append(listaGastos)
    jsons.append(listaGanhos)
    return jsons

def montarKPIs(empresa_id, tempo):
    gastos = 0.0
    ganhos = 0.0
    hashs = 0.0
    contaHash = 0
    
    pagamentos = extrair_pagamentos(empresa_id, tempo)
    alugueis = extrair_aluguel(empresa_id)
    rendimentos = extrair_rendimento(empresa_id, tempo)
    for dado in pagamentos:
        gastos += dado[2]

    for aluguel in alugueis:
        intervalo = tempo
        hoje = datetime.date.today()
        dias_validos = {(hoje - datetime.timedelta(days=i)).day for i in range(intervalo + 1)}
        while True:
            if intervalo < 7:
                break

            dias_validos = {(hoje - datetime.timedelta(days=i)).day for i in range(intervalo + 1)}
            if aluguel[2] in dias_validos:
                gastos += aluguel[1]

            intervalo -= 30
    
    for rendimento in rendimentos:
        ganhos += rendimento["rendimento"]
        hashs += rendimento["hashrate"]
        contaHash += 1

    kpis = {"kpi":{
        "ganhos": ganhos,
        "gastos": gastos,
        "roi":((ganhos-gastos)/gastos)*100,
        "lucro": ganhos-gastos,
        "hashrate": hashs/contaHash
    }}
    return kpis

def montarJSON(empresa_id, tempo):
    dados = juntarTudo(empresa_id, tempo)
    farmsPassadas = []
    graficoRend = []
    graficoGasto = []
    jsons = []
    jsons.append(montarKPIs(empresa_id))

    for farm in dados:
        farmAtual = farm["farm"]
        dadosRend = []
        datasRend = []
        dadosGasto = []
        datasGasto = []
        if farmAtual not in farmsPassadas:
            for data in dados:
                dataAtual = datetime.date.data["data"]
                ganhosSessao = 0.0
                gastosSessao = 0.0
                for dado in data:
                    if dado["tipo"] == "rendimento" and datetime.date.dado["data"] == dataAtual:
                        ganhosSessao += dado["valor"]
            datasRend.append(dataAtual)
            dadosRend.append(ganhosSessao)
        farmsPassadas.append(farm["farm"])


# def processar(chave):
#     chave_gold = PREFIXO_GOLD + chave

#     try:
#         resposta = s3.get_object(Bucket=bucket_silver, Key=chave)
#         registro = json.loads(resposta["Body"].read().decode("utf-8"))

#         s3.put_object(
#             Bucket=bucket_gold,
#             Key=chave_gold,
#             Body=json.dumps(registro).encode("utf-8"),
#             ContentType="application/json",
#         )

#         return registro

#     except Exception as erro:
#         print(f"Erro em {chave}: {erro}")
#         return None

# def formatar_timestamp(timestamp):
#     return timestamp.tz_convert(FUSO_LOCAL).isoformat(timespec="seconds")

# def gravar_s3(chave, conteudo):
#     corpo = json.dumps({"gerado_em": formatar_timestamp(pd.Timestamp.now(tz="UTC")), "dados": conteudo}, ensure_ascii=False, default=float, indent=2)
#     PENDENTES.append((chave, corpo))

# def enviar_pendentes():
    # def enviar(item):
    #     s3.put_object(
    #         Bucket=bucket_gold,
    #         Key=item[0],
    #         Body=item[1],
    #         ContentType="application/json",
    #     )

    # with ThreadPoolExecutor(TRABALHADORES) as executor:
    #     list(executor.map(enviar, PENDENTES))

    # PENDENTES.clear()


# from trusted_to_curated import sanitizar_nome, ARQUIVOS
# from CURATED.utils import sanitizar_nome , ARQUIVOS
# from raw_to_trusted import buscar_empresa , particao

# def main(idempresa, dia):
#     nome_sanitizado = sanitizar_nome(buscar_empresa(idempresa))
#     prefixo_silver = f"{idempresa}/{particao(dia)}/"

#     paginator = s3.get_paginator("list_objects_v2")
#     page_iterator = paginator.paginate(Bucket=bucket_silver, Prefix=prefixo_silver)

#     for page in page_iterator:

#         if 'Contents' in page:

#             for i in page['Contents']:

#                 key = i["Key"]
#                 nome_arquivo = key.rsplit("/", 1)[-1]

#                 conteudo = s3.get_object(Bucket=bucket_silver, Key=key)["Body"].read()

#                 chave_destino = f"{idempresa}/{nome_sanitizado}/financeiro/{particao(dia)}/{nome_arquivo}"

#                 content_type = "application/json" if nome_arquivo.endswith(".json") else "text/csv"

#                 s3.put_object(
#                     Bucket=bucket_gold,
#                     Key=chave_destino,
#                     Body=conteudo,
#                     ContentType=content_type,
#                 ) 
#     print("teste")