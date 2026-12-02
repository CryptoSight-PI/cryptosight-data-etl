
import io
import re
from datetime import date
from urllib.parse import unquote_plus
from concurrent.futures import ThreadPoolExecutor
import pandas as pd

from configenvironment import s3, bucket_silver, bucket_gold, cursor, garantir_conexao

FUSO_LOCAL = "America/Sao_Paulo"


def particao(dia):
    return f"{dia:%Y/%m/%d}"


def normalizar_mac(mac):
    return str(mac).strip().lower().replace("-", ":")


def buscar_empresa(id_empresa):
    cursor.execute(
        "SELECT id, razao_social, nome_fantasia FROM empresa WHERE id = %s",
        (id_empresa,),
    )
    empresa = cursor.fetchone()

    if empresa is None:
        raise ValueError(f"Nenhuma empresa encontrada com ID {id_empresa}")

    nome_empresa = empresa[2] or empresa[1]

    if not nome_empresa:
        raise ValueError(f"A empresa {id_empresa} não tem nome cadastrado")

    return nome_empresa


def sanitizar_nome(nome_empresa):
    nome = re.sub(r'[<>:"/\\|?*]', "_", nome_empresa).strip(" .")

    if not nome:
        raise ValueError("Nome inválido para a empresa.")

    return nome


def buscar_maquinas_empresa(idempresa):
    cursor.execute(
        """
        select m.mac_address, m.id, s.id_farm
        from maquina m
        join sessao s on s.id = m.id_sessao
        join farm f on f.id = s.id_farm
        where f.id_empresa = %s
        """,
        (idempresa,),
    )

    maquinas = {}
    for mac, id_maquina, id_farm in cursor.fetchall():
        maquinas[normalizar_mac(mac)] = {
            "id_farm": id_farm,
            "id_maquina": id_maquina
        }

    return maquinas

def ler_csv_s3(key):
    conteudo = s3.get_object(
        Bucket=bucket_silver,
        Key=key
    )["Body"].read()

    return pd.read_csv(
        io.BytesIO(conteudo),
        sep=";"
    )




def main(idempresa, dia):

    nome_sanitizado = sanitizar_nome(buscar_empresa(idempresa))

    prefixo_silver = f"{idempresa}/{particao(dia)}/"

    maquinas = buscar_maquinas_empresa(idempresa)

    if not maquinas:
        print(f"Nenhuma máquina encontrada para empresa {idempresa}.")
        return

    paginator = s3.get_paginator("list_objects_v2")
    arquivos = []

    for page in paginator.paginate(Bucket=bucket_silver, Prefix=prefixo_silver):
        for i in page.get("Contents", []):

            key = i["Key"]
            nome_arquivo = key.rsplit("/", 1)[-1]

            if nome_arquivo.startswith("clean_data_") and nome_arquivo.endswith(".csv"):
                arquivos.append(key)


    if not arquivos:
        print(f"Nenhum clean_data encontrado em {prefixo_silver} para a empresa {idempresa}.")
        return

    with ThreadPoolExecutor(max_workers=16) as executor:
        tabelas = list(executor.map(ler_csv_s3, arquivos))

    dados = pd.concat(tabelas, ignore_index=True)

    if "user" not in dados.columns:
        raise ValueError(f"Os CSVs não possuem a coluna user. Colunas: {list(dados.columns)}")

    dados["_mac"] = dados["user"].apply(normalizar_mac)

    gravadas = 0
    ignorados = 0


    for mac, grupo in dados.groupby("_mac"):

        if mac not in maquinas:
            ignorados += len(grupo)
            continue

        ids = maquinas[mac]

        corpo = grupo.drop(columns=["_mac"]).to_json(
            orient="records",
            force_ascii=False,
            indent=4
        ).encode("utf-8")

        chave_destino = (
            f"{idempresa}/{nome_sanitizado}/"
            f"financeiro/{particao(dia)}/"
            f"{ids['id_farm']}/{ids['id_maquina']}/"
            f"financeiro.json"
        )

        s3.put_object(
            Bucket=bucket_gold,
            Key=chave_destino,
            Body=corpo,
            ContentType="application/json"
        )

        gravadas += 1
        print(f"[financeiro] gravou {chave_destino} ({len(grupo)} registros)")

    print(
        f"Financeiro concluído para empresa {idempresa} na data {particao(dia)}: "
        f"{len(dados)} registros lidos, {gravadas} máquinas gravadas, "
        f"{ignorados} registros sem máquina no banco."
    )


def lambda_handler(event, context=None):
    garantir_conexao()

    alvos = set()

    if "Records" in event:
        for r in event["Records"]:
            partes = unquote_plus(r["s3"]["object"]["key"]).split("/")

            if not partes[-1].startswith("clean_data_"):
                continue

            try:
                alvos.add(
                    (
                        int(partes[0]),
                        date(int(partes[1]), int(partes[2]), int(partes[3]))
                    )
                )
            except (ValueError, IndexError):
                print(
                    f"Chave ignorada (fora do padrão): "
                    f"{r['s3']['object']['key']}"
                )
    else:
        hoje = pd.Timestamp.now(tz=FUSO_LOCAL).date()
        cursor.execute("select id from empresa")

        for (idempresa,) in cursor.fetchall():
            alvos.add((idempresa, hoje))

    erros = []

    for idempresa, dia in sorted(alvos):
        try:
            main(idempresa, dia)
        except Exception as erro:
            print(f"Erro na empresa {idempresa}, dia {dia}: {erro}")
            erros.append(f"{idempresa}/{dia}: {erro}")

    if erros and "Records" in event:
        raise RuntimeError("; ".join(erros))

    return {"statusCode": 200, "erros": erros}
