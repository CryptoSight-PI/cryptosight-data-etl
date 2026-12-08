#!/usr/bin/env python3
"""
MOCK DE DADOS - CryptoSight
===========================

Simula o que o coletor real faz.

  0) COMPONENTES -> toda rig monitora GPU (+ CPU e RAM). Os demais componentes
                  (disco, swap, temperatura, ventoinha) sao DISTRIBUIDOS entre as rigs de forma
                  deterministica pela seed, entao as rigs ficam com conjuntos diferentes.
                  Isso e gravado em maquina_componente (monitorado = 1/0, e linha criada se faltar),
                  igual ao que o coletor real le do banco. Linhas DUPLICADAS (mesma maquina +
                  componente) sao todas sincronizadas e avisadas. Use --sem-banco para NAO escrever nada.

  0b) RIG DO EDA -> UMA rig (a primeira da empresa, ou --rig-eda ID) reproduz os dois graficos do EDA:
                  - CPU: ~58% -> ~83% em 72h (+0,345 %/h), limite 85%, "deve atingir o limite em 6,2 h"
                  - alertas: % de criticos por componente (CPU 37,5 | Disco 16,7 | GPU 50 | RAM 31,8 |
                    Swap 16,7 | Temperatura 63,6 | Ventoinha 26,7), montados no historico antigo
                    e tambem em HOJE (30% da proporcao).
                  Para isso o limite_max da CPU dessa rig vai para 85 no banco.

  VENTOINHA: o coletor real manda em % (fan.current / 5200 * 100), entao o mock tambem manda em %
  (0-100) e os limites da ventoinha passam para 15 a 85 (banco e memoria).

  1) METRICAS  -> CSVs de CPU/RAM/Disco/Swap/GPU/... no bucket BRONZE (metrics/AAAA/MM/DD/...)
                  Gera so as colunas dos componentes MONITORADOS de cada maquina.
                  Backfill de 24h + loop continuo, com rampas lineares e ruido pequeno.

  1a) PICOS DE HOJE -> no primeiro backfill, cada rig recebe picos SO NO DIA DE HOJE (o Java le so hoje),
                  distribuidos pelos pesos do grafico do EDA (RAM 22, FAN 15, TMP 11, CPU 8, DSK 6, SWP 6, GPU 2).
                  O componente lider (RAM) e garantido com margem sobre os demais. Componentes que sao
                  alvo da tendencia sao evitados (nao suja o R2 da previsao). Depois do backfill, o loop
                  segue a tendencia normal, sem novos picos.

  1b) HISTORICO -> dias ANTES das 24h do backfill, enviados UMA vez na partida, LEVE (1 linha/hora).
                  Toda rig recebe de 1 a 3 episodios de pico (mesmos pesos), exceto a rig do EDA,
                  que recebe os episodios planejados para bater com o grafico.

  2) REDE (API) -> POST no servidor TypeScript (/api/v1/dispositivo/cadastro) a cada 60s.
  3) MEDICOES  -> 1 JSON por farm no BRONZE (medicoes/...) a cada 60s.

Estados de cada maquina: normal | rising | attention | critical

USO
  pip install boto3 mysql-connector-python python-dotenv tzdata

  python mock.py                          # empresa 1, historico + backfill 24h + loop
  python mock.py -e 2
  python mock.py --api-url http://IP-DA-EC2:3000
  python mock.py --once
  python mock.py --historico-dias 30
  python mock.py --rig-eda 2              # escolhe a rig do EDA
  python mock.py --sem-eda                # nenhuma rig especial
  python mock.py --sem-banco              # nao escreve em maquina_componente (so o mock muda)
  python mock.py --dry-run                # nao usa AWS, API nem escreve no banco: grava em ./mock_saida
  python mock.py --estado 3=critical --estado 7=rising
  python mock.py --offline 5,9

  Ctrl+C para parar.

ATENCAO: rode em UMA maquina por vez contra o mesmo banco/bucket, senao os dados duplicam.
"""

import argparse
import json
import os
import random
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import boto3
import mysql.connector
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv

try:
    from zoneinfo import ZoneInfo
except ImportError:  # python < 3.9
    ZoneInfo = None


# ============================================================ configuracao (.env)

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

DB = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT") or 3306),
    "user": os.getenv("DB_USER", "root"),
    "password": os.getenv("DB_PASSWORD", ""),
    "database": os.getenv("DB_DATABASE") or os.getenv("DB_NAME"),
}

BUCKET = os.getenv("AWS_BUCKET_BRONZE") or os.getenv("AWS_BUCKET_RAW")
REGION = os.getenv("AWS_DEFAULT_REGION") or None

API_URL = "https://cryptosight.com.br:3000"
API_PATH = "/api/v1/dispositivo/cadastro"

FUSO_COLETOR = "America/Sao_Paulo"
PASTA_DRY_RUN = ROOT / "mock_saida"


# ============================================================ constantes do dominio

CSV_COLUMNS = [
    "user", "cpu_percent", "cpu_frequency", "ram_percent",
    "swap_memory_total", "swap_memory_used", "swap_memory_percent",
    "upload_speed", "download_speed", "temperature", "fans_speed", "disk",
    "gpu_usage", "gpu_energy", "gpu_temp", "gpu_fan_speed", "timestamp",
]

# componente (nome em minusculas no banco) -> coluna que tem limite e gera alerta/previsao
PRIMARIA = {
    "cpu": "cpu_percent",
    "ram": "ram_percent",
    "swap": "swap_memory_percent",
    "disco": "disk",
    "temperatura": "temperature",
    "gpu": "gpu_usage",
    "ventoinha": "fans_speed",
}
COMP_POR_COL = {col: comp for comp, col in PRIMARIA.items()}
PERCENT = {"cpu_percent", "ram_percent", "swap_memory_percent", "gpu_usage", "fans_speed"}

# mesmos limites do INSERT de seed (usados so se o banco estiver com NULL ou faltar a linha)
LIMITES_PADRAO = {
    "cpu": (10, 95),
    "rede": (10, 1000),
    "ram": (0, 95),
    "disco": (0, 700),
    "gpu": (0, 90),
    "swap": (0, 96),
    "ventoinha": (15, 85),            # EM %: o coletor manda fan.current / 5200 * 100
    "temperatura": (30, 80),
}

# limites que o mock impoe (no banco e na memoria) por serem de outra unidade que o seed antigo
LIMITES_FORCADOS = {"ventoinha": (15, 85)}

# --- distribuicao de componentes entre as rigs
COMPONENTES_OBRIGATORIOS = ("cpu", "ram", "gpu")          # TODA rig tem GPU
COMPONENTES_OPCIONAIS = {                                 # fracao das rigs que monitora cada um
    "disco": 0.75,
    "swap": 0.75,
    "temperatura": 0.60,
    "ventoinha": 0.55,
}
ORDEM_COMPONENTES = ["cpu", "ram", "gpu", "disco", "swap", "temperatura", "ventoinha", "rede"]
SIGLAS = {"cpu": "CPU", "ram": "RAM", "gpu": "GPU", "disco": "DSK", "swap": "SWP",
          "temperatura": "TMP", "ventoinha": "FAN", "rede": "NET"}

MARGEM_ATENCAO = 0.10                      # atencao = a menos de 10% do limite
HORAS_ATE_ATENCAO = [1.5, 2, 2, 3, 4, 6]
MIX_PADRAO = {"rising": 0.35, "attention": 0.20, "critical": 0.15}
ESTADOS = ("normal", "rising", "attention", "critical")

SLOPE_MIN = 0.012       # inclinacao minima das rampas (fracao do limite por hora)
SIGMA_NORMAL = 0.004    # ruido (fracao do limite) de quem nao tem tendencia
SIGMA_ALVO = 0.0004     # ruido minimo de quem tem tendencia -> R2 alto
TAXA_NULO = 0.01
TTL_ONLINE = 90


# ============================================================ RIG DO EDA (graficos da apresentacao)

# Grafico 1: "CPU deve atingir o limite em 6.2 horas"
EDA_LIMITE_CPU = 85.0          # linha vermelha
EDA_SLOPE = 0.345              # %/h  (58% em t=-72h -> 92,5% em t=+28h, linha amarela)
EDA_HORAS_ATE_LIMITE = 6.2     # a tendencia cruza 85% daqui a 6,2 h
EDA_HORAS_RAMPA = 72.0         # o grafico mostra 72 h de leituras
EDA_RUIDO = 1.0                # ruido (pontos percentuais) por leitura. Menor = R2 mais alto
EDA_MIN_DIAS = 7               # historico minimo para montar os alertas do grafico 2

# Grafico 2: "% de alertas criticos por componente"  -> (criticos, total) na proporcao lida do grafico
EDA_PROPORCOES = {
    "cpu": (3, 8),             # 37,5%
    "disco": (1, 6),           # 16,7%
    "gpu": (1, 2),             # 50,0%
    "ram": (7, 22),            # 31,8%
    "swap": (1, 6),            # 16,7%
    "temperatura": (7, 11),    # 63,6%
    "ventoinha": (4, 15),      # 26,7%
}
EDA_ESCALA = {"disco": 2, "gpu": 4, "swap": 2}   # multiplicador (so para ter mais alertas); cpu e calculado
COMPS_EDA = tuple(EDA_PROPORCOES)                # a rig do EDA monitora esses 7

# --- picos de HOJE (ultimas 24h, so no primeiro backfill)
PESO_PICO = {c: tot for c, (_, tot) in EDA_PROPORCOES.items()}   # RAM 22, FAN 15, TMP 11, CPU 8...
COMPONENTE_LIDER = max(PESO_PICO, key=PESO_PICO.get)             # ram
PICOS_HOJE = 2            # picos por rig no dia de hoje (reduz sozinho se faltar janela)
MARGEM_LIDER = 2          # o lider tem que ganhar dos outros por pelo menos 2 picos
FRACAO_EDA_HOJE = 0.3     # a rig do EDA recebe 30% dos alertas do grafico, hoje
PICO_CELULA_H = 0.5       # cada episodio da rig do EDA dura 0,5 h


# ============================================================ TEMPOS E HISTORICO (edite aqui)

INTERVALO_RAW_S = 300
INTERVALO_REDIS_S = 60        # precisa ficar abaixo do TTL_ONLINE (90s)
HISTORICO_DIAS = 7


# ============================================================ utilidades

def sair(msg):
    print(f"\nERRO: {msg}", file=sys.stderr)
    sys.exit(1)


def txt(v):
    return v.decode() if isinstance(v, (bytes, bytearray)) else str(v)


def ligado(v):
    """monitorado pode vir como int, bool ou bytes (BIT)."""
    if isinstance(v, (bytes, bytearray)):
        return any(v)
    return bool(v)


def agora_local():
    if ZoneInfo is not None:
        try:
            return datetime.now(ZoneInfo(FUSO_COLETOR)).replace(tzinfo=None)
        except Exception:
            pass
    return datetime.now()


def hora_cheia(dt):
    return dt.replace(minute=0, second=0, microsecond=0)


def horas_desde(inicio, escala=1.0, ref=None):
    """Horas desde o inicio da execucao. So o futuro e acelerado por --time-scale."""
    t = ((ref or agora_local()) - inicio).total_seconds() / 3600.0
    return t * escala if t > 0 else t


# ============================================================ modelo

@dataclass
class Curva:
    hi: float
    teto: float
    piso: float
    base: float
    v0: float
    slope: float
    pico: float = 0.0
    hold: float = 0.0
    rec: float = 1.0
    rest: float = 0.0
    slope2: float = 1.0
    sigma: float = 0.0
    dur1: float = 0.0
    dur2: float = 0.0
    lookback: float = float("inf")     # ate quantas horas no passado a rampa existe (depois disso = base)
    teto_passado: float = None         # no passado a leitura nunca passa daqui (so a rig do EDA usa)


@dataclass
class Rig:
    farm_id: int
    sessao_id: int
    id: int
    mac: str
    ip: str
    monitorados: set
    limites: dict                      # componente -> (min, max)
    perfil: dict = field(default_factory=dict)
    estado: str = "normal"
    alvos: set = field(default_factory=set)
    curvas: dict = field(default_factory=dict)
    offline: bool = False
    rng_csv: random.Random = None
    rng_rede: random.Random = None
    rng_hist: random.Random = None
    picos_hist: list = field(default_factory=list)
    eda: bool = False                                # rig que reproduz os graficos do EDA
    eda_plano: dict = field(default_factory=dict)    # hora -> {coluna: (tipo, nivel)}
    picos_24h: list = field(default_factory=list)    # picos de hoje (so no backfill)


# ============================================================ banco

def abrir_banco():
    try:
        return mysql.connector.connect(**DB)
    except mysql.connector.Error as e:
        sair(f"nao consegui conectar no banco ({DB['host']}:{DB['port']}): {e}")


def carregar_rigs(empresa_id, seed):
    con = abrir_banco()
    cur = con.cursor()
    try:
        cur.execute(
            """
            SELECT f.id, s.id, m.id, m.mac_address
            FROM farm f
            JOIN sessao s ON s.id_farm = f.id
            JOIN maquina m ON m.id_sessao = s.id
            WHERE f.id_empresa = %s
            ORDER BY f.id, s.id, m.id
            """,
            (empresa_id,),
        )
        maquinas = cur.fetchall()

        cur.execute(
            """
            SELECT mc.id_maquina, LOWER(c.nome), mc.monitorado, mc.limite_min, mc.limite_max
            FROM maquina_componente mc
            JOIN componente c ON c.id = mc.id_componente
            JOIN maquina m ON m.id = mc.id_maquina
            JOIN sessao s ON s.id = m.id_sessao
            JOIN farm f ON f.id = s.id_farm
            WHERE f.id_empresa = %s
            """,
            (empresa_id,),
        )
        por_maquina = {}
        for id_maq, nome, monitorado, lo, hi in cur.fetchall():
            d = por_maquina.setdefault(id_maq, {})
            chave = txt(nome).strip()
            if chave in d:
                # linha duplicada: vale "ligado" se qualquer uma estiver ligada (igual ao WHERE do Java)
                m0, lo0, hi0 = d[chave]
                d[chave] = (ligado(m0) or ligado(monitorado),
                            lo0 if lo0 is not None else lo,
                            hi0 if hi0 is not None else hi)
            else:
                d[chave] = (monitorado, lo, hi)

        cur.execute("SHOW COLUMNS FROM integridade_rede")
        colunas_rede = {txt(r[0]) for r in cur.fetchall()}
    finally:
        cur.close()
        con.close()

    rigs = [montar_rig(f, s, m, mac, por_maquina.get(m, {}), seed) for f, s, m, mac in maquinas]
    return rigs, colunas_rede


def montar_rig(farm_id, sessao_id, maq_id, mac, componentes, seed):
    mac = txt(mac).strip().lower().replace("-", ":")
    monitorados = {n for n, (mon, _, _) in componentes.items() if ligado(mon)}
    limites = {n: (lo, hi) for n, (_, lo, hi) in componentes.items()}
    rig = Rig(
        farm_id=farm_id,
        sessao_id=sessao_id,
        id=maq_id,
        mac=mac,
        ip=f"10.{farm_id % 250}.{sessao_id % 250}.{10 + maq_id % 240}",
        monitorados=monitorados,
        limites=limites,
    )
    rig.rng_csv = random.Random(f"{seed}:csv:{maq_id}")
    rig.rng_rede = random.Random(f"{seed}:rede:{maq_id}")
    rig.rng_hist = random.Random(f"{seed}:hist:{maq_id}")
    rig.perfil = perfil_rig(random.Random(f"{seed}:perfil:{maq_id}"))
    return rig


def perfil_rig(rng):
    return {
        "freq": rng.uniform(2.2, 3.8),
        "swap_total": rng.choice([8.0, 16.0, 32.0]),
        # piso de upload/download acima do limite_min da rede (10), mesmo degradado
        # (22 * 0.60 = 13,2 | 30 * 0.45 = 13,5), senao gera "abaixo do minimo" sem pico real
        "up": rng.uniform(22, 40),
        "down": rng.uniform(30, 90),
        "lat_base": rng.uniform(18, 55),
        "lat_pico": rng.uniform(150, 260),
        "jit_base": rng.uniform(1.5, 5),
        "jit_pico": rng.uniform(18, 35),
        "perda_base": rng.uniform(0.0, 0.4),
        "perda_pico": rng.uniform(2.5, 7.0),
    }


# ============================================================ componentes por rig

def definir_componentes(rigs, seed, eda_id):
    """Quais componentes cada rig monitora. Toda rig tem GPU; o resto e distribuido pela seed."""
    ordem = sorted(rigs, key=lambda r: r.id)
    desejado = {r.id: set(COMPONENTES_OBRIGATORIOS) for r in ordem}
    for comp, fracao in COMPONENTES_OPCIONAIS.items():
        rng = random.Random(f"{seed}:comp:{comp}")
        qtd = max(1, min(len(ordem), int(round(len(ordem) * fracao))))
        for r in rng.sample(ordem, qtd):
            desejado[r.id].add(comp)
    if eda_id is not None:
        desejado[eda_id] = set(COMPS_EDA)
    return desejado


def forcar_limite_eda(rig):
    lo = None
    atual = rig.limites.get("cpu")
    if atual and atual[0] is not None:
        lo = atual[0]
    if lo is None:
        lo = LIMITES_PADRAO["cpu"][0]
    rig.limites["cpu"] = (lo, EDA_LIMITE_CPU)


def forcar_limites_unidade(rig):
    for nome, lim in LIMITES_FORCADOS.items():
        rig.limites[nome] = lim


def aplicar_em_memoria(rigs, desejado, eda_id):
    for r in rigs:
        r.monitorados = set(desejado[r.id])
        if r.id == eda_id:
            forcar_limite_eda(r)


def sincronizar_banco(rigs, desejado, eda_id):
    """Grava em maquina_componente o que o mock vai gerar: monitorado 1/0, linhas que faltam e,
    para a rig do EDA, limite_max da CPU = 85. Linhas duplicadas sao todas atualizadas.
    Tudo numa transacao."""
    con = abrir_banco()
    cur = con.cursor()
    atualizadas = inseridas = duplicadas = 0
    try:
        cur.execute("SELECT id, LOWER(nome) FROM componente")
        ids_comp = {txt(n).strip(): int(i) for i, n in cur.fetchall()}
        for nome in LIMITES_PADRAO:
            if nome not in ids_comp:
                print(f"AVISO: componente '{nome}' nao existe na tabela componente: ignorado.")

        cur.execute("SELECT COALESCE(MAX(id), 0) FROM maquina_componente")
        prox = int(cur.fetchone()[0]) + 1

        ids = [r.id for r in rigs]
        marcadores = ",".join(["%s"] * len(ids))
        cur.execute(
            f"SELECT id, id_maquina, id_componente, monitorado, limite_min, limite_max "
            f"FROM maquina_componente WHERE id_maquina IN ({marcadores})",
            ids,
        )
        existentes = {}
        for rid, id_maq, id_comp, mon, lo, hi in cur.fetchall():
            existentes.setdefault((id_maq, id_comp), []).append((rid, mon, lo, hi))

        for r in rigs:
            for nome, (lo_pad, hi_pad) in LIMITES_PADRAO.items():
                cid = ids_comp.get(nome)
                if cid is None:
                    continue
                quer = 1 if nome in desejado[r.id] else 0
                eda_cpu = (r.id == eda_id and nome == "cpu")
                linhas = existentes.get((r.id, cid), [])

                if not linhas:
                    if not quer:
                        continue
                    hi_novo = EDA_LIMITE_CPU if eda_cpu else hi_pad
                    cur.execute(
                        "INSERT INTO maquina_componente "
                        "(id, id_maquina, id_componente, limite_max, limite_min, monitorado) "
                        "VALUES (%s, %s, %s, %s, %s, %s)",
                        (prox, r.id, cid, hi_novo, lo_pad, 1),
                    )
                    prox += 1
                    inseridas += 1
                    continue

                duplicadas += len(linhas) - 1
                for rid, mon, lo, hi in linhas:
                    sets, vals = [], []
                    if ligado(mon) != bool(quer):
                        sets.append("monitorado = %s")
                        vals.append(quer)
                    forcado = LIMITES_FORCADOS.get(nome) if quer else None
                    if forcado:
                        f_lo, f_hi = forcado
                        if lo is None or float(lo) != f_lo:
                            sets.append("limite_min = %s")
                            vals.append(f_lo)
                        if hi is None or float(hi) != f_hi:
                            sets.append("limite_max = %s")
                            vals.append(f_hi)
                    elif quer and lo is None:
                        sets.append("limite_min = %s")
                        vals.append(lo_pad)
                    if eda_cpu:
                        if hi is None or float(hi) != EDA_LIMITE_CPU:
                            sets.append("limite_max = %s")
                            vals.append(EDA_LIMITE_CPU)
                    elif quer and hi is None and not forcado:
                        sets.append("limite_max = %s")
                        vals.append(hi_pad)
                    if sets:
                        cur.execute(
                            f"UPDATE maquina_componente SET {', '.join(sets)} WHERE id = %s",
                            vals + [rid],
                        )
                        atualizadas += 1
        con.commit()
    except mysql.connector.Error:
        con.rollback()
        raise
    finally:
        cur.close()
        con.close()
    if duplicadas:
        print(f"AVISO: {duplicadas} linha(s) DUPLICADA(S) em maquina_componente (mesma maquina+componente). "
              f"Todas foram sincronizadas, mas vale apagar as duplicatas (o Java gera alerta em dobro).")
    return atualizadas, inseridas


# ============================================================ curvas

def limites_coluna(col, componente, lim):
    fb_lo, fb_hi = LIMITES_PADRAO[componente]
    lo = float(lim[0]) if lim and lim[0] is not None else float(fb_lo)
    hi = float(lim[1]) if lim and lim[1] is not None else float(fb_hi)
    teto = 100.0 if col in PERCENT else hi * 1.15
    piso = max(lo * 1.2, hi * 0.15)
    return lo, hi, teto, piso


def segmento(c, t, v_ini, slope):
    """Um ciclo: sobe -> segura no pico -> recupera -> descansa."""
    d_sub = max((c.pico - v_ini) / slope, 0.0)
    d_rec = max((c.pico - c.base) / c.rec, 0.0)
    dur = d_sub + c.hold + d_rec + c.rest

    if t < d_sub:
        v = v_ini + slope * t
    elif t < d_sub + c.hold:
        v = c.pico
    elif t < d_sub + c.hold + d_rec:
        v = c.pico - c.rec * (t - d_sub - c.hold)
    else:
        v = c.base
    return v, dur


def plano_coluna(col, componente, lim, estado, horas_hist, rng):
    """Curva de UMA metrica em funcao do tempo t (horas; t=0 e o inicio da execucao)."""
    lo, hi, teto, piso = limites_coluna(col, componente, lim)
    teto_p = teto * 0.985
    folga = max(teto_p / hi - 1.0, 0.01)

    baixo = max(lo * 1.3, hi * 0.30)
    topo = max(baixo, hi * 0.45)
    base = rng.uniform(baixo, topo)

    if estado == "normal":
        return Curva(hi, teto, piso, base, base, 0.0, sigma=hi * SIGMA_NORMAL)

    if estado == "critical":
        v0 = hi * (1 + folga * rng.uniform(0.15, 0.35))
        pico = hi * (1 + folga * rng.uniform(0.75, 0.95))
        slope = (pico - v0) / rng.uniform(5, 12)
    elif estado == "attention":
        v0 = hi * rng.uniform(0.915, 0.96)
        pico = hi * (1 + folga * rng.uniform(0.5, 0.9))
        slope = hi * rng.uniform(0.008, 0.02)
    else:  # rising
        t_atencao = rng.choice(HORAS_ATE_ATENCAO)
        slope = hi * rng.uniform(0.015, 0.03)
        slope = min(slope, (hi * (1 - MARGEM_ATENCAO) - piso) / (t_atencao + horas_hist))
        v0 = hi * (1 - MARGEM_ATENCAO) - slope * t_atencao
        pico = hi * (1 + folga * rng.uniform(0.5, 0.9))

    slope = max(min(slope, (v0 - piso) / (horas_hist + 1)), hi * SLOPE_MIN)
    base = max(piso * 1.05, min(base, v0 - slope * horas_hist))

    c = Curva(
        hi=hi, teto=teto, piso=piso, base=base, v0=v0, slope=slope, pico=pico,
        hold=0.0,
        rec=(pico - base) / 0.2,
        rest=rng.uniform(1, 3),
        slope2=hi * rng.uniform(0.014, 0.025),
        sigma=hi * SIGMA_ALVO,
    )
    c.dur1 = segmento(c, 0, c.v0, c.slope)[1]
    c.dur2 = segmento(c, 0, c.base, c.slope2)[1]
    return c


def curva_eda_cpu(lim_db, rng):
    """CPU da rig do EDA: reta de ~58% (t=-72h) ate ~82,9% (agora), cruzando 85% em +6,2 h."""
    lo_db = lim_db[0] if lim_db else None
    lo, hi, teto, piso = limites_coluna("cpu_percent", "cpu", (lo_db, EDA_LIMITE_CPU))
    slope = EDA_SLOPE
    v0 = hi - slope * EDA_HORAS_ATE_LIMITE            # valor de "agora" = 82,86%
    base = v0 - slope * EDA_HORAS_RAMPA               # valor 72 h atras = 58,0%
    pico = min(teto * 0.985, hi + 12.0)               # depois de estourar continua subindo ate ~97%
    c = Curva(
        hi=hi, teto=teto, piso=piso, base=base, v0=v0, slope=slope, pico=pico,
        hold=0.0,
        rec=(pico - base) / 0.2,
        rest=rng.uniform(1, 3),
        slope2=hi * rng.uniform(0.014, 0.025),
        sigma=EDA_RUIDO,
        lookback=EDA_HORAS_RAMPA,
        teto_passado=hi - 0.01,                       # no passado a leitura encosta no limite, nao passa
    )
    c.dur1 = segmento(c, 0, c.v0, c.slope)[1]
    c.dur2 = segmento(c, 0, c.base, c.slope2)[1]
    return c


def valor_curva(c, t):
    if c.slope <= 0:
        return c.base
    if t < 0:
        return c.v0 + c.slope * max(t, -c.lookback)
    if t < c.dur1:
        return segmento(c, t, c.v0, c.slope)[0]
    t = (t - c.dur1) % c.dur2
    return segmento(c, t, c.base, c.slope2)[0]


def valor_no_tempo(c, t, rng):
    v = valor_curva(c, t) + rng.gauss(0, c.sigma)
    v = max(c.piso * 0.9, min(v, c.teto))
    if t < 0 and c.teto_passado is not None:
        v = min(v, c.teto_passado)
    return v


def sortear_estados(n, mix, rng):
    estados = []
    for estado in ("rising", "attention", "critical"):
        p = mix.get(estado, 0.0)
        qtd = int(round(n * p))
        if p > 0 and n >= 3:
            qtd = max(1, qtd)
        estados += [estado] * qtd
    estados = estados[:n]
    estados += ["normal"] * (n - len(estados))
    rng.shuffle(estados)
    return estados


def sortear_estados_por_farm(rigs, mix, seed):
    """Aplica o mix DENTRO de cada farm. Cada farm com 1+ rig recebe pelo menos 1 rig fora do 'normal'."""
    por_farm = {}
    for r in rigs:
        por_farm.setdefault(r.farm_id, []).append(r)

    ordem_garantia = sorted(mix, key=lambda e: -mix[e])
    resultado = {}
    for farm_id, grupo in sorted(por_farm.items()):
        estados = sortear_estados(len(grupo), mix, random.Random(f"{seed}:estados:{farm_id}"))
        if mix and all(e == "normal" for e in estados):
            estados[random.Random(f"{seed}:garantia:{farm_id}").randrange(len(estados))] = ordem_garantia[0]
        for rig, estado in zip(grupo, estados):
            resultado[rig.id] = estado
    return resultado


def preparar_rig(rig, estado, horas_hist, seed):
    rng = random.Random(f"{seed}:plano:{rig.id}")
    candidatos = sorted(c for c in rig.monitorados if c in PRIMARIA)

    rig.estado = estado
    rig.alvos = set()
    if estado != "normal" and candidatos:
        rig.alvos = set(rng.sample(candidatos, min(len(candidatos), rng.randint(1, 2))))

    rig.curvas = {}
    for comp in candidatos:
        col = PRIMARIA[comp]
        est = estado if comp in rig.alvos else "normal"
        rig.curvas[col] = plano_coluna(col, comp, rig.limites.get(comp), est, horas_hist, rng)


def preparar_eda(rig, horas_hist, seed):
    """Rig do EDA: CPU na rampa do grafico 1; todos os outros componentes ficam na base
    (os alertas deles vem do historico planejado, para bater com o grafico 2)."""
    rng = random.Random(f"{seed}:edaplano:{rig.id}")
    forcar_limite_eda(rig)
    rig.estado = "rising"
    rig.alvos = {"cpu"}
    rig.curvas = {}
    for comp in sorted(rig.monitorados & set(PRIMARIA)):
        col = PRIMARIA[comp]
        if comp == "cpu":
            rig.curvas[col] = curva_eda_cpu(rig.limites.get("cpu"), rng)
        else:
            rig.curvas[col] = plano_coluna(col, comp, rig.limites.get(comp), "normal", horas_hist, rng)


# ============================================================ rede (acoplada a pressao da maquina)

def pressao(rig, t):
    razoes = []
    for comp in rig.alvos:
        cv = rig.curvas[PRIMARIA[comp]]
        razoes.append(valor_curva(cv, t) / cv.hi)
    return max(razoes) if razoes else 0.4


def fator_degradacao(rig, t):
    return min(1.0, max(0.0, (pressao(rig, t) - 0.80) / 0.25))


def qualidade_rede(rig, t, rng):
    x = fator_degradacao(rig, t)
    pf = rig.perfil
    lat = pf["lat_base"] + x * pf["lat_pico"] + rng.gauss(0, 1.5 + 6 * x)
    jit = pf["jit_base"] + x * pf["jit_pico"] + abs(rng.gauss(0, 0.4 + 3 * x))
    perda = pf["perda_base"] + x * pf["perda_pico"] + abs(rng.gauss(0, 0.05 + 0.5 * x))
    down = pf["down"] * (1 - 0.55 * x) * (1 + rng.gauss(0, 0.08))
    up = pf["up"] * (1 - 0.40 * x) * (1 + rng.gauss(0, 0.08))
    return {
        "latencia": max(1.0, lat),
        "jitter": max(0.1, jit),
        "perda": min(100.0, max(0.0, perda)),
        "download": max(0.1, down),
        "upload": max(0.1, up),
    }


# ============================================================ CSV (bronze)

def gerar_linha(rig, ts, t, rng=None, antigo=False, picos_ativos=None):
    """
    Modo normal (antigo=False): backfill 24h e ao vivo.
      - picos_ativos {coluna: (tipo, nivel)}: pico de hoje, 'crit' (acima do limite) ou 'att' (a menos de 10%).
    Modo historico antigo (antigo=True): cada componente descansa na base, exceto:
      - picos_ativos {coluna: (tipo, nivel)}: tipo 'crit' (acima do limite) ou 'att' (a menos de 10%);
      - rampa com lookback (rig do EDA): segue a reta enquanto estiver dentro da janela.
    Colunas de componentes NAO monitorados saem vazias.
    """
    rng = rng if rng is not None else rig.rng_csv
    g = rng.gauss
    pf = rig.perfil
    mon = rig.monitorados

    c = {col: "" for col in CSV_COLUMNS}      # componente nao monitorado = coluna vazia
    c["user"] = rig.mac
    c["timestamp"] = ts

    if antigo:
        v = {}
        for col, cv in rig.curvas.items():
            alerta = picos_ativos.get(col) if picos_ativos else None
            if alerta:
                tipo, nivel = alerta
                val = nivel + rng.gauss(0, cv.hi * 0.004)
                if tipo == "crit":
                    v[col] = min(cv.teto, max(val, cv.hi * 1.004))
                else:
                    v[col] = min(cv.hi * 0.995, max(val, cv.hi * 0.905))
            elif cv.slope > 0 and cv.lookback != float("inf") and t >= -cv.lookback:
                v[col] = valor_no_tempo(cv, t, rng)
            else:
                val = cv.base + rng.gauss(0, cv.hi * SIGMA_NORMAL)
                v[col] = max(cv.piso * 0.9, min(val, cv.teto))
    else:
        v = {col: valor_no_tempo(cv, t, rng) for col, cv in rig.curvas.items()}
        if picos_ativos:                      # pico de hoje: 'crit' (acima) ou 'att' (a menos de 10%)
            for col, (tipo, nivel) in picos_ativos.items():
                cv = rig.curvas.get(col)
                if not cv:
                    continue
                val = nivel + rng.gauss(0, cv.hi * 0.004)
                if tipo == "crit":
                    v[col] = min(cv.teto, max(val, cv.hi * 1.004))
                else:
                    v[col] = min(cv.hi * 0.995, max(val, cv.hi * 0.905))

    if "cpu" in mon and "cpu_percent" in v:
        c["cpu_percent"] = f"{v['cpu_percent']:.2f}"
        c["cpu_frequency"] = f"{max(1.0, pf['freq'] + g(0, 0.03)):.2f}"
    if "ram" in mon and "ram_percent" in v:
        c["ram_percent"] = f"{v['ram_percent']:.2f}"
    if "swap" in mon and "swap_memory_percent" in v:
        pct = v["swap_memory_percent"]
        c["swap_memory_total"] = f"{pf['swap_total']:.2f}"
        c["swap_memory_used"] = f"{pf['swap_total'] * pct / 100:.2f}"
        c["swap_memory_percent"] = f"{pct:.2f}"
    if "temperatura" in mon and "temperature" in v:
        c["temperature"] = f"{v['temperature']:.2f}"
    if "ventoinha" in mon and "fans_speed" in v:
        c["fans_speed"] = f"{v['fans_speed']:.2f}"
    if "disco" in mon and "disk" in v:
        c["disk"] = f"{v['disk']:.2f}"
    if "gpu" in mon and "gpu_usage" in v:
        # o coletor real grava as colunas de GPU como lista Python: "[valor]"
        gpu = v["gpu_usage"]
        c["gpu_usage"] = f"[{gpu:.2f}]"
        c["gpu_energy"] = f"[{60 + gpu * 2.4 + g(0, 2):.2f}]"
        c["gpu_temp"] = f"[{32 + gpu * 0.5 + g(0, 0.8):.2f}]"
        c["gpu_fan_speed"] = f"[{min(100, max(20, 25 + gpu * 0.6 + g(0, 1.5))):.0f}]"

    return ";".join(c[col] for col in CSV_COLUMNS)


def gerar_csv(rig, instantes, inicio, escala):
    linhas = [";".join(CSV_COLUMNS)]
    picos = rig.picos_24h
    for ts in instantes:
        t = horas_desde(inicio, escala, ref=ts)
        ativos = ({p["col"]: (p["tipo"], p["valor"]) for p in picos if p["inicio"] <= ts < p["fim"]}
                  if picos else None)
        linhas.append(gerar_linha(rig, ts.strftime("%Y-%m-%d %H:%M:%S"), t, picos_ativos=ativos))
    return ("\n".join(linhas) + "\n").encode("utf-8")


def janela_hoje(agora, trend_hours):
    """Janela dos picos: so o DIA DE HOJE (o Java le so hoje), dentro do backfill, terminando 30 min antes de agora."""
    inicio_bf = hora_cheia(agora) - timedelta(hours=trend_hours - 1)
    hoje = agora.replace(hour=0, minute=0, second=0, microsecond=0)
    fim = agora - timedelta(minutes=30)
    ini = max(hoje, inicio_bf) + timedelta(minutes=15)
    if fim - ini < timedelta(hours=1.5):          # logo depois da meia-noite: janela minima
        ini = max(inicio_bf + timedelta(minutes=15), fim - timedelta(hours=1.5))
    return ini, fim


def picos_eda_hoje(rig, ini, celulas, seed):
    """Rig do EDA: alertas de hoje na mesma proporcao critico/atencao do grafico (CPU fica por conta da rampa)."""
    rng = random.Random(f"{seed}:eda24:{rig.id}")
    picos = []
    for comp, (crit, total) in EDA_PROPORCOES.items():
        cv = rig.curvas.get(PRIMARIA[comp])
        if comp == "cpu" or cv is None:
            continue
        n_tot = max(1, round(total * FRACAO_EDA_HOJE))
        n_crit = round(n_tot * crit / total)
        if n_crit == 0 and crit / total >= 0.4:
            n_crit = 1
        folga = max(cv.teto * 0.985 / cv.hi - 1.0, 0.01)
        ocupado = set()
        for tipo, qtd in (("crit", n_crit), ("att", n_tot - n_crit)):
            for _ in range(qtd):
                j = achar_vaga(celulas, 1, ocupado, rng)
                if j is None:
                    break
                ocupado.add(j)
                inicio = ini + timedelta(hours=j * PICO_CELULA_H)
                nivel = (cv.hi * (1 + folga * rng.uniform(0.2, 0.85)) if tipo == "crit"
                         else cv.hi * rng.uniform(0.93, 0.985))
                picos.append({"col": PRIMARIA[comp], "inicio": inicio, "tipo": tipo, "valor": nivel,
                              "fim": inicio + timedelta(hours=PICO_CELULA_H)})
    return picos


def planejar_picos_24h(rigs, agora, trend_hours, seed):
    """Picos so de HOJE, distribuidos pelos pesos (PESO_PICO). Garante que COMPONENTE_LIDER
    tenha mais picos que qualquer outro (margem MARGEM_LIDER). Evita o componente-alvo da tendencia."""
    ini, fim = janela_hoje(agora, trend_hours)
    L = (fim - ini).total_seconds() / 3600.0
    celulas = int(L / PICO_CELULA_H)
    cont = Counter()
    for r in rigs:
        r.picos_24h = []

    for r in rigs:                                   # 1) rig do EDA
        if r.eda and r.curvas:
            r.picos_24h = picos_eda_hoje(r, ini, celulas, seed)
            cont.update(COMP_POR_COL[p["col"]] for p in r.picos_24h)

    k_base = max(1, min(PICOS_HOJE, int(L // 1.5)))  # 2) demais: componente com menor (picos / peso)
    k_max = max(1, int(L / 0.75))
    plano = {}
    for r in sorted(rigs, key=lambda x: x.id):
        if r.eda or not r.curvas:
            continue
        comps = sorted(c for c in r.monitorados if c in PRIMARIA and PRIMARIA[c] in r.curvas)
        cand = [c for c in comps if c not in r.alvos] or comps
        esc = []
        for _ in range(k_base):
            livres = [c for c in cand if c not in esc] or cand
            c = min(livres, key=lambda c: (cont[c] / PESO_PICO.get(c, 1), -PESO_PICO.get(c, 1), c))
            esc.append(c)
            cont[c] += 1
        plano[r.id] = (r, cand, esc)

    for _ in range(100):                             # 3) garante o lider de hoje
        outros = max((n for c, n in cont.items() if c != COMPONENTE_LIDER), default=0)
        if cont[COMPONENTE_LIDER] >= outros + MARGEM_LIDER:
            break
        pode = [(len(esc), rid) for rid, (r, cand, esc) in plano.items()
                if COMPONENTE_LIDER in cand and len(esc) < k_max]
        if not pode:
            break
        plano[min(pode)[1]][2].append(COMPONENTE_LIDER)
        cont[COMPONENTE_LIDER] += 1

    for rid, (r, cand, esc) in plano.items():        # 4) horarios: um pico por fatia da janela
        rng = random.Random(f"{seed}:pico24:{r.id}")
        seg = L / len(esc)
        for i, comp in enumerate(esc):
            col = PRIMARIA[comp]
            cv = r.curvas[col]
            folga = max(cv.teto * 0.985 / cv.hi - 1.0, 0.01)
            dur = min(rng.uniform(0.5, 1.25), seg * 0.8)
            inicio = ini + timedelta(hours=i * seg + rng.uniform(0, max(0.0, seg - dur)))
            tipo = "att" if rng.random() < 0.3 else "crit"
            nivel = (cv.hi * (1 + folga * rng.uniform(0.3, 0.9)) if tipo == "crit"
                     else cv.hi * rng.uniform(0.93, 0.985))
            r.picos_24h.append({"col": col, "inicio": inicio, "fim": inicio + timedelta(hours=dur),
                                "tipo": tipo, "valor": nivel})


def resumo_picos_24h(rigs):
    cont = Counter(COMP_POR_COL[p["col"]] for r in rigs for p in r.picos_24h)
    ranking = cont.most_common()
    print("           picos de hoje por componente: " + ", ".join(f"{SIGLAS[c]}={n}" for c, n in ranking))
    if ranking and ranking[0][0] != COMPONENTE_LIDER:
        print(f"           AVISO: o lider de hoje e {SIGLAS[ranking[0][0]]}, esperado {SIGLAS[COMPONENTE_LIDER]}")
    sem = [r.id for r in rigs if not r.picos_24h]
    if sem:
        print(f"           AVISO: rigs sem pico hoje: {sem}")


def instantes_backfill(agora, horas, linhas_por_hora):
    inicio_h = hora_cheia(agora) - timedelta(hours=horas - 1)
    passo = 3600.0 / max(linhas_por_hora, 1)
    out, i = [], 0
    while True:
        ts = inicio_h + timedelta(seconds=i * passo)
        if ts > agora:
            break
        out.append(ts)
        i += 1
    agora_s = agora.replace(microsecond=0)
    if not out or out[-1] < agora_s:
        out.append(agora_s)
    return out


def instantes_ao_vivo(ultimo, agora, linhas):
    passo = (agora - ultimo).total_seconds() / linhas
    return [ultimo + timedelta(seconds=passo * (i + 1)) for i in range(linhas)]


def chave_s3(empresa_id, mac, when):
    return (f"metrics/{when:%Y}/{when:%m}/{when:%d}/"
            f"{empresa_id}-{when:%Y-%m-%d_%H-%M-%S}-{mac.replace(':', '-')}.csv")


ERROS_AWS_FATAIS = {"ExpiredToken", "ExpiredTokenException", "InvalidAccessKeyId",
                    "SignatureDoesNotMatch", "InvalidToken", "AccessDenied"}


def enviar_rodada(s3, args, rigs, inicio, ultimo, numero, backfill):
    t0 = time.monotonic()
    agora = agora_local()
    if backfill:
        planejar_picos_24h(rigs, agora, args.trend_hours, args.seed)
        instantes = instantes_backfill(agora, args.trend_hours, args.linhas_hora)
    else:
        instantes = instantes_ao_vivo(ultimo, agora, args.linhas_arquivo)
    when = instantes[-1]

    ativos = rigs if backfill else [r for r in rigs if not r.offline]
    jobs = [(chave_s3(args.empresa_id, r.mac, when), gerar_csv(r, instantes, inicio, args.time_scale))
            for r in ativos]

    def gravar(job):
        chave, corpo = job
        if args.dry_run:
            destino = PASTA_DRY_RUN / chave
            destino.parent.mkdir(parents=True, exist_ok=True)
            destino.write_bytes(corpo)
        else:
            s3.put_object(Bucket=BUCKET, Key=chave, Body=corpo, ContentType="text/csv")

    with ThreadPoolExecutor(args.workers) as ex:
        list(ex.map(gravar, jobs))

    tipo = f"backfill {args.trend_hours}h" if backfill else "ao vivo"
    destino = f"./{PASTA_DRY_RUN.name} (dry-run)" if args.dry_run else f"bucket {BUCKET}"
    print(f"[{agora:%H:%M:%S}] metricas rodada {numero} ({tipo}): {len(jobs)} arquivos, "
          f"{len(instantes)} linhas cada -> {destino} | {time.monotonic() - t0:.1f}s", flush=True)
    if backfill:
        resumo_picos_24h(rigs)
        # picos so valem no primeiro backfill: o loop ao vivo segue a tendencia normal
        for r in rigs:
            r.picos_24h = []
    return when


# ============================================================ historico antigo

def planejar_picos(rig, ini_hist, ultimo_pico, picos_max, seed):
    """1 a picos_max episodios de pico (dia + hora + componente) para rigs comuns."""
    cols = sorted(rig.curvas)
    if not cols:
        return []
    rng = random.Random(f"{seed}:picos:{rig.id}")

    dias = {}
    ts = ini_hist
    while ts <= ultimo_pico:
        dias.setdefault(ts.date(), []).append(ts)
        ts += timedelta(hours=1)
    if not dias:
        return []

    n = min(len(dias), rng.randint(1, max(1, picos_max)))
    picos = []
    for dia in sorted(rng.sample(sorted(dias), n)):
        inicio = rng.choice(dias[dia])
        dur = rng.randint(1, 3)
        col = rng.choices(cols, weights=[PESO_PICO.get(COMP_POR_COL[c], 1) for c in cols])[0]
        cv = rig.curvas[col]
        folga = max(cv.teto * 0.985 / cv.hi - 1.0, 0.01)
        valor = cv.hi * (1 + folga * rng.uniform(0.15, 0.9))
        picos.append({"col": col, "inicio": inicio,
                      "fim": inicio + timedelta(hours=dur), "valor": valor})
    return picos


def n_horas_rampa_cpu(hi):
    """Quantas horas a rampa da CPU (do grafico 1) ja passa em 'atencao' (>= 90% do limite)."""
    v0 = hi - EDA_SLOPE * EDA_HORAS_ATE_LIMITE
    t_ini = (hi * (1 - MARGEM_ATENCAO) - v0) / EDA_SLOPE      # negativo
    return max(0, int(round(-t_ini)))


def dividir(n, rng):
    """Quebra n horas em corridas de 1 a 3 horas seguidas."""
    out = []
    while n > 0:
        tam = min(n, rng.randint(1, 3))
        out.append(tam)
        n -= tam
    return out


def achar_vaga(n, tam, ocupado, rng):
    if n < tam:
        return None
    for margem in (1, 0):                      # primeiro tenta deixar 1 h de folga entre corridas
        for _ in range(300):
            ini = rng.randrange(0, n - tam + 1)
            faixa = range(max(0, ini - margem), min(n, ini + tam + margem))
            if not any(j in ocupado for j in faixa):
                return ini
    for ini in range(0, n - tam + 1):
        if not any(j in ocupado for j in range(ini, ini + tam)):
            return ini
    return None


def planejar_eda(rig, ini_hist, ultimo_pico, agora, seed):
    """
    Monta, no historico antigo, as horas de alerta (atencao/critico) de cada componente da rig do EDA
    para a proporcao de criticos bater com o grafico 2. Cada hora de alerta tem todas as leituras do
    mesmo tipo (atencao: entre 90% e 100% do limite; critico: acima do limite).
    A CPU conta tambem as horas de 'atencao' que a propria rampa do grafico 1 ja produz
    e so recebe alertas ANTES da janela de 72 h (para nao sujar a reta).
    Retorna (plano, esperado) com plano = {hora: {coluna: (tipo, nivel)}} e
    esperado = {componente: (criticos, atencao)}.
    """
    rng = random.Random(f"{seed}:eda:{rig.id}")
    horas = []
    h = ini_hist
    while h <= ultimo_pico:
        horas.append(h)
        h += timedelta(hours=1)
    corte_cpu = hora_cheia(agora) - timedelta(hours=int(EDA_HORAS_RAMPA) + 1)

    plano, esperado = {}, {}
    for comp, (crit, total) in EDA_PROPORCOES.items():
        col = PRIMARIA[comp]
        cv = rig.curvas.get(col)
        if cv is None:
            continue
        rampa = 0
        if comp == "cpu":
            rampa = n_horas_rampa_cpu(cv.hi)
            k = max(1, -(-rampa // (total - crit)))            # teto da divisao
            n_crit = crit * k
            n_att = max(0, (total - crit) * k - rampa)
        else:
            k = EDA_ESCALA.get(comp, 1)
            n_crit, n_att = crit * k, (total - crit) * k
        esperado[comp] = (n_crit, n_att + rampa)

        disp = [x for x in horas if comp != "cpu" or x <= corte_cpu]
        ocupado = set()
        folga = max(cv.teto * 0.985 / cv.hi - 1.0, 0.01)
        for tipo, qtd in (("crit", n_crit), ("att", n_att)):
            for tam in dividir(qtd, rng):
                ini = achar_vaga(len(disp), tam, ocupado, rng)
                if ini is None:
                    continue
                for j in range(ini, ini + tam):
                    ocupado.add(j)
                    if tipo == "crit":
                        nivel = cv.hi * (1 + folga * rng.uniform(0.2, 0.85))
                    else:
                        nivel = cv.hi * rng.uniform(0.93, 0.985)
                    plano.setdefault(disp[j], {})[col] = (tipo, nivel)
    return plano, esperado


def gerar_csv_historico(rig, instantes, inicio):
    linhas = [";".join(CSV_COLUMNS)]
    for ts in instantes:
        t = horas_desde(inicio, 1.0, ref=ts)
        ativos = {p["col"]: ("crit", p["valor"]) for p in rig.picos_hist if p["inicio"] <= ts < p["fim"]}
        if rig.eda_plano:
            ativos.update(rig.eda_plano.get(hora_cheia(ts), {}))
        linhas.append(gerar_linha(rig, ts.strftime("%Y-%m-%d %H:%M:%S"), t,
                                  rng=rig.rng_hist, antigo=True, picos_ativos=ativos))
    return ("\n".join(linhas) + "\n").encode("utf-8")


def relatorio_eda(rig, esperado):
    cont = Counter()
    for dia in rig.eda_plano.values():
        for col, (tipo, _) in dia.items():
            cont[(COMP_POR_COL[col], tipo)] += 1
    print(f"           --- rig {rig.id} (EDA): horas de alerta no historico (CPU inclui a rampa) ---")
    for comp, (crit_t, total_t) in EDA_PROPORCOES.items():
        if comp not in esperado:
            continue
        crit = cont[(comp, "crit")]
        att = cont[(comp, "att")]
        if comp == "cpu":
            att += n_horas_rampa_cpu(rig.curvas[PRIMARIA["cpu"]].hi)
        tot = crit + att
        pct = 100.0 * crit / tot if tot else 0.0
        print(f"           {comp:<12} critico {crit:>3} | atencao {att:>3} | "
              f"{pct:5.1f}% critico (grafico: {100.0 * crit_t / total_t:5.1f}%)")


def enviar_historico(s3, args, rigs, inicio):
    """Historico antigo, enviado UMA vez na partida: 1 arquivo por rig por dia (leve: 1 linha/hora).
    Termina antes do backfill de 24h. Chave deterministica: rodar de novo no mesmo dia sobrescreve."""
    t0 = time.monotonic()
    agora = agora_local()
    hoje = agora.replace(hour=0, minute=0, second=0, microsecond=0)
    inicio_bf = hora_cheia(agora) - timedelta(hours=args.trend_hours - 1)
    ini_hist = hoje - timedelta(days=args.historico_dias)
    passo = timedelta(hours=1) / max(1, args.linhas_hora_hist)

    instantes, ts = [], ini_hist
    while ts < inicio_bf:
        instantes.append(ts)
        ts += passo
    if not instantes:
        print("historico: janela vazia (aumente --historico-dias).")
        return

    por_dia = {}
    for ts in instantes:
        por_dia.setdefault(ts.date(), []).append(ts)

    ultimo_pico = inicio_bf - timedelta(hours=1)
    esperado_eda = None
    for rig in rigs:
        rig.picos_hist, rig.eda_plano = [], {}
        if rig.eda and args.historico_dias >= EDA_MIN_DIAS:
            rig.eda_plano, esperado_eda = planejar_eda(rig, ini_hist, ultimo_pico, agora, args.seed)
        else:
            if rig.eda:
                print(f"AVISO: rig {rig.id} (EDA) precisa de --historico-dias >= {EDA_MIN_DIAS} para "
                      f"montar o grafico de alertas; usando picos aleatorios.")
            rig.picos_hist = planejar_picos(rig, ini_hist, ultimo_pico, 3, args.seed)

    jobs = []
    for rig in rigs:
        for dia, lista in sorted(por_dia.items()):
            chave = (f"metrics/{dia:%Y}/{dia:%m}/{dia:%d}/"
                     f"{args.empresa_id}-{dia:%Y-%m-%d}_00-00-00-{rig.mac.replace(':', '-')}.csv")
            jobs.append((chave, gerar_csv_historico(rig, lista, inicio)))

    def gravar(job):
        chave, corpo = job
        if args.dry_run:
            destino = PASTA_DRY_RUN / chave
            destino.parent.mkdir(parents=True, exist_ok=True)
            destino.write_bytes(corpo)
        else:
            s3.put_object(Bucket=BUCKET, Key=chave, Body=corpo, ContentType="text/csv")

    with ThreadPoolExecutor(args.workers) as ex:
        list(ex.map(gravar, jobs))

    destino = f"./{PASTA_DRY_RUN.name} (dry-run)" if args.dry_run else f"bucket {BUCKET}"
    print(f"[{agora:%H:%M:%S}] historico {args.historico_dias}d: {len(jobs)} arquivos "
          f"({len(rigs)} rigs x {len(por_dia)} dias), {len(instantes)} linhas por rig -> {destino} "
          f"| {time.monotonic() - t0:.1f}s", flush=True)

    for rig in rigs:
        if rig.eda_plano:
            relatorio_eda(rig, esperado_eda)
            continue
        if not rig.picos_hist:
            print(f"           rig {rig.id:>2}: SEM pico historico (sem componente monitorado com limite)")
            continue
        resumo = "; ".join(
            f"{COMP_POR_COL[p['col']]} {p['inicio']:%d/%m %Hh} (+{int((p['fim'] - p['inicio']).total_seconds() // 3600)}h)"
            for p in rig.picos_hist)
        print(f"           rig {rig.id:>2}: {resumo}")


# ============================================================ rede (API TypeScript)

def post_json(url, corpo, timeout=5):
    req = urllib.request.Request(
        url, data=json.dumps(corpo).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def montar_corpo_rede(rig, t):
    rng = rig.rng_rede
    q = qualidade_rede(rig, t, rng)
    sem_medida = rng.random() < TAXA_NULO
    return {
        "macAddress": rig.mac.upper(),
        "ipAddress": rig.ip,
        "latenciaMs": round(q["latencia"], 2),
        "jitterMs": round(q["jitter"], 2),
        "perdaPct": round(q["perda"], 2),
        "downloadMbps": None if sem_medida else round(q["download"], 2),
        "uploadMbps": None if sem_medida else round(q["upload"], 2),
    }


FARM_RNG = {}


def sujar_registro(registro, rng):
    campo = rng.choice(["latencia_pool", "latencia_dns", "latencia_gateway"])
    tipo = rng.choice(["nulo", "texto", "outlier"])
    if tipo == "nulo":
        registro[campo] = None
    elif tipo == "texto":
        registro[campo] = f"{registro[campo]}ms"
    else:
        registro[campo] = rng.choice([-5, 99999])
    return registro


def registro_farm(farm_id, rigs_farm, t, rng, seed):
    pf = random.Random(f"{seed}:farmperfil:{farm_id}")
    base_pool, base_dns, base_gw = pf.uniform(100, 220), pf.uniform(8, 25), pf.uniform(6, 20)
    x = sum(fator_degradacao(r, t) for r in rigs_farm) / len(rigs_farm)
    return {
        "id_farm": farm_id,
        "latencia_pool": int(round(max(1, base_pool + x * 180 + rng.gauss(0, 6 + 20 * x)))),
        "latencia_dns": int(round(max(1, base_dns + x * 35 + rng.gauss(0, 1.5 + 4 * x)))),
        "latencia_gateway": int(round(max(1, base_gw + x * 30 + rng.gauss(0, 1 + 3 * x)))),
        "timestamp-medicao": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def enviar_medicoes(s3, rigs, args, t):
    farms = {}
    for r in rigs:
        farms.setdefault(r.farm_id, []).append(r)

    agora = datetime.now(timezone.utc)
    sujas = 0
    for farm_id, rigs_farm in sorted(farms.items()):
        rng = FARM_RNG.setdefault(farm_id, random.Random(f"{args.seed}:farmrng:{farm_id}"))
        registro = registro_farm(farm_id, rigs_farm, t, rng, args.seed)
        if rng.random() < args.sujeira:
            registro = sujar_registro(registro, rng)
            sujas += 1
        chave = (f"medicoes/ano={agora:%Y}/mes={agora:%m}/dia={agora:%d}/"
                 f"{agora:%H%M%S}_{uuid.uuid4().hex[:8]}.json")
        corpo = json.dumps(registro, ensure_ascii=False).encode("utf-8")
        if args.dry_run:
            destino = PASTA_DRY_RUN / chave
            destino.parent.mkdir(parents=True, exist_ok=True)
            destino.write_bytes(corpo)
        else:
            s3.put_object(Bucket=BUCKET, Key=chave, Body=corpo, ContentType="application/json")
    return len(farms), sujas


def ciclo_rede(s3, rigs, args, inicio, numero, vistos):
    url = API_URL + API_PATH
    t = horas_desde(inicio, args.time_scale)
    ativos = [r for r in rigs if not r.offline]

    def enviar(rig):
        corpo = montar_corpo_rede(rig, t)
        if args.dry_run:
            return rig, 200, json.dumps(corpo)
        try:
            status, texto = post_json(url, corpo)
            return rig, status, texto
        except Exception as erro:
            return rig, None, f"{type(erro).__name__}: {erro}"

    with ThreadPoolExecutor(args.workers) as ex:
        resultados = list(ex.map(enviar, ativos))

    cont = Counter("ok" if s == 200 else (str(s) if s else "falha") for _, s, _ in resultados)
    resumo = " ".join(f"{k}={v}" for k, v in sorted(cont.items()))
    print(f"[{agora_local():%H:%M:%S}] rede ciclo {numero}: {len(ativos)} rigs | {resumo}", flush=True)

    if args.dry_run and resultados:
        print(f"           exemplo: {resultados[0][2]}")
    for rig, status, texto in resultados:
        if status != 200:
            chave = (status, texto[:80])
            if chave not in vistos:
                vistos.add(chave)
                print(f"           rig {rig.id} -> {status or 'sem resposta'}: {texto[:160]}")

    try:
        n_farms, sujas = enviar_medicoes(s3, rigs, args, t)
        destino = f"./{PASTA_DRY_RUN.name} (dry-run)" if args.dry_run else f"bucket {BUCKET}"
        extra = f", {sujas} suja(s)" if sujas else ""
        print(f"           medicoes de farm: {n_farms} arquivos -> {destino}{extra}", flush=True)
    except Exception as erro:
        print(f"           medicoes de farm: ERRO: {erro}", flush=True)


def loop_rede(s3, rigs, args, inicio, parar):
    numero, vistos = 0, set()
    while not parar.is_set():
        t0 = time.monotonic()
        numero += 1
        try:
            ciclo_rede(s3, rigs, args, inicio, numero, vistos)
        except Exception as erro:
            print(f"rede: erro inesperado: {erro}", flush=True)
        parar.wait(max(1.0, args.rede_intervalo - (time.monotonic() - t0)))


def api_alcancavel():
    u = urlparse(API_URL)
    porta = u.port or (443 if u.scheme == "https" else 80)
    try:
        socket.create_connection((u.hostname, porta), timeout=3).close()
        return True
    except OSError:
        return False


# ============================================================ cli

def parse_mix(texto):
    mix = {}
    for parte in texto.split(","):
        if not parte.strip():
            continue
        nome, _, valor = parte.partition("=")
        nome = nome.strip()
        if nome not in ("rising", "attention", "critical"):
            sair(f"--mix: estado invalido '{nome}' (use rising, attention, critical)")
        try:
            mix[nome] = float(valor)
        except ValueError:
            sair(f"--mix: valor invalido em '{parte}'")
    if sum(mix.values()) > 1.0:
        sair("--mix: a soma das fracoes passa de 1.0")
    return mix


def parse_ids(texto):
    try:
        return {int(x) for x in texto.split(",") if x.strip()}
    except ValueError:
        sair("--offline: use ids separados por virgula, ex.: 5,9")


def parse_args():
    p = argparse.ArgumentParser(description="Mock de metricas (bronze) e rede (API) do CryptoSight")
    p.add_argument("--empresa-id", "-e", type=int, default=1, help="id da empresa (padrao 1)")
    p.add_argument("--api-url", default=API_URL,
                   help="URL do servidor TypeScript (padrao http://localhost:3000)")
    p.add_argument("--trend-hours", type=int, default=24,
                   help="horas de backfill (minimo 6 para o Gold prever; 24 = R2 mais firme)")
    p.add_argument("--linhas-hora", type=int, default=4, help="linhas por hora no backfill")
    p.add_argument("--linhas-hora-hist", type=int, default=1,
                   help="linhas por hora no historico antigo (1 = leve; a ETL demora menos)")
    p.add_argument("--linhas-arquivo", type=int, default=4, help="linhas por arquivo ao vivo")
    p.add_argument("--interval", type=int, default=INTERVALO_RAW_S,
                   help=f"segundos entre rodadas de metricas (padrao {INTERVALO_RAW_S})")
    p.add_argument("--rede-intervalo", type=int, default=INTERVALO_REDIS_S,
                   help=f"segundos entre ciclos de rede (padrao {INTERVALO_REDIS_S}; TTL do Redis = {TTL_ONLINE}s)")
    p.add_argument("--historico-dias", type=int, default=HISTORICO_DIAS,
                   help=f"dias de historico antigo (padrao {HISTORICO_DIAS}, 0 desliga; EDA exige >= {EDA_MIN_DIAS})")
    p.add_argument("--sujeira", type=float, default=0.0,
                   help="fracao das medicoes de farm enviadas sujas. Ex.: 0.2")
    p.add_argument("--time-scale", type=float, default=1.0,
                   help="acelera a tendencia ao vivo (60 = 1 min real vale 1 h). Distorce previsoes.")
    p.add_argument("--mix", default=",".join(f"{k}={v}" for k, v in MIX_PADRAO.items()),
                   help="fracao de maquinas por estado")
    p.add_argument("--estado", action="append", default=[], metavar="ID=ESTADO",
                   help="forca o estado de uma maquina. Ex.: --estado 3=critical")
    p.add_argument("--offline", default="", help="ids de maquinas offline, ex.: 5,9")
    p.add_argument("--rig-eda", type=int, default=None,
                   help="id da rig que reproduz os graficos do EDA (padrao: primeira rig da empresa)")
    p.add_argument("--sem-eda", action="store_true", help="nenhuma rig especial do EDA")
    p.add_argument("--sem-banco", action="store_true",
                   help="NAO escreve em maquina_componente (monitorado/limites); so o mock muda")
    p.add_argument("--seed", type=int, default=42, help="mesma seed = mesmos estados/componentes")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--once", action="store_true", help="historico + 1 ciclo de rede e encerra")
    p.add_argument("--sem-rede", action="store_true")
    p.add_argument("--sem-metricas", action="store_true")
    p.add_argument("--dry-run", action="store_true",
                   help="nao usa AWS, API nem escreve no banco: grava os CSVs em ./mock_saida")
    return p.parse_args()


def descrever(rig):
    alvos = ", ".join(
        f"{c} {valor_curva(rig.curvas[PRIMARIA[c]], 0):.1f}/{rig.curvas[PRIMARIA[c]].hi:.0f}"
        for c in sorted(rig.alvos) if PRIMARIA.get(c) in rig.curvas
    ) or "-"
    comps = " ".join(SIGLAS[c] for c in ORDEM_COMPONENTES if c in rig.monitorados)
    off = " OFFLINE" if rig.offline else ""
    eda = " <- EDA" if rig.eda else ""
    return (f"rig {rig.id:>2} | farm {rig.farm_id} sessao {rig.sessao_id} | {rig.mac} | "
            f"{rig.estado:<9} | {alvos}{off}{eda}\n         componentes: {comps}")


def main():
    global API_URL
    args = parse_args()
    API_URL = args.api_url.rstrip("/")

    if args.sem_rede and args.sem_metricas:
        sair("--sem-rede e --sem-metricas juntos nao fazem nada")
    if args.trend_hours < 6:
        print("trend-hours < 6: o Gold nao consegue prever. Usando 6.")
        args.trend_hours = 6
    args.linhas_hora = max(1, args.linhas_hora)
    args.linhas_hora_hist = max(1, args.linhas_hora_hist)
    args.linhas_arquivo = max(1, args.linhas_arquivo)
    args.historico_dias = max(0, args.historico_dias)
    if args.time_scale > 2:
        print(f"AVISO: time-scale {args.time_scale} distorce as previsoes do Gold. Use 1 para previsoes confiaveis.")
    if args.rede_intervalo >= TTL_ONLINE - 10 and not args.sem_rede:
        print(f"AVISO: --rede-intervalo {args.rede_intervalo}s e perto do TTL de {TTL_ONLINE}s: "
              f"as rigs vao piscar como offline no dashboard.")

    # ---------- preflight
    if not DB["database"]:
        sair("DB_DATABASE nao configurado no .env")
    usa_s3 = not args.dry_run
    if usa_s3 and not BUCKET:
        sair("AWS_BUCKET_BRONZE nao configurado no .env")

    mix = parse_mix(args.mix)
    rigs, colunas_rede = carregar_rigs(args.empresa_id, args.seed)
    if not rigs:
        sair(f"nenhuma maquina encontrada para a empresa {args.empresa_id}. Rode o INSERT de seed primeiro.")
    por_id = {r.id: r for r in rigs}

    # ---------- rig do EDA
    eda_id = None
    if not args.sem_eda:
        eda_id = args.rig_eda if args.rig_eda is not None else rigs[0].id
        if eda_id not in por_id:
            sair(f"--rig-eda {eda_id}: maquina inexistente na empresa {args.empresa_id} ({sorted(por_id)})")

    # ---------- componentes monitorados por rig (GPU em todas + distribuicao dos demais)
    desejado = definir_componentes(rigs, args.seed, eda_id)
    gravar_banco = not (args.sem_banco or args.dry_run)
    print(f"banco em uso: {DB['host']}:{DB['port']}/{DB['database']}")
    if gravar_banco:
        try:
            atualizadas, inseridas = sincronizar_banco(rigs, desejado, eda_id)
            print(f"banco: maquina_componente -> {atualizadas} linhas atualizadas, {inseridas} criadas.")
            rigs, colunas_rede = carregar_rigs(args.empresa_id, args.seed)   # usa exatamente o que ficou no banco
            por_id = {r.id: r for r in rigs}
            # conferencia: o que ficou no banco tem que bater com o plano do mock
            comparaveis = set(LIMITES_PADRAO)
            diverge = [r.id for r in rigs if (r.monitorados & comparaveis) != desejado[r.id]]
            if diverge:
                print(f"AVISO: rigs cujo banco NAO bate com o plano do mock: {diverge} "
                      f"(componente ausente na tabela 'componente'?). O Java vai ver o banco, nao o plano.")
        except mysql.connector.Error as e:
            print(f"AVISO: nao consegui gravar em maquina_componente ({e}). "
                  f"O mock segue, mas o ETL/dashboard NAO vao ver os componentes novos.")
            aplicar_em_memoria(rigs, desejado, eda_id)
    else:
        aplicar_em_memoria(rigs, desejado, eda_id)
        if not args.dry_run:
            print("AVISO: --sem-banco: o banco nao foi alterado; o ETL/dashboard seguem com os componentes do banco "
                  "(o Java pode gerar alerta de componente que o mock nao gera).")

    for r in rigs:
        forcar_limites_unidade(r)
        r.eda = (r.id == eda_id)
        if r.eda:
            forcar_limite_eda(r)

    sem_comp = [r.id for r in rigs if not (r.monitorados & set(PRIMARIA))]
    if sem_comp:
        print(f"AVISO: rigs sem componente monitorado com limite (sem curva): {sem_comp}")
    sem_gpu = [r.id for r in rigs if "gpu" not in r.monitorados]
    if sem_gpu:
        print(f"AVISO: rigs SEM gpu monitorada (componente 'GPU' ausente no banco?): {sem_gpu}")

    # ---------- estados e curvas
    estados = sortear_estados_por_farm(rigs, mix, args.seed)
    for rig in rigs:
        preparar_rig(rig, estados[rig.id], args.trend_hours, args.seed)
    for item in args.estado:
        id_txt, _, est = item.partition("=")
        try:
            rid = int(id_txt)
        except ValueError:
            sair(f"--estado invalido: '{item}' (use ID=ESTADO)")
        if rid not in por_id or est not in ESTADOS:
            sair(f"--estado invalido: '{item}' (maquinas: {sorted(por_id)}; estados: {', '.join(ESTADOS)})")
        if por_id[rid].eda:
            print(f"AVISO: rig {rid} e a rig do EDA: o estado forcado foi ignorado.")
            continue
        preparar_rig(por_id[rid], est, args.trend_hours, args.seed)
    if eda_id is not None:
        preparar_eda(por_id[eda_id], args.trend_hours, args.seed)
    for rid in parse_ids(args.offline):
        if rid in por_id:
            por_id[rid].offline = True
        else:
            print(f"AVISO: --offline {rid}: maquina inexistente na empresa {args.empresa_id}")

    print(f"\nEmpresa {args.empresa_id}: {len(rigs)} rigs | seed {args.seed}")
    print("-" * 100)
    for rig in rigs:
        print(descrever(rig))
    print("-" * 100)
    cont = Counter(r.estado for r in rigs)
    print("Estados: " + ", ".join(f"{e}={cont.get(e, 0)}" for e in ESTADOS))
    for fid in sorted({r.farm_id for r in rigs}):
        cf = Counter(r.estado for r in rigs if r.farm_id == fid)
        print(f"  farm {fid}: " + ", ".join(f"{e}={cf.get(e, 0)}" for e in ESTADOS))
    por_comp = Counter(c for r in rigs for c in r.monitorados)
    print("Rigs por componente: " + ", ".join(
        f"{SIGLAS.get(c, c)}={por_comp.get(c, 0)}" for c in ORDEM_COMPONENTES))
    if eda_id is not None:
        cv = por_id[eda_id].curvas[PRIMARIA["cpu"]]
        print(f"Rig do EDA: rig {eda_id} | CPU {valor_curva(cv, -EDA_HORAS_RAMPA):.1f}% (-72h) -> "
              f"{valor_curva(cv, 0):.1f}% (agora), limite {cv.hi:.0f}%, "
              f"cruza em ~{(cv.hi - valor_curva(cv, 0)) / cv.slope:.1f} h")
    print(f"Tempos: raw a cada {args.interval}s | redis/API a cada {args.rede_intervalo}s | "
          f"historico antigo: {args.historico_dias}d" + (" (desligado)" if not args.historico_dias else "") + "\n")

    s3 = None
    if usa_s3:
        s3 = boto3.client("s3", region_name=REGION)
        try:
            s3.head_bucket(Bucket=BUCKET)
        except ClientError as e:
            sair(f"sem acesso ao bucket '{BUCKET}': {e}. Credenciais expiradas? Atualize o .env.")
        except BotoCoreError as e:
            sair(f"erro ao falar com a AWS: {e}")

    if not args.sem_rede and not args.dry_run:
        faltam = {"download_mbps", "upload_mbps"} - colunas_rede
        if faltam:
            print(f"AVISO: integridade_rede nao tem {sorted(faltam)}: o servidor TS vai devolver 500. "
                  f"Rode o ALTER TABLE antes.")
        if not api_alcancavel():
            print(f"AVISO: {API_URL} nao responde agora. O mock continua tentando a cada ciclo.")

    # ---------- execucao
    inicio = agora_local()
    parar = threading.Event()
    thread = None

    if not args.sem_rede and not args.once:
        thread = threading.Thread(target=loop_rede, args=(s3, rigs, args, inicio, parar), daemon=True)
        thread.start()

    numero, ultimo = 1, None
    try:
        if not args.sem_metricas:
            if args.historico_dias > 0:
                try:
                    enviar_historico(s3, args, rigs, inicio)
                except ClientError as e:
                    if e.response.get("Error", {}).get("Code") in ERROS_AWS_FATAIS:
                        sair(f"credenciais AWS invalidas/expiradas ({e}). Atualize o .env e rode de novo.")
                    print(f"historico: erro no S3, seguindo sem ele: {e}")
                except BotoCoreError as e:
                    print(f"historico: erro de rede com a AWS, seguindo sem ele: {e}")
            ultimo = enviar_rodada(s3, args, rigs, inicio, None, numero, backfill=True)

        if args.once:
            if not args.sem_rede:
                ciclo_rede(s3, rigs, args, inicio, 1, set())
            print("Done.")
            return

        print(f"Modo continuo: metricas a cada {args.interval}s, rede (API + medicoes) a cada {args.rede_intervalo}s. Ctrl+C para parar.")
        while True:
            if args.sem_metricas:
                time.sleep(1)
                continue
            time.sleep(args.interval)
            numero += 1
            try:
                ultimo = enviar_rodada(s3, args, rigs, inicio, ultimo, numero, backfill=False)
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") in ERROS_AWS_FATAIS:
                    sair(f"credenciais AWS invalidas/expiradas ({e}). Atualize o .env e rode de novo.")
                print(f"erro no S3, tento de novo na proxima rodada: {e}")
            except BotoCoreError as e:
                print(f"erro de rede com a AWS, tento de novo na proxima rodada: {e}")
    except KeyboardInterrupt:
        print("\nParando...")
    finally:
        parar.set()
        if thread:
            thread.join(timeout=5)
        print(f"Encerrado apos {numero} rodadas de metricas.")


if __name__ == "__main__":
    main()