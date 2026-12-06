#!/usr/bin/env python3
"""
MOCK DE DADOS - CryptoSight
===========================

Simula o que o coletor real faz, SEM criar nada no banco (so le):

  1) METRICAS  -> CSVs de CPU/RAM/Disco/Swap/... no bucket BRONZE (metrics/AAAA/MM/DD/...)
                  Gera so as colunas dos componentes MONITORADOS de cada maquina
                  (maquina_componente.monitorado = 1) e usa limite_min/limite_max do banco.
                  Backfill de 24h + loop continuo, com rampas lineares e ruido minimo
                  (regressao do Gold -> R2 alto -> "risco previsto").

  1b) HISTORICO -> (NOVO) dias ANTES das 24h do backfill, enviados UMA vez na partida.
                  Toda rig recebe de 1 a N episodios de pico (dia + hora + componente)
                  em que o valor passa do limite_max, mesmo as rigs "normal".
                  Fora dos picos a rig descansa na base. Leve: poucas linhas por hora,
                  1 arquivo pequeno por rig por dia, e NAO e repetido a cada loop.

  2) REDE (API) -> POST no servidor TypeScript (/api/v1/dispositivo/cadastro), igual a
                  captura em Python, a cada 60s (e nao a cada 1s). Vai para MySQL
                  (integridade_rede) e Redis, NAO para o bucket. A qualidade da rede (latencia,
                  jitter, perda, download, upload) PIORA junto com a pressao da maquina.

  3) MEDICOES  -> 1 JSON por farm no BRONZE (medicoes/ano=.../mes=.../dia=.../*.json) com
                  latencia_pool, latencia_dns e latencia_gateway, tambem a cada 60s.
                  Acompanha a saude das rigs da farm (farm com rigs criticas = rede pior).

Estados de cada maquina (sorteados com a seed, iguais para quem rodar):
  normal    : tudo estavel, longe do limite
  rising    : hoje esta normal, mas sobe e entra em atencao em ~1.5 a 6 h  (risco previsto)
  attention : perto do limite (a menos de 10%), subindo devagar
  critical  : acima do limite_max e continua alto

TEMPOS (variaveis no topo do arquivo, ou flags):
  INTERVALO_RAW_S    segundos entre rodadas de metricas enviadas ao bronze (raw)   [--interval]
  INTERVALO_REDIS_S  segundos entre ciclos de rede (API -> Redis/MySQL) + medicoes [--rede-intervalo]

USO
  pip install boto3 mysql-connector-python python-dotenv tzdata

  python mock_dados.py                       # empresa 1, historico + backfill 24h + loop
  python mock_dados.py -e 2                  # outra empresa (o id NAO fica no .env)
  python mock_dados.py --api-url http://IP-DA-EC2:3000   # servidor TS em outro lugar (NAO fica no .env)
  python mock_dados.py --once                # so o historico + 1 ciclo de rede
  python mock_dados.py --historico-dias 30   # historico antigo de 30 dias (enche o filtro 30d)
  python mock_dados.py --historico-dias 0    # nao envia o historico antigo
  python mock_dados.py --sujeira 0.2         # 20% das medicoes de farm vem sujas (nulo/texto/outlier)
  python mock_dados.py --estado 3=critical --estado 7=rising   # forca estados
  python mock_dados.py --offline 5,9         # rigs 5 e 9 ficam offline (sem rede/live)
  python mock_dados.py --dry-run             # nao usa AWS nem API: grava em ./mock_saida
  python mock_dados.py --sem-rede            # so metricas
  python mock_dados.py --sem-metricas        # so rede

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

API_URL = "http://localhost:3000"      # padrao; troque com --api-url (nao fica no .env)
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
PERCENT = {"cpu_percent", "ram_percent", "swap_memory_percent", "gpu_usage"}

# usados so se o banco estiver com limite NULL
LIMITES_PADRAO = {
    "cpu": (10, 85),
    "ram": (10, 90),
    "swap": (0, 90),
    "disco": (0, 700),
    "temperatura": (30, 80),
    "gpu": (0, 90),
    "ventoinha": (600, 4500),
}

MARGEM_ATENCAO = 0.10                      # atencao = a menos de 10% do limite
HORAS_ATE_ATENCAO = [1.5, 2, 2, 3, 4, 6]   # "rising" entra em atencao nesse prazo
MIX_PADRAO = {"rising": 0.35, "attention": 0.20, "critical": 0.15}
ESTADOS = ("normal", "rising", "attention", "critical")

# Acima do limite o Gold (tendencia_critica) so diz "agravando"/"recuperando" se |inclinacao| > 0,5% do
# limite por hora (ultimas 6 medias horarias); abaixo disso mostra "estavel". Toda subida/descida do mock
# fica acima disso (com folga) e nao ha patamar plano no pico, entao o KPI nunca cai em "estavel".
SLOPE_MIN = 0.012       # inclinacao minima das rampas (fracao do limite por hora)

SIGMA_NORMAL = 0.004    # ruido (fracao do limite) de quem nao tem tendencia
SIGMA_ALVO = 0.0004     # ruido minimo de quem tem tendencia -> R2 alto
TAXA_NULO = 0.01        # chance do "agente nao conseguiu medir" (download/upload null)
TTL_ONLINE = 90         # TTL do Redis no servidor TS


# ============================================================ TEMPOS E HISTORICO (edite aqui)

INTERVALO_RAW_S = 120          # segundos entre rodadas de metricas enviadas ao bronze (raw)
INTERVALO_REDIS_S = 60        # segundos entre ciclos de rede (API -> Redis/MySQL) + medicoes de farm
                              # precisa ficar abaixo do TTL_ONLINE (90s), senao as rigs piscam offline
HISTORICO_DIAS = 7            # dias de historico antigo (0 desliga). Leve: 1 arquivo pequeno por rig por dia


# ============================================================ utilidades

def sair(msg):
    print(f"\nERRO: {msg}", file=sys.stderr)
    sys.exit(1)


def txt(v):
    return v.decode() if isinstance(v, (bytes, bytearray)) else str(v)


def agora_local():
    """Hora de Sao Paulo (naive). Sem tzdata no Windows cai no relogio local."""
    if ZoneInfo is not None:
        try:
            return datetime.now(ZoneInfo(FUSO_COLETOR)).replace(tzinfo=None)
        except Exception:
            pass
    return datetime.now()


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
    alvos: set = field(default_factory=set)     # componentes com tendencia
    curvas: dict = field(default_factory=dict)  # coluna -> Curva
    offline: bool = False
    rng_csv: random.Random = None
    rng_rede: random.Random = None
    rng_hist: random.Random = None             # ruido do historico antigo (separado: nao mexe no backfill)
    picos_hist: list = field(default_factory=list)  # episodios de pico do historico antigo


# ============================================================ banco (SO LEITURA)

def carregar_rigs(empresa_id, seed):
    try:
        con = mysql.connector.connect(**DB)
    except mysql.connector.Error as e:
        sair(f"nao consegui conectar no banco ({DB['host']}:{DB['port']}): {e}")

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
            por_maquina.setdefault(id_maq, {})[txt(nome).strip()] = (monitorado, lo, hi)

        cur.execute("SHOW COLUMNS FROM integridade_rede")
        colunas_rede = {txt(r[0]) for r in cur.fetchall()}
    finally:
        cur.close()
        con.close()

    rigs = [montar_rig(f, s, m, mac, por_maquina.get(m, {}), seed) for f, s, m, mac in maquinas]
    return rigs, colunas_rede


def montar_rig(farm_id, sessao_id, maq_id, mac, componentes, seed):
    mac = txt(mac).strip().lower().replace("-", ":")
    monitorados = {n for n, (mon, _, _) in componentes.items() if mon in (1, True)}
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
    """Valores fixos por maquina (o que nao importa para previsao fica estavel)."""
    return {
        "freq": rng.uniform(2.2, 3.8),
        "swap_total": rng.choice([8.0, 16.0, 32.0]),
        "up": rng.uniform(5, 40),
        "down": rng.uniform(20, 90),
        "lat_base": rng.uniform(18, 55),
        "lat_pico": rng.uniform(150, 260),
        "jit_base": rng.uniform(1.5, 5),
        "jit_pico": rng.uniform(18, 35),
        "perda_base": rng.uniform(0.0, 0.4),
        "perda_pico": rng.uniform(2.5, 7.0),
    }


# ============================================================ curvas

def limites_coluna(col, componente, lim):
    fb_lo, fb_hi = LIMITES_PADRAO[componente]
    lo = float(lim[0]) if lim and lim[0] is not None else float(fb_lo)
    hi = float(lim[1]) if lim and lim[1] is not None else float(fb_hi)
    teto = 100.0 if col in PERCENT else hi * 1.15
    piso = max(lo * 1.2, hi * 0.15)
    return lo, hi, teto, piso


def segmento(c, t, v_ini, slope):
    """Um ciclo: sobe -> segura no pico -> recupera devagar (reta longa) -> descansa."""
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
    """
    Curva de UMA metrica em funcao do tempo t (horas; t=0 e o inicio da execucao,
    t<0 e o passado do backfill). Backfill e ao vivo seguem a MESMA curva.
    """
    lo, hi, teto, piso = limites_coluna(col, componente, lim)
    teto_p = teto * 0.985                       # pico abaixo do teto
    folga = max(teto_p / hi - 1.0, 0.01)        # quanto da pra passar do limite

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

    # o historico inteiro cabe acima do piso; abaixo de 0,6% do limite/h o Gold chama de "estavel"
    slope = max(min(slope, (v0 - piso) / (horas_hist + 1)), hi * SLOPE_MIN)
    # o ciclo descansa onde o historico comecou (sem degrau entre passado e futuro)
    base = max(piso * 1.05, min(base, v0 - slope * horas_hist))

    c = Curva(
        hi=hi, teto=teto, piso=piso, base=base, v0=v0, slope=slope, pico=pico,
        hold=0.0,                                  # sem patamar no pico: plano = "estavel" no KPI do Gold
        rec=(pico - base) / 0.2,                   # queda seca (~12 min): nao fica 'virando' acima do limite
        rest=rng.uniform(1, 3),
        slope2=hi * rng.uniform(0.014, 0.025),
        sigma=hi * SIGMA_ALVO,
    )
    c.dur1 = segmento(c, 0, c.v0, c.slope)[1]
    c.dur2 = segmento(c, 0, c.base, c.slope2)[1]
    return c


def valor_curva(c, t):
    if c.slope <= 0:
        return c.base
    if t < 0:
        return c.v0 + c.slope * t
    if t < c.dur1:
        return segmento(c, t, c.v0, c.slope)[0]
    t = (t - c.dur1) % c.dur2
    return segmento(c, t, c.base, c.slope2)[0]


def valor_no_tempo(c, t, rng):
    v = valor_curva(c, t) + rng.gauss(0, c.sigma)
    return max(c.piso * 0.9, min(v, c.teto))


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
    """Aplica o mix DENTRO de cada farm, para todas receberem alertas/criticidade.
    Antes o sorteio era global e a farm de id menor podia ficar com tudo. Continua deterministico
    pela seed. Cada farm com 1+ rig recebe pelo menos 1 rig fora do 'normal'."""
    por_farm = {}
    for r in rigs:
        por_farm.setdefault(r.farm_id, []).append(r)

    ordem_garantia = sorted(mix, key=lambda e: -mix[e])      # estado de maior fracao do mix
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


# ============================================================ rede (acoplada a pressao da maquina)

def pressao(rig, t):
    """Quao perto do limite a maquina esta (0.4 = tranquila, >1.0 = estourou)."""
    razoes = []
    for comp in rig.alvos:
        cv = rig.curvas[PRIMARIA[comp]]
        razoes.append(valor_curva(cv, t) / cv.hi)
    return max(razoes) if razoes else 0.4


def fator_degradacao(rig, t):
    """0 = rede saudavel ... 1 = rede critica, conforme a pressao da maquina."""
    return min(1.0, max(0.0, (pressao(rig, t) - 0.80) / 0.25))


def qualidade_rede(rig, t, rng):
    """Latencia/jitter/perda sobem e a vazao cai conforme a maquina aperta."""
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
    Modo normal (antigo=False): igual ao de sempre (backfill 24h e ao vivo).
    Modo historico antigo (antigo=True): cada componente descansa na base e, durante um
    episodio de pico (picos_ativos = {coluna: valor}), passa do limite_max.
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
            if picos_ativos and col in picos_ativos:
                val = picos_ativos[col] + rng.gauss(0, cv.hi * 0.01)
                v[col] = min(cv.teto, max(val, cv.hi * 1.003))
            else:
                val = cv.base + rng.gauss(0, cv.hi * SIGMA_NORMAL)
                v[col] = max(cv.piso * 0.9, min(val, cv.teto))
    else:
        v = {col: valor_no_tempo(cv, t, rng) for col, cv in rig.curvas.items()}

    if "cpu" in mon:
        c["cpu_percent"] = f"{v['cpu_percent']:.2f}"
        c["cpu_frequency"] = f"{max(1.0, pf['freq'] + g(0, 0.03)):.2f}"
    if "ram" in mon:
        c["ram_percent"] = f"{v['ram_percent']:.2f}"
    if "swap" in mon:
        pct = v["swap_memory_percent"]
        c["swap_memory_total"] = f"{pf['swap_total']:.2f}"
        c["swap_memory_used"] = f"{pf['swap_total'] * pct / 100:.2f}"
        c["swap_memory_percent"] = f"{pct:.2f}"
    if "rede" in mon:
        q = qualidade_rede(rig, t, rng)
        c["upload_speed"] = f"{q['upload']:.2f}"
        c["download_speed"] = f"{q['download']:.2f}"
    if "temperatura" in mon:
        c["temperature"] = f"{v['temperature']:.2f}"
    if "ventoinha" in mon:
        c["fans_speed"] = str(int(v["fans_speed"]))
    if "disco" in mon:
        c["disk"] = f"{v['disk']:.2f}"
    if "gpu" in mon:
        gpu = v["gpu_usage"]
        c["gpu_usage"] = f"[{gpu:.2f}]"
        c["gpu_energy"] = f"[{60 + gpu * 2.4 + g(0, 2):.2f}]"
        c["gpu_temp"] = f"[{32 + gpu * 0.5 + g(0, 0.8):.2f}]"
        c["gpu_fan_speed"] = f"[{min(100, max(20, 25 + gpu * 0.6 + g(0, 1.5))):.0f}]"

    return ";".join(c[col] for col in CSV_COLUMNS)


def gerar_csv(rig, instantes, inicio, escala):
    linhas = [";".join(CSV_COLUMNS)]
    for ts in instantes:
        t = horas_desde(inicio, escala, ref=ts)
        linhas.append(gerar_linha(rig, ts.strftime("%Y-%m-%d %H:%M:%S"), t))
    return ("\n".join(linhas) + "\n").encode("utf-8")


def instantes_backfill(agora, horas, linhas_por_hora):
    """Linhas igualmente espacadas a partir de uma hora cheia: todo bucket horario fica completo."""
    inicio_h = agora.replace(minute=0, second=0, microsecond=0) - timedelta(hours=horas - 1)
    passo = 3600.0 / max(linhas_por_hora, 1)
    out, i = [], 0
    while True:
        ts = inicio_h + timedelta(seconds=i * passo)
        if ts > agora:
            break
        out.append(ts)
        i += 1
    # a grade de 15 em 15 min deixava a ultima leitura ate 15 min no passado (> MINUTOS_OFFLINE da ETL
    # = rig offline). A ultima linha agora e SEMPRE o momento em que o script rodou.
    agora_s = agora.replace(microsecond=0)
    if not out or out[-1] < agora_s:
        out.append(agora_s)
    return out


def instantes_ao_vivo(ultimo, agora, linhas):
    passo = (agora - ultimo).total_seconds() / linhas
    return [ultimo + timedelta(seconds=passo * (i + 1)) for i in range(linhas)]


def chave_s3(empresa_id, mac, when):
    # o raw2trusted exige: metrics/AAAA/MM/DD/<empresa>-<...>.csv
    return (f"metrics/{when:%Y}/{when:%m}/{when:%d}/"
            f"{empresa_id}-{when:%Y-%m-%d_%H-%M-%S}-{mac.replace(':', '-')}.csv")


ERROS_AWS_FATAIS = {"ExpiredToken", "ExpiredTokenException", "InvalidAccessKeyId",
                    "SignatureDoesNotMatch", "InvalidToken", "AccessDenied"}


def enviar_rodada(s3, args, rigs, inicio, ultimo, numero, backfill):
    t0 = time.monotonic()
    agora = agora_local()
    if backfill:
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
    return when


# ============================================================ historico antigo (picos garantidos)

def planejar_picos(rig, ini_hist, ultimo_pico, picos_max, seed):
    """Sorteia de 1 a picos_max episodios de pico (dia + hora + componente) no historico antigo.
    Independe do estado da rig: uma rig 'normal' tambem tem seu pico, so que la no passado."""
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
        col = rng.choice(cols)
        cv = rig.curvas[col]
        folga = max(cv.teto * 0.985 / cv.hi - 1.0, 0.01)
        valor = cv.hi * (1 + folga * rng.uniform(0.15, 0.9))   # de "estourou pouco" a "estourou muito"
        picos.append({"col": col, "inicio": inicio,
                      "fim": inicio + timedelta(hours=dur), "valor": valor})
    return picos


def gerar_csv_historico(rig, instantes, inicio):
    linhas = [";".join(CSV_COLUMNS)]
    for ts in instantes:
        t = horas_desde(inicio, 1.0, ref=ts)
        ativos = {p["col"]: p["valor"] for p in rig.picos_hist if p["inicio"] <= ts < p["fim"]}
        linhas.append(gerar_linha(rig, ts.strftime("%Y-%m-%d %H:%M:%S"), t,
                                  rng=rig.rng_hist, antigo=True, picos_ativos=ativos))
    return ("\n".join(linhas) + "\n").encode("utf-8")


def enviar_historico(s3, args, rigs, inicio):
    """Historico antigo, enviado UMA vez na partida: 1 arquivo pequeno por rig por dia.
    Termina antes do backfill de 24h, entao nao interfere na regressao/previsao do Gold.
    A chave e deterministica: rodar de novo no mesmo dia sobrescreve em vez de duplicar."""
    t0 = time.monotonic()
    agora = agora_local()
    hoje = agora.replace(hour=0, minute=0, second=0, microsecond=0)
    inicio_bf = agora.replace(minute=0, second=0, microsecond=0) - timedelta(hours=args.trend_hours - 1)
    ini_hist = hoje - timedelta(days=args.historico_dias)
    passo = timedelta(hours=1) / 2      # 2 linhas por hora: historico leve para a ETL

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
    for rig in rigs:
        rig.picos_hist = planejar_picos(rig, ini_hist, ultimo_pico, 3, args.seed)   # 1 a 3 picos por rig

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
    sem_medida = rng.random() < TAXA_NULO     # agente nao conseguiu medir -> null (a API aceita)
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
    """Medicao da farm: piora conforme a media de degradacao das rigs dela."""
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
    """Um JSON por farm no bronze, no mesmo formato do gerador antigo de medicoes."""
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
        except Exception as erro:       # API fora do ar, timeout...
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
                   help="horas de historico (minimo 6 para o Gold prever; 24 = R2 mais firme)")
    p.add_argument("--linhas-hora", type=int, default=4, help="linhas por hora no backfill")
    p.add_argument("--linhas-arquivo", type=int, default=4, help="linhas por arquivo ao vivo")
    p.add_argument("--interval", type=int, default=INTERVALO_RAW_S,
                   help=f"segundos entre rodadas de metricas enviadas ao raw (padrao {INTERVALO_RAW_S}, variavel INTERVALO_RAW_S)")
    p.add_argument("--rede-intervalo", type=int, default=INTERVALO_REDIS_S,
                   help=f"segundos entre ciclos de rede: API/Redis + medicoes de farm "
                        f"(padrao {INTERVALO_REDIS_S}, variavel INTERVALO_REDIS_S; TTL do Redis = {TTL_ONLINE}s)")
    p.add_argument("--historico-dias", type=int, default=HISTORICO_DIAS,
                   help=f"dias de historico antigo com pico garantido por rig (padrao {HISTORICO_DIAS}, 0 desliga)")
    p.add_argument("--sujeira", type=float, default=0.0,
                   help="fracao das medicoes de farm enviadas sujas (nulo/texto/outlier). Ex.: 0.2")
    p.add_argument("--time-scale", type=float, default=1.0,
                   help="acelera a tendencia ao vivo (60 = 1 min real vale 1 h). Distorce previsoes.")
    p.add_argument("--mix", default=",".join(f"{k}={v}" for k, v in MIX_PADRAO.items()),
                   help="fracao de maquinas por estado, ex.: rising=0.35,attention=0.2,critical=0.15")
    p.add_argument("--estado", action="append", default=[], metavar="ID=ESTADO",
                   help="forca o estado de uma maquina (repita a flag). Ex.: --estado 3=critical")
    p.add_argument("--offline", default="", help="ids de maquinas offline, ex.: 5,9")
    p.add_argument("--seed", type=int, default=42, help="mesma seed = mesmos estados para todo mundo")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--once", action="store_true", help="historico + 1 ciclo de rede e encerra")
    p.add_argument("--sem-rede", action="store_true")
    p.add_argument("--sem-metricas", action="store_true")
    p.add_argument("--dry-run", action="store_true",
                   help="nao usa AWS nem API: grava os CSVs em ./mock_saida")
    return p.parse_args()


def descrever(rig, escala=1.0):
    alvos = ", ".join(
        f"{c} {valor_curva(rig.curvas[PRIMARIA[c]], 0):.1f}/{rig.curvas[PRIMARIA[c]].hi:.0f}"
        for c in sorted(rig.alvos)
    ) or "-"
    off = " OFFLINE" if rig.offline else ""
    return (f"rig {rig.id:>2} | farm {rig.farm_id} sessao {rig.sessao_id} | {rig.mac} | "
            f"{rig.estado:<9} | {alvos}{off}")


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
    usa_s3 = not args.dry_run          # metricas e medicoes de farm vao para o bronze
    if usa_s3 and not BUCKET:
        sair("AWS_BUCKET_BRONZE nao configurado no .env")

    mix = parse_mix(args.mix)
    rigs, colunas_rede = carregar_rigs(args.empresa_id, args.seed)
    if not rigs:
        sair(f"nenhuma maquina encontrada para a empresa {args.empresa_id}. Rode o INSERT de seed primeiro.")

    por_id = {r.id: r for r in rigs}
    sem_comp = [r.id for r in rigs if not (r.monitorados & set(PRIMARIA))]
    if sem_comp:
        print(f"AVISO: rigs sem componente monitorado com limite (sem curva): {sem_comp}")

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
        preparar_rig(por_id[rid], est, args.trend_hours, args.seed)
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
    print("Componentes monitorados: " + ", ".join(sorted(set().union(*(r.monitorados for r in rigs)))))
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
            # historico antigo primeiro (uma unica vez), depois o backfill de 24h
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