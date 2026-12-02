#tutorial:
# Execucao padrao: gera 24 horas de historico e continua enviando dados
# python upload_csvs_company.py --empresa-id 2
# Para encerrar: Ctrl+C
# Para enviar somente o historico inicial: adicione --once
"""
Mock de CSVs do coletor -> bucket BRONZE (nao roda ETL).

Estados por maquina:
  normal    : valores estaveis na faixa confortavel (sem risco previsto)
  attention : perto do limite, subindo devagar (vira critico em algumas horas)
  critical  : estourou o limite ha algumas horas e continua alto
  rising    : AGORA esta normal, mas vem subindo e vai entrar em atencao
              em ~1.5 a 6 horas (e em critico depois) -> gera "risco previsto"

Funcionamento:
  Rodada 1 (backfill): cada maquina recebe 1 arquivo com as ultimas
  --trend-hours horas de historico (o Gold precisa de >= 6 horas para prever).
  Por padrao, a cada --interval segundos cada maquina envia 1 arquivo novo
  com timestamps de agora. A curva de cada metrica e uma funcao continua do
  tempo (backfill e ao vivo seguem a MESMA curva), entao a tendencia continua
  de verdade. --time-scale acelera essa tendencia (60 = 1 minuto real vale
  1 hora de tendencia), mas distorce as previsoes do Gold: para previsoes
  confiaveis use 1 (ou um valor baixo).

Exemplos:
  # estrutura ja existe: gera historico e continua em loop (padrao)
  python upload_csvs_company_ajustado.py --empresa-id 2

  # cria farms/sessoes/maquinas novas e continua em loop
  python upload_csvs_company_ajustado.py --empresa-id 2 --create-farms 2 \
      --sessions-per-farm 3 --machines-per-session 5 --mac-prefix aa:bb:cc

  # uma unica rodada, sem loop
  python upload_csvs_company_ajustado.py --empresa-id 2 --once
"""

import os
import time
import argparse
import random
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

from dotenv import load_dotenv
import boto3
import mysql.connector

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None


ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / '.env')

DB = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT') or 3306),
    'user': os.getenv('DB_USER', 'root'),
    'password': os.getenv('DB_PASSWORD', ''),
    'database': os.getenv('DB_DATABASE') or os.getenv('DB_NAME'),
}

BUCKET = os.getenv('AWS_BUCKET_BRONZE') or os.getenv('AWS_BUCKET_RAW')
REGION = os.getenv('AWS_DEFAULT_REGION') or None

if not BUCKET:
    raise SystemExit('AWS_BUCKET_BRONZE / AWS_BUCKET_RAW not configured in .env')

FUSO_COLETOR = 'America/Sao_Paulo'

CSV_COLUMNS = [
    'user', 'cpu_percent', 'cpu_frequency', 'ram_percent', 'swap_memory_total', 'swap_memory_used', 'swap_memory_percent',
    'upload_speed', 'download_speed', 'temperature', 'fans_speed', 'disk', 'gpu_usage', 'gpu_energy', 'gpu_temp', 'gpu_fan_speed', 'timestamp'
]

COMPONENTE_COLUNAS = {
    'cpu': ['cpu_percent', 'cpu_frequency'],
    'ram': ['ram_percent'],
    'swap': ['swap_memory_total', 'swap_memory_used', 'swap_memory_percent'],
    'rede': ['upload_speed', 'download_speed'],
    'temperatura': ['temperature'],
    'ventoinha': ['fans_speed'],
    'disco': ['disk'],
    'gpu': ['gpu_usage', 'gpu_energy', 'gpu_temp', 'gpu_fan_speed'],
}

MAPA_PRIMARIA = {
    'cpu': 'cpu_percent',
    'ram': 'ram_percent',
    'swap': 'swap_memory_percent',
    'rede': 'download_speed',
    'temperatura': 'temperature',
    'ventoinha': 'fans_speed',
    'disco': 'disk',
    'gpu': 'gpu_usage',
}

MARGEM_ATENCAO = 0.10

HORAS_ATE_ATENCAO = [1.5, 2, 2, 3, 4, 6]

# mais maquinas normais (antes eram so 15%), para a demo mostrar o contraste
PESOS_HOJE = {'rising': 0.30, 'critical': 0.15, 'attention': 0.20}

LIMITES_PADRAO = {
    'cpu': (10, 85),
    'ram': (10, 90),
    'swap': (0, 90),
    'temperatura': (30, 80),
    'gpu': (0, 90),
    'disco': (0, 700),
    'ventoinha': (600, 4500),
    'rede': (0, 100),
}

FALLBACK_LIMITES = {
    'cpu_percent': LIMITES_PADRAO['cpu'],
    'ram_percent': LIMITES_PADRAO['ram'],
    'swap_memory_percent': LIMITES_PADRAO['swap'],
    'temperature': LIMITES_PADRAO['temperatura'],
    'gpu_usage': LIMITES_PADRAO['gpu'],
    'disk': LIMITES_PADRAO['disco'],
    'fans_speed': LIMITES_PADRAO['ventoinha'],
}

PERCENT = {'cpu_percent', 'ram_percent', 'swap_memory_percent', 'gpu_usage'}
COL_PARA_COMPONENTE = {v: k for k, v in MAPA_PRIMARIA.items()}

# ruido por leitura, em fracao do limite maximo
SIGMA_LIMPO = 0.0002
SIGMA_RUIDOSO = 0.0002


# ---------------------------------------------------------------- utilidades

def agora_local():
    if ZoneInfo is not None:
        try:
            return datetime.now(ZoneInfo(FUSO_COLETOR)).replace(tzinfo=None)
        except Exception:
            pass
    return datetime.now()


def txt(v):
    return v.decode() if isinstance(v, (bytes, bytearray)) else str(v)


# ---------------------------------------------------------------- banco

def connect_db():
    return mysql.connector.connect(**DB)


def list_machines(cursor, empresa_id):
    cursor.execute(
        """
        SELECT f.id, s.id, m.id, m.mac_address
        FROM empresa e
        JOIN farm f ON f.id_empresa = e.id
        JOIN sessao s ON s.id_farm = f.id
        JOIN maquina m ON m.id_sessao = s.id
        WHERE e.id = %s
        ORDER BY f.id, s.id, m.id
        """,
        (empresa_id,)
    )
    return cursor.fetchall()


def list_sessions(cursor, empresa_id):
    cursor.execute(
        """
        SELECT f.id, s.id
        FROM farm f
        JOIN sessao s ON s.id_farm = f.id
        WHERE f.id_empresa = %s
        ORDER BY f.id, s.id
        """,
        (empresa_id,)
    )
    return [(r[0], r[1]) for r in cursor.fetchall()]


def ensure_row(cursor, conexao, table, required_values):
    # usa a mesma conexao (antes abria uma conexao nova a cada chamada)
    cur = conexao.cursor(buffered=True)
    try:
        if 'mac_address' in required_values:
            cur.execute(f"SELECT id FROM {table} WHERE mac_address = %s", (required_values['mac_address'],))
            r = cur.fetchone()
            if r:
                return r[0]
        elif table in ('farm', 'sessao'):
            # nao duplica farm/sessao ao rodar de novo com --create-farms
            chave = 'id_empresa' if table == 'farm' else 'id_farm'
            cur.execute(f"SELECT id FROM {table} WHERE {chave} = %s AND nome = %s",
                        (required_values[chave], required_values['nome']))
            r = cur.fetchone()
            if r:
                return r[0]
        if table == 'empresa' and 'nome_fantasia' in required_values:
            cur.execute("SELECT id FROM empresa WHERE nome_fantasia = %s", (required_values['nome_fantasia'],))
            r = cur.fetchone()
            if r:
                return r[0]

        try:
            cur.execute(f"SHOW COLUMNS FROM {table}")
            cols = cur.fetchall()
        except Exception:
            cols = []

        insert_cols = list(required_values.keys())
        insert_vals = [required_values[c] for c in insert_cols]

        unique_cols = set()
        try:
            cur.execute(f"SHOW INDEX FROM {table}")
            for idx in cur.fetchall():
                if len(idx) >= 5:
                    non_unique = idx[1]
                    key_name = txt(idx[2])
                    column_name = txt(idx[4])
                    if non_unique == 0 and key_name != 'PRIMARY':
                        unique_cols.add(column_name)
        except Exception:
            pass

        for col in cols:
            field, coltype, null_ok, key, default, extra = col
            field, coltype, null_ok, extra = txt(field), txt(coltype).lower(), txt(null_ok), txt(extra).lower()
            if field in insert_cols or 'auto_increment' in extra:
                continue
            if default is not None or null_ok == 'YES':
                continue
            if field in unique_cols:
                if 'int' in coltype:
                    insert_cols.append(field)
                    insert_vals.append(random.randint(1, 10_000_000))
                    continue
                if 'char' in coltype or 'text' in coltype:
                    insert_cols.append(field)
                    insert_vals.append(uuid.uuid4().hex)
                    continue
            if any(t in coltype for t in ('int', 'decimal', 'float', 'double', 'bit')):
                insert_cols.append(field)
                insert_vals.append(0)
            else:
                insert_cols.append(field)
                insert_vals.append('')

        cols_sql = ', '.join(insert_cols)
        placeholders = ', '.join(['%s'] * len(insert_vals))
        cur.execute(f"INSERT INTO {table} ({cols_sql}) VALUES ({placeholders})", tuple(insert_vals))
        conexao.commit()
        return cur.lastrowid
    finally:
        cur.close()


def ensure_farm(cursor, conexao, id_empresa, nome=None):
    vals = {'id_empresa': id_empresa, 'nome': nome or f'farm_{uuid.uuid4().hex[:6]}'}
    return ensure_row(cursor, conexao, 'farm', vals)


def ensure_sessao(cursor, conexao, id_farm, nome=None):
    vals = {'id_farm': id_farm, 'nome': nome or f'sessao_{uuid.uuid4().hex[:6]}'}
    return ensure_row(cursor, conexao, 'sessao', vals)


def ensure_maquina(cursor, conexao, id_sessao, mac):
    mac_norm = str(mac).strip().lower().replace('-', ':')
    mid = ensure_row(cursor, conexao, 'maquina', {'id_sessao': id_sessao, 'mac_address': mac_norm})
    try:
        cursor.execute("UPDATE maquina SET mac_address = %s WHERE id = %s", (mac_norm, mid))
        conexao.commit()
    except Exception:
        pass
    try:
        cursor.execute("UPDATE maquina SET id_sessao = %s WHERE id = %s", (id_sessao, mid))
        conexao.commit()
    except Exception:
        pass
    return mid


def ensure_componentes(cursor, conexao, nomes):
    ids = {}
    for n in nomes:
        cursor.execute("SELECT id FROM componente WHERE nome = %s", (n,))
        r = cursor.fetchone()
        if r:
            ids[n] = r[0]
            continue
        cursor.execute("INSERT INTO componente (nome) VALUES (%s)", (n,))
        conexao.commit()
        ids[n] = cursor.lastrowid
    return ids


def ensure_maquina_componente(cursor, conexao, id_maquina, id_componente, nome=None):
    lim_min, lim_max = LIMITES_PADRAO.get((nome or '').strip().lower(), (None, None))
    cursor.execute("SELECT id FROM maquina_componente WHERE id_maquina = %s AND id_componente = %s", (id_maquina, id_componente))
    r = cursor.fetchone()
    if r:
        cursor.execute(
            "UPDATE maquina_componente SET monitorado = 1, "
            "limite_min = COALESCE(limite_min, %s), limite_max = COALESCE(limite_max, %s) WHERE id = %s",
            (lim_min, lim_max, r[0])
        )
        conexao.commit()
        return r[0]
    cursor.execute(
        "INSERT INTO maquina_componente (id_maquina, id_componente, monitorado, limite_min, limite_max) VALUES (%s, %s, 1, %s, %s)",
        (id_maquina, id_componente, lim_min, lim_max)
    )
    conexao.commit()
    return cursor.lastrowid


def garantir_limites(cursor, conexao, empresa_id):
    total = 0
    for nome, (lim_min, lim_max) in LIMITES_PADRAO.items():
        cursor.execute(
            """
            UPDATE maquina_componente mc
            JOIN componente c ON c.id = mc.id_componente
            JOIN maquina m ON m.id = mc.id_maquina
            JOIN sessao s ON s.id = m.id_sessao
            JOIN farm f ON f.id = s.id_farm
            SET mc.limite_min = COALESCE(mc.limite_min, %s),
                mc.limite_max = COALESCE(mc.limite_max, %s)
            WHERE f.id_empresa = %s AND LOWER(c.nome) = %s
            """,
            (lim_min, lim_max, empresa_id, nome)
        )
        total += cursor.rowcount
    conexao.commit()
    print(f'Limites preenchidos/verificados ({total} linhas afetadas)')


def get_monitored_components(cursor, maquina_id):
    cursor.execute(
        """
        SELECT c.nome
        FROM maquina_componente mc
        JOIN componente c ON c.id = mc.id_componente
        WHERE mc.id_maquina = %s AND mc.monitorado = 1
        """,
        (maquina_id,)
    )
    return {txt(r[0]).strip().lower() for r in cursor.fetchall()}


def get_limits_for_machine(cursor, maquina_id):
    cursor.execute(
        """
        SELECT c.nome, mc.limite_min, mc.limite_max
        FROM maquina_componente mc
        JOIN componente c ON c.id = mc.id_componente
        WHERE mc.id_maquina = %s
        """,
        (maquina_id,)
    )
    limits = {}
    for nome, lim_min, lim_max in cursor.fetchall():
        col = MAPA_PRIMARIA.get(txt(nome).strip().lower())
        if col:
            limits[col] = (lim_min, lim_max)
    return limits


# ---------------------------------------------------------------- curvas (previsoes)

def limites_da_coluna(col, lim):
    fb_lo, fb_hi = FALLBACK_LIMITES[col]
    lo = float(lim[0]) if lim and lim[0] is not None else float(fb_lo)
    hi = float(lim[1]) if lim and lim[1] is not None else float(fb_hi)
    teto = 100.0 if col in PERCENT else hi * 1.15
    piso = max(lo * 1.2, hi * 0.15)
    return lo, hi, teto, piso


def segmento(p, t, v_ini, slope):
    """
    Um ciclo da curva: sobe -> segura no pico (pouco) -> recupera (devagar, longa reta) -> descansa.
    Devolve (valor em t, duracao do ciclo).
    """
    d_sub = max((p['pico'] - v_ini) / slope, 0.0)
    d_rec = max((p['pico'] - p['base']) / p['rec'], 0.0)
    dur = d_sub + p['hold'] + d_rec + p['rest']

    if t < d_sub:
        v = v_ini + slope * t
    elif t < d_sub + p['hold']:
        v = p['pico']
    elif t < d_sub + p['hold'] + d_rec:
        v = p['pico'] - p['rec'] * (t - d_sub - p['hold'])
    else:
        v = p['base']

    return v, dur


def plano_coluna(col, lim, estado, horas_hist, ruidoso=False):
    """
    Curva de UMA metrica em funcao do tempo t (horas; t=0 e o inicio da execucao,
    t<0 e o passado do backfill). Backfill e ao vivo usam a mesma curva.

    O Gold tira a media por hora e faz regressao linear nas ultimas 24 horas. Por isso:
      normal : valor praticamente constante, dentro da faixa segura
      demais : rampas lineares no historico, para a regressao identificar a tendencia
      ruido  : minimo, para nao esconder a tendencia das maquinas com problema
    """
    lo, hi, teto, piso = limites_da_coluna(col, lim)

    baixo = max(lo * 1.3, hi * 0.3)
    topo = max(baixo, hi * 0.45)
    base = random.uniform(baixo, topo)
    sigma = hi * (SIGMA_RUIDOSO if ruidoso else SIGMA_LIMPO)

    p = {'hi': hi, 'teto': teto, 'piso': piso, 'base': base, 'v0': base,
         'slope': 0.0, 'drift': 0.0, 'sigma': sigma}

    if estado == 'normal':
        p.update({'drift': 0.0})
        return p

    teto_p = teto * 0.985   # pico fica abaixo do teto (evita "dano_atingido" fixo no Gold)

    if estado == 'critical':
        v0 = min(hi * random.uniform(1.02, 1.06), teto_p - hi * 0.03)
        pico = min(max(hi * random.uniform(1.08, 1.13), v0 + hi * 0.03), teto_p)
        slope = (pico - v0) / random.uniform(5, 12)     # subida longa ate o pico

    elif estado == 'attention':
        v0 = hi * random.uniform(0.915, 0.96)
        pico = min(max(hi * random.uniform(1.08, 1.13), v0 + hi * 0.03), teto_p)
        slope = hi * random.uniform(0.008, 0.02)

    else:  # rising
        t_atencao = random.choice(HORAS_ATE_ATENCAO)
        slope = hi * random.uniform(0.015, 0.03)
        slope = min(slope, (hi * (1 - MARGEM_ATENCAO) - piso) / (t_atencao + horas_hist - 1))
        v0 = hi * (1 - MARGEM_ATENCAO) - slope * t_atencao
        pico = min(max(hi * random.uniform(1.08, 1.13), v0 + hi * 0.03), teto_p)

    # inclinacao nunca abaixo de 0,6% do limite por hora (abaixo disso o Gold chama de "estavel")
    slope = max(min(slope, (v0 - piso) / max(horas_hist - 1, 1)), hi * 0.006)

    # o ciclo descansa na mesma altura em que o historico comecou (sem degrau entre passado e futuro)
    base = max(piso * 1.05, min(base, v0 - slope * horas_hist))

    p.update({
        'base': base,
        'v0': v0,
        'slope': slope,
        'pico': pico,
        'hold': random.uniform(0.5, 1.5),
        'rec': hi * random.uniform(0.012, 0.025),       # recuperacao lenta = reta longa
        'rest': random.uniform(1, 3),
        'slope2': hi * random.uniform(0.012, 0.025),
    })
    p['dur1'] = segmento(p, 0, p['v0'], p['slope'])[1]
    p['dur2'] = segmento(p, 0, p['base'], p['slope2'])[1]
    return p


def valor_plano(p, t):
    if p['slope'] <= 0:
        if p['drift'] > 0:
            return p['base'] + (p['off'] + p['drift'] * t) % p['span']
        return p['base']
    if t < 0:
        return p['v0'] + p['slope'] * t
    if t < p['dur1']:
        return segmento(p, t, p['v0'], p['slope'])[0]
    t = (t - p['dur1']) % p['dur2']
    return segmento(p, t, p['base'], p['slope2'])[0]


def valor_no_tempo(plano, t):
    v = valor_plano(plano, t) + random.gauss(0, plano['sigma'])
    return max(plano['piso'] * 0.9, min(v, plano['teto']))


def escolher_alvos(estado, monitored):
    if estado == 'normal':
        return set()
    candidatos = [
        c for c in FALLBACK_LIMITES
        if not monitored or COL_PARA_COMPONENTE[c] in monitored
    ]
    if not candidatos:
        candidatos = list(FALLBACK_LIMITES)
    return set(random.sample(candidatos, min(len(candidatos), random.randint(1, 2))))


def montar_planos(limits, estado, alvos, horas_hist, ruidoso=False):
    planos = {}
    for col in FALLBACK_LIMITES:
        estado_col = estado if col in alvos else 'normal'
        planos[col] = plano_coluna(col, limits.get(col), estado_col, horas_hist,
                                   ruidoso and col in alvos)
    return planos


def perfil_rig():
    """Valores fixos por maquina (o que nao importa para previsao fica estavel e barato de gerar)."""
    return {
        'freq': random.uniform(2.2, 3.8),
        'swap_total': random.choice([8.0, 16.0, 32.0]),
        'up': random.uniform(5, 40),
        'down': random.uniform(20, 90),
    }


# ---------------------------------------------------------------- geracao do CSV

def gerar_linha(mac, ts, v, perfil):
    g = random.gauss
    temp, gpu, swap = v['temperature'], v['gpu_usage'], v['swap_memory_percent']

    return ";".join((
        mac,
        f"{v['cpu_percent']:.2f}",
        f"{max(1.0, perfil['freq'] + g(0, 0.03)):.2f}",
        f"{v['ram_percent']:.2f}",
        f"{perfil['swap_total']:.2f}",
        f"{perfil['swap_total'] * swap / 100:.2f}",
        f"{swap:.2f}",
        f"{max(0.1, perfil['up'] * (1 + g(0, 0.1))):.2f}",
        f"{max(0.1, perfil['down'] * (1 + g(0, 0.1))):.2f}",
        f"{temp:.2f}",
        str(int(v['fans_speed'])),
        f"{v['disk']:.2f}",
        f"[{gpu:.2f}]",
        f"[{90 + gpu * 1.6 + g(0, 3):.2f}]",
        f"[{temp - 4 + g(0, 1):.2f}]",
        f"[{min(100, max(20, 25 + (temp - 30) * 1.2 + g(0, 2))):.0f}]",
        ts,
    ))


def gerar_csv(mac, instantes, inicio, planos, perfil, time_scale):
    """Uma linha por instante. t = horas desde o inicio da execucao (so o futuro e acelerado)."""
    linhas = [";".join(CSV_COLUMNS)]

    for ts in instantes:
        t = (ts - inicio).total_seconds() / 3600.0
        if t > 0:
            t *= time_scale

        v = {col: valor_no_tempo(planos[col], t) for col in FALLBACK_LIMITES}
        linhas.append(gerar_linha(mac, ts.strftime('%Y-%m-%d %H:%M:%S'), v, perfil))

    return "\n".join(linhas).encode('utf-8')


def instantes_backfill(agora, horas, linhas_por_hora):
    """
    Linhas igualmente espacadas, comecando no inicio de uma hora cheia: todo bucket
    horario do Gold (que agrupa por hora) fica completo e com o mesmo numero de leituras.
    """
    inicio_h = agora.replace(minute=0, second=0, microsecond=0) - timedelta(hours=horas - 1)
    passo = 3600.0 / max(linhas_por_hora, 1)
    instantes = []
    i = 0
    while True:
        ts = inicio_h + timedelta(seconds=i * passo)
        if ts > agora:
            break
        instantes.append(ts)
        i += 1
    return instantes


def instantes_ao_vivo(ultimo, agora, linhas):
    """Linhas igualmente espacadas entre o ultimo instante enviado e agora (sem buracos nem repeticao)."""
    passo = (agora - ultimo).total_seconds() / linhas
    return [ultimo + timedelta(seconds=passo * (i + 1)) for i in range(linhas)]


# ---------------------------------------------------------------- envio

def chave_s3(empresa_id, mac, when):
    return f"metrics/{when:%Y}/{when:%m}/{when:%d}/{empresa_id}-{when:%Y-%m-%d_%H-%M-%S}-{mac.replace(':', '-')}.csv"


def upload_bytes_to_s3(s3, content_bytes, empresa_id, mac, when):
    key = chave_s3(empresa_id, mac, when)
    s3.put_object(Bucket=BUCKET, Key=key, Body=content_bytes, ContentType='text/csv')
    return key


def sortear_estados(n, pesos):
    estados = []
    for estado, p in pesos.items():
        qtd = int(round(n * p))
        if estado == 'rising':
            qtd = max(1, qtd)
            if n >= 3:
                qtd = min(qtd, n - 2)
        elif n >= 3:
            qtd = max(1, qtd)
        estados += [estado] * qtd
    estados = estados[:n]
    estados += ['normal'] * (n - len(estados))
    random.shuffle(estados)
    return estados


def enviar_rodada(s3, args, machines_list, maquinas, inicio, ultimo, numero, backfill):
    t0 = time.monotonic()
    agora = agora_local()

    if backfill:
        instantes = instantes_backfill(agora, args.trend_hours, args.rows_per_file)
    else:
        instantes = instantes_ao_vivo(ultimo, agora, args.rows_per_file)

    when = instantes[-1]
    jobs = []

    for (f_id, s_id, m_id, mac) in machines_list:
        mac_clean = str(mac).strip().lower().replace('-', ':')
        info = maquinas[m_id]
        content = gerar_csv(mac_clean, instantes, inicio, info['planos'], info['perfil'], args.time_scale)
        jobs.append((chave_s3(args.empresa_id, mac_clean, when), content))

    def enviar(job):
        s3.put_object(Bucket=BUCKET, Key=job[0], Body=job[1], ContentType='text/csv')

    # envio em paralelo (antes era um por um)
    with ThreadPoolExecutor(args.workers) as executor:
        list(executor.map(enviar, jobs))

    tipo = f'backfill {args.trend_hours}h' if backfill else 'ao vivo'
    print(f"[{agora:%H:%M:%S}] Rodada {numero} ({tipo}) enviada ao S3: "
          f"{len(jobs)} arquivos, {len(instantes)} linhas cada | empresa {args.empresa_id} | "
          f"bucket {BUCKET} | {time.monotonic() - t0:.1f}s", flush=True)

    return when


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--empresa-id', '-e', type=int, default=2)
    p.add_argument('--rows-per-file', '-r', type=int, default=4,
                   help='linhas por arquivo ao vivo e por hora no backfill')
    p.add_argument('--trend-hours', type=int, default=24,
                   help='horas de historico no backfill (minimo 6 para prever; mais horas = R2 mais firme)')
    p.add_argument('--create-farms', type=int, default=0)
    p.add_argument('--sessions-per-farm', type=int, default=0)
    p.add_argument('--machines-per-session', type=int, default=0)
    p.add_argument('--mac-prefix', type=str, default=None, help='3 octetos, ex.: aa:bb:cc')
    p.add_argument('--once', action='store_false', dest='loop', help='envia apenas o historico inicial e encerra')
    p.add_argument('--interval', type=int, default=60, help='segundos entre rodadas no loop')
    p.add_argument('--time-scale', type=float, default=1.0,
                   help='acelera a tendencia (60 = 1 min real vale 1 h de tendencia)')
    p.add_argument('--workers', type=int, default=8, help='uploads em paralelo para o S3')
    p.add_argument('--ruidosas', type=float, default=0.0,
                   help='fracao das maquinas com problema que recebe ruido adicional; 0 = todas limpas')
    p.add_argument('--seed', type=int, default=42, help='semente aleatoria (reproduzivel)')
    p.set_defaults(loop=True)
    args = p.parse_args()

    random.seed(args.seed)

    if args.trend_hours < 6:
        print('trend-hours < 6: o Gold nao consegue prever. Usando 6.')
        args.trend_hours = 6

    args.rows_per_file = max(1, args.rows_per_file)

    if args.time_scale > 2:
        print(f'AVISO: time-scale {args.time_scale} acelera a curva no tempo real e distorce as '
              f'previsoes do Gold (a regressao enxerga uma inclinacao diferente da do historico). '
              f'Para previsoes confiaveis use --time-scale 1.')

    conexao = connect_db()
    cursor = conexao.cursor(buffered=True)

    if args.create_farms > 0 and args.sessions_per_farm > 0 and args.machines_per_session > 0:
        print(f"Creating {args.create_farms} farms, {args.sessions_per_farm} sessions per farm, "
              f"{args.machines_per_session} machines per session for empresa {args.empresa_id}")
        ids_componentes = ensure_componentes(cursor, conexao, list(COMPONENTE_COLUNAS.keys()))
        created = []
        for fi in range(args.create_farms):
            farm_id = ensure_farm(cursor, conexao, args.empresa_id, f"demo_farm_{fi + 1}")
            for si in range(args.sessions_per_farm):
                sess_id = ensure_sessao(cursor, conexao, farm_id, f"demo_sessao_{fi + 1}_{si + 1}")
                for mi in range(args.machines_per_session):
                    if args.mac_prefix:
                        parts = args.mac_prefix.split(':')
                        suffix = [f"{(fi + 1) & 0xff:02x}", f"{(si + 1) & 0xff:02x}", f"{(mi + 1) & 0xff:02x}"]
                        mac = ':'.join((parts + suffix)[:6])
                    else:
                        mac = ':'.join(f"{random.randint(0, 255):02x}" for _ in range(6))
                    mac = mac.lower()
                    mid = ensure_maquina(cursor, conexao, sess_id, mac)
                    for cname, cid in ids_componentes.items():
                        ensure_maquina_componente(cursor, conexao, mid, cid, cname)
                    created.append((farm_id, sess_id, mid, mac))
        print(f"Created {len(created)} machines")

    garantir_limites(cursor, conexao, args.empresa_id)

    machines_list = list_machines(cursor, args.empresa_id)
    if not machines_list:
        print('No machines found for empresa', args.empresa_id)
        return

    if not list_sessions(cursor, args.empresa_id):
        print('No sessions found for empresa, nothing to upload')
        return

    s3 = boto3.client('s3', region_name=REGION)
    n_machines = len(machines_list)

    # estado fixo de cada maquina durante toda a execucao
    estados = sortear_estados(n_machines, PESOS_HOJE)
    maquinas = {}
    for idx, (f_id, s_id, m_id, mac) in enumerate(machines_list):
        monitored = get_monitored_components(cursor, m_id)
        limits = get_limits_for_machine(cursor, m_id)
        estado = estados[idx]
        alvos = escolher_alvos(estado, monitored)
        ruidoso = estado != 'normal' and random.random() < args.ruidosas
        maquinas[m_id] = {
            'planos': montar_planos(limits, estado, alvos, args.trend_hours, ruidoso),
            'perfil': perfil_rig(),
        }
        print(f'rig {m_id} | estado={estado} | alvos={sorted(alvos)} | '
              f'{"ruidosa (R2 moderado/baixo)" if ruidoso else "limpa (R2 alto)"}')

    cursor.close()
    conexao.close()

    inicio = agora_local()
    numero = 1
    ultimo = enviar_rodada(s3, args, machines_list, maquinas, inicio, None, numero, backfill=True)

    if not args.loop:
        print('Done.')
        return

    print(f'Modo infinito: nova rodada a cada {args.interval}s. Ctrl+C para parar.')
    try:
        while True:
            time.sleep(args.interval)
            numero += 1
            ultimo = enviar_rodada(s3, args, machines_list, maquinas, inicio, ultimo, numero, backfill=False)
    except KeyboardInterrupt:
        print(f'\nParado após {numero} rodadas.')


if __name__ == '__main__':
    main()