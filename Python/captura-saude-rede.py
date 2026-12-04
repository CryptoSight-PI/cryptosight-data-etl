import time
import psutil
import requests

URL_API = "https://SEU_HOST:SUA_PORTA/api/v1/dispositivo/cadastro"


def medir_trafego_mbps(intervalo=1.0):
    """Devolve (download_mbps, upload_mbps) ou (None, None) se a leitura falhar."""
    try:
        antes = psutil.net_io_counters()
        time.sleep(intervalo)
        depois = psutil.net_io_counters()

        # Contador reiniciado: não dá para calcular
        if depois.bytes_recv < antes.bytes_recv or depois.bytes_sent < antes.bytes_sent:
            return None, None

        download = (depois.bytes_recv - antes.bytes_recv) * 8 / intervalo / 1_000_000
        upload = (depois.bytes_sent - antes.bytes_sent) * 8 / intervalo / 1_000_000
        return round(download, 2), round(upload, 2)
    except Exception:
        return None, None


def enviar(mac, ip, latencia_ms, jitter_ms, perda_pct):
    download, upload = medir_trafego_mbps()

    corpo = {
        "macAddress": mac,          # "AA:BB:CC:DD:EE:FF"
        "ipAddress": ip,            # IPv4
        "latenciaMs": latencia_ms,  # número >= 0 ou None
        "jitterMs": jitter_ms,      # número >= 0 ou None
        "perdaPct": perda_pct,      # 0 a 100
        "downloadMbps": download,   # NOVO
        "uploadMbps": upload,       # NOVO
    }

    resposta = requests.post(URL_API, json=corpo, timeout=5)
    print(resposta.status_code, resposta.text)
