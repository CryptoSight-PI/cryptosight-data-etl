import time
import psutil
import requests

URL_API = "http://:/api/v1/dispositivo/cadastro"


def medir_trafego_mbps(intervalo=1.0):
    """Devolve (download_mbps, upload_mbps) ou (None, None) se a leitura falhar."""
    try:
        antes = psutil.net_io_counters()
        time.sleep(intervalo)
        depois = psutil.net_io_counters()

        if depois.bytes_recv < antes.bytes_recv or depois.bytes_sent < antes.bytes_sent:
            return None, None

        download = (depois.bytes_recv - antes.bytes_recv) * 8 / intervalo / 1_000_000
        upload = (depois.bytes_sent - antes.bytes_sent) * 8 / intervalo / 1_000_000
        return round(download, 2), round(upload, 2)
    except Exception:
        return None, None


def enviar(mac, ip, jitter_ms, perda_pct):
    download, upload = medir_trafego_mbps()

    corpo = {
        "macAddress": mac,          
        "ipAddress": ip,             
    ### "latenciaMs": latencia_ms,   
        "jitterMs": jitter_ms,       
        "perdaPct": perda_pct,       
        "downloadMbps": download,   
        "uploadMbps": upload,      
    }

    resposta = requests.post(URL_API, json=corpo, timeout=5)
    print(resposta.status_code, resposta.text)