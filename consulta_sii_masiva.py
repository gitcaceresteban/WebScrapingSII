"""
Consulta Masiva SII - Con proxies rotativos y workers paralelos
===============================================================
Instalación:
    pip install requests pandas tqdm openpyxl

Uso sin proxy (modo conservador):
    python consulta_sii_masiva.py

Uso con proxy rotativo:
    Configurar PROXY_URL abajo con tu proveedor
"""

import requests
import pandas as pd
import time
import json
import logging
import random
import threading
from pathlib import Path
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor, as_completed

# ─────────────────────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────────────────────

ARCHIVO_RUTS    = "ruts_input.csv"
ARCHIVO_SALIDA  = "resultados_sii.xlsx"
ARCHIVO_LOG     = "consulta_sii.log"
CHECKPOINT_FILE = "checkpoint.json"

# ── Proxies ───────────────────────────────────────────────────
# Opción A: Sin proxy (deja None)
# Opción B: Proxy rotativo — pegar URL de tu proveedor
#   Bright Data  → "http://usuario:pass@brd.superproxy.io:22225"
#   Smartproxy   → "http://usuario:pass@gate.smartproxy.com:10000"
#   Oxylabs      → "http://usuario:pass@pr.oxylabs.io:7777"
PROXY_URL = None  # <- cambiar aquí si tienes proxy

# ── Workers paralelos ─────────────────────────────────────────
# Sin proxy:    usar 1 (para no levantar sospechas)
# Con proxy:    usar 5–10 (cada worker usa IP diferente)
NUM_WORKERS = 1

# ── Velocidad ─────────────────────────────────────────────────
DELAY_MIN   = 0.8   # segundos entre requests por worker
DELAY_MAX   = 1.5
BATCH_SIZE  = 500   # guardar progreso cada N consultas
MAX_RETRIES = 3

# ── Cookies (renovar cuando expiren) ─────────────────────────
COOKIES = {
    "_ga":             "GA1.1.1058463675.1754023119",
    "rxVisitor":       "1754023266779V0G4ASHQAM0T169QG88SOEP2JC2R0D1B",
    "dtCookie":        "v_4_srv_20_sn_DE2877537410FB4663A2563946C95FF9_perc_100000_ol_0_mul_1_app-3Aea7c4b59f27d43eb_0_rcs-3Acss_0",
    "QueueITAccepted-SDFrts345E-V3_consultaterceros": (
        "EventId%3Dconsultaterceros%26QueueId%3D27d7da2b-973a-43a1-b032-2dd052a15185"
        "%26RedirectType%3Dqueue%26IssueTime%3D1776958493"
        "%26Hash%3D3bff10e514be5fad2c104b398224b5bc0de9494689479d79ca3b19659ec4466f"
    ),
    # ── Renovar estas dos cuando expiren ──────────────────────
    "TS0104a19a":    "01aabb2396ac1d645235141793aca4b4ecc33067f970d65c5e413fae0944692733d0dd3374c20b85fab798036cc698ead66202cd593b72778a56b81eb8fe61e3cffd24a5a0",
    "TSfcf5e23a027": "084d01387dab200087771449bcfee3ccb2166771eea991a7f65090bb40ec3c1942fc90a0f9b9898e08c071769c1130008999603255a57acd085f9682371e1af72f5882eb7eb9e536946700180131e69beec4ea36f5b3aca8fe884493fafe6b3a",
}

HEADERS = {
    "User-Agent":    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept":        "application/json, text/plain, */*",
    "Content-Type":  "application/json",
    "Origin":        "https://www2.sii.cl",
    "Referer":       "https://www2.sii.cl/stc/noauthz/consulta",
}

ENDPOINT = "https://www2.sii.cl/app/stc/recurso/v1/consulta/getConsultaData/"

# ─────────────────────────────────────────────────────────────
# ESTADO COMPARTIDO (thread-safe)
# ─────────────────────────────────────────────────────────────

_lock           = threading.Lock()
_sesion_expirada = threading.Event()   # señal para pausar todos los workers

# ─────────────────────────────────────────────────────────────
# LÓGICA DE ALERTAS
# ─────────────────────────────────────────────────────────────

REGLAS_ALERTA = [
    ("registrado",            lambda v: v is False,        "no_registrado"),
    ("inicioActividades",     lambda v: v is False,        "sin_inicio_actividades"),
    ("conTegi",               lambda v: v is True,         "conTegi"),
    ("tieneGirosNegocio",     lambda v: not v,             "sin_giros_negocio"),
    ("tienePrimeraCategoria", lambda v: v is False,        "sin_primera_categoria"),
    ("tieneTimbraje",         lambda v: v is False,        "sin_timbraje"),
    ("timbrajes",             lambda v: len(v or [])==0,   "timbrajes_vacios"),
    ("tieneSPDE",             lambda v: v is True,         "tieneSPDE"),
    ("tieneSPRO",             lambda v: v is True,         "tieneSPRO"),
]


def evaluar_alertas(data: dict) -> dict:
    activas, resultado = [], {}
    for campo, cond, nombre in REGLAS_ALERTA:
        activada = cond(data.get(campo))
        resultado[f"ALERTA_{nombre}"] = activada
        if activada:
            activas.append(nombre)
    resultado["TIENE_ALERTA"]    = len(activas) > 0
    resultado["ALERTAS_DETALLE"] = ", ".join(activas)
    return resultado


def extraer_campos(data: dict) -> dict:
    return {
        "nombre":                     data.get("nombre"),
        "fechaConsulta":              data.get("fechaConsulta"),
        "registrado":                 data.get("registrado"),
        "inicioActividades":          data.get("inicioActividades"),
        "fechaInicioActividades":     data.get("fechaInicioActividades"),
        "conTegi":                    data.get("conTegi"),
        "tieneGirosNegocio":          data.get("tieneGirosNegocio"),
        "tienePrimeraCategoria":      data.get("tienePrimeraCategoria"),
        "tieneTimbraje":              data.get("tieneTimbraje"),
        "tieneSPDE":                  data.get("tieneSPDE"),
        "tieneSPRO":                  data.get("tieneSPRO"),
        "cumpleObligacionTributaria": data.get("cumpleObligacionTributaria"),
        "giros_codigos":              ", ".join(
            g.get("codigo","") for g in (data.get("girosNegocio") or [])),
        "giros_descripciones":        " | ".join(
            g.get("descripcion","").strip() for g in (data.get("girosNegocio") or [])),
        "timbrajes_tipos":            " | ".join(
            t.get("descripcion","").strip() for t in (data.get("timbrajes") or [])),
    }

# ─────────────────────────────────────────────────────────────
# CHECKPOINT
# ─────────────────────────────────────────────────────────────

def cargar_checkpoint() -> set:
    if Path(CHECKPOINT_FILE).exists():
        with open(CHECKPOINT_FILE) as f:
            return set(json.load(f).get("completados", []))
    return set()


def guardar_checkpoint(completados: set):
    with open(CHECKPOINT_FILE, "w") as f:
        json.dump({"completados": list(completados)}, f)

# ─────────────────────────────────────────────────────────────
# FORMATEO RUT
# ─────────────────────────────────────────────────────────────

def formatear_rut(rut_raw: str) -> tuple[str, str]:
    rut = str(rut_raw).strip().upper().replace(".", "").replace(" ", "")
    if "-" in rut:
        num, dv = rut.split("-", 1)
        return num, dv
    return rut[:-1], rut[-1]

# ─────────────────────────────────────────────────────────────
# RENOVACIÓN DE COOKIES
# ─────────────────────────────────────────────────────────────

def renovar_cookies(session: requests.Session):
    """Pausa todos los workers y pide cookies nuevas."""
    with _lock:
        if not _sesion_expirada.is_set():
            return   # otro worker ya está renovando

    print("\n" + "="*60)
    print("⚠️  SESIÓN EXPIRADA — necesitas cookies nuevas")
    print("="*60)
    print("1. Ve al navegador y consulta cualquier RUT en el SII")
    print("2. DevTools → Network → getConsultaData/ → Cookies")
    print("3. Copia los valores frescos de las dos cookies de sesión")
    print("="*60)
    ts1 = input("\nPega valor de  TS0104a19a    → ").strip()
    ts2 = input("Pega valor de  TSfcf5e23a027 → ").strip()
    session.cookies.set("TS0104a19a",    ts1, domain="www2.sii.cl")
    session.cookies.set("TSfcf5e23a027", ts2, domain="www2.sii.cl")
    _sesion_expirada.clear()   # reanudar workers
    print("✅ Cookies actualizadas. Continuando...\n")

# ─────────────────────────────────────────────────────────────
# PROXY
# ─────────────────────────────────────────────────────────────

def get_proxies():
    if not PROXY_URL:
        return None
    return {"http": PROXY_URL, "https": PROXY_URL}

# ─────────────────────────────────────────────────────────────
# CONSULTA INDIVIDUAL
# ─────────────────────────────────────────────────────────────

def consultar_rut(session: requests.Session, rut_raw: str) -> dict:
    # Si hay renovación en curso, esperar
    _sesion_expirada.wait(timeout=120)  # espera máx 2 min

    num, dv = formatear_rut(rut_raw)
    payload = {"rut": num, "dv": dv, "reAction": "consultaSTC", "reToken": " "}

    for intento in range(1, MAX_RETRIES + 1):
        try:
            resp = session.post(
                ENDPOINT,
                json=payload,
                headers=HEADERS,
                proxies=get_proxies(),
                timeout=15,
            )

            if resp.status_code == 403:
                logging.warning(f"403 en RUT {rut_raw}")
                _sesion_expirada.set()
                renovar_cookies(session)
                continue

            if resp.status_code == 429:
                espera = 60 * intento
                logging.warning(f"Rate limit 429 — esperando {espera}s")
                time.sleep(espera)
                continue

            resp.raise_for_status()
            data = resp.json()

            if data.get("captchaInvalido"):
                _sesion_expirada.set()
                renovar_cookies(session)
                continue

            return data

        except requests.exceptions.Timeout:
            logging.warning(f"Timeout RUT {rut_raw}, intento {intento}")
            time.sleep(5 * intento)
        except requests.exceptions.RequestException as e:
            logging.warning(f"Error RUT {rut_raw}, intento {intento}: {e}")
            time.sleep(5 * intento)

    return {"_error": f"Falló tras {MAX_RETRIES} intentos"}


def procesar_rut(args) -> dict:
    """Función que ejecuta cada worker."""
    session, rut = args
    data = consultar_rut(session, rut)
    fila = {"rut": rut}
    if "_error" in data:
        fila["error"]        = data["_error"]
        fila["TIENE_ALERTA"] = None
    else:
        fila.update(extraer_campos(data))
        fila.update(evaluar_alertas(data))
    time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))
    return fila

# ─────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────

def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.FileHandler(ARCHIVO_LOG, encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )

    # Cargar RUTs
    df_ruts    = pd.read_csv(ARCHIVO_RUTS, dtype=str)
    ruts       = df_ruts["rut"].str.strip().tolist()
    completados = cargar_checkpoint()
    pendientes  = [r for r in ruts if r not in completados]

    logging.info(f"Total: {len(ruts):,} | Pendientes: {len(pendientes):,} | Procesados: {len(completados):,}")
    logging.info(f"Workers: {NUM_WORKERS} | Proxy: {'Sí' if PROXY_URL else 'No'}")

    # Resultados previos
    resultados: list[dict] = []
    if Path(ARCHIVO_SALIDA).exists():
        resultados = pd.read_excel(ARCHIVO_SALIDA).to_dict("records")

    # Una sesión compartida por worker (cookies compartidas)
    session = requests.Session()
    session.cookies.update(COOKIES)
    _sesion_expirada.set()   # inicialmente "libre" (no expirada)

    errores = 0
    args_list = [(session, rut) for rut in pendientes]

    with tqdm(total=len(pendientes), desc="Consultando SII", unit="rut") as pbar:
        with ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
            futuros = {executor.submit(procesar_rut, a): a[1] for a in args_list}

            for i, futuro in enumerate(as_completed(futuros), 1):
                rut  = futuros[futuro]
                fila = futuro.result()
                resultados.append(fila)
                completados.add(rut)
                pbar.update(1)

                if fila.get("error"):
                    errores += 1

                if i % BATCH_SIZE == 0:
                    with _lock:
                        guardar_checkpoint(completados)
                        pd.DataFrame(resultados).to_excel(ARCHIVO_SALIDA, index=False)
                    logging.info(f"Checkpoint: {i:,}/{len(pendientes):,}")

    # Guardado final
    df_final = pd.DataFrame(resultados)
    df_final.to_excel(ARCHIVO_SALIDA, index=False)
    guardar_checkpoint(completados)

    total      = len(df_final)
    con_alerta = df_final.get("TIENE_ALERTA", pd.Series(dtype=bool)).sum()
    logging.info("="*55)
    logging.info(f"COMPLETADO | Total: {total:,} | Alertas: {int(con_alerta):,} | Errores: {errores:,}")
    logging.info(f"Archivo: {ARCHIVO_SALIDA}")
    logging.info("="*55)


if __name__ == "__main__":
    main()