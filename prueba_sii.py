import requests
import json

#aqui la cookies actuales 
COOKIES = {
    "_ga":             "GA1.1.1058463675.1754023119",
    "rxVisitor":       "1754023266779V0G4ASHQAM0T169QG88SOEP2JC2R0D1B",
    "dtCookie":        "v_4_srv_20_sn_DE2877537410FB4663A2563946C95FF9_perc_100000_ol_0_mul_1_app-3Aea7c4b59f27d43eb_0_rcs-3Acss_0",
    "QueueITAccepted-SDFrts345E-V3_consultaterceros": (
        "EventId%3Dconsultaterceros%26QueueId%3D27d7da2b-973a-43a1-b032-2dd052a15185"
        "%26RedirectType%3Dqueue%26IssueTime%3D1776958493"
        "%26Hash%3D3bff10e514be5fad2c104b398224b5bc0de9494689479d79ca3b19659ec4466f"
    ),
    # estas dos expiran — copiar valores frescos del browser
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

# RUT de prueba sin guión número +dv juntos
RUTS_PRUEBA = [
    "774781250",  
    "767081138",
    "763024598",
    "762820870",
    "77504747k",
]

def formatear_rut(rut_raw: str) -> tuple[str, str]:
    rut = str(rut_raw).strip().upper().replace(".", "").replace(" ", "")
    if "-" in rut:
        num, dv = rut.split("-", 1)
        return num, dv
    return rut[:-1], rut[-1]


def consultar(session: requests.Session, rut_raw: str) -> dict:
    num, dv = formatear_rut(rut_raw)
    payload = {"rut": num, "dv": dv, "reAction": "consultaSTC", "reToken": " "}
    resp = session.post(ENDPOINT, json=payload, headers=HEADERS, timeout=15)
    print(f"  HTTP {resp.status_code}")
    resp.raise_for_status()
    return resp.json()


if __name__ == "__main__":
    session = requests.Session()
    session.cookies.update(COOKIES)

    for rut in RUTS_PRUEBA:
        print(f"\n{'─'*50}")
        print(f"Consultando RUT: {rut}")
        try:
            data = consultar(session, rut)
            print(f"  nombre            : {data.get('nombre')}")
            print(f"  registrado        : {data.get('registrado')}")
            print(f"  inicioActividades : {data.get('inicioActividades')}")
            print(f"  conTegi           : {data.get('conTegi')}")
            print(f"  tienePrimCat      : {data.get('tienePrimeraCategoria')}")
            print(f"  tieneTimbraje     : {data.get('tieneTimbraje')}")
            print(f"  tieneSPDE         : {data.get('tieneSPDE')}")
            print(f"  tieneSPRO         : {data.get('tieneSPRO')}")
            print(f"  captchaInvalido   : {data.get('captchaInvalido')}")
            # JSON 
            # print(json.dumps(data, indent=2, ensure_ascii=False))
        except Exception as e:
            print(f" ERROR: {e}")

    print(f"\n{'='*50}")
    print("Prueba finalizada.")


#cd /Users/estebancaceres/Documents/Proyectos/Scraping
#python3 -m venv venv
#source venv/bin/activate
#pip install requests
#python prueba_sii.py