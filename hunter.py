#!/usr/bin/env python3
"""
Cazador v2 de instancia Ampere A1 (Oracle Free Tier, Bogota) para GitHub Actions.

Cambios frente a v1 (2026-10-07):
- Imagen FIJA verificada el 2026-10-06 (no se lista imagenes en cada run:
  menos llamadas API, cero riesgo de elegir Minimal u otra).
- BUCLE dentro del run: hasta 4 intentos por ejecucion, separados
  75-105 s con jitter. GitHub retrasa los cron 5-30 min, asi que
  1 intento por run rinde ~70-100 intentos/dia; con 4 por run,
  ~280-400 intentos/dia con el mismo schedule.
- Reporte a Object Storage NO bloqueante: con timeout de 10 s en hilo
  aparte. Si Object Storage se cuelga (visto 15-17 nov 2026 en el
  vigilante), la caceria sigue; el log de GitHub es la fuente de verdad.
- 429 (throttling): espera 180 s y reintenta dentro del bucle,
  no abandona el run.
- esperar_ip corto (180 s max): si la instancia se crea pero la IP
  tarda, se sale con exito igual; el vigilante la detecta y avisa
  con la IP. No se quema el timeout del workflow esperando.
- Cuota / auth: salida inmediata, no tiene sentido reintentar.

Cada ejecucion del workflow hace HASTA 4 intentos. La repeticion
cada 10 minutos la pone el workflow (schedule), no este script.

La llave privada de la API NO esta en este archivo: el workflow la
escribe en ~/.oci/oci_api_key.pem desde el Secret `OCI_PRIVATE_KEY`.

Codigos de salida:
  0 = instancia creada (o ya existia)
  0 = creada, ya existia o sin capacidad tras los 4 intentos (normal)
  3 = cuota/limite del tenancy   4 = autenticacion/permisos
  5 = error de red transitorio   0 = throttling (normal, reintenta la proxima corrida)
"""

import concurrent.futures
import json
import os
import random
import sys
import time
from datetime import datetime, timezone, timedelta

import oci

# ---------------- Configuracion (sin secretos) ----------------
USER = "ocid1.user.oc1..aaaaaaaagjxqqp73etwbc7mjsshbqt5pyad5wpxvsziuseu74iggszhfdiqa"
FINGERPRINT = "60:91:13:6a:42:a4:fb:a6:0f:3f:c7:50:7d:e6:74:1c"
TENANCY = "ocid1.tenancy.oc1..aaaaaaaa6oylkrc3msacxj6cbynzblio3tyjwmzumjod2vcfk7ksyf2j224a"
REGION = "sa-bogota-1"
COMPARTMENT_ID = TENANCY
SUBNET_ID = "ocid1.subnet.oc1.sa-bogota-1.aaaaaaaay4q52rzj3bohvcjkbbvjm5bex2e5ti5kmdbqjg2efhqhyoerrrpq"
AD = "Mrwo:SA-BOGOTA-1-AD-1"  # Bogota tiene un solo AD: no hay rotacion util
SHAPE = "VM.Standard.A1.Flex"
OCPUS = 2
MEMORY_GBS = 12
DISPLAY_NAME = "vps-bogota"
BOOT_GBS = 200
# Imagen fija verificada 2026-10-06: Canonical-Ubuntu-26.04-aarch64-2026.11.05-0
# (completa, no Minimal). Fijarla evita listar imagenes en cada run.
IMAGE_ID = "ocid1.image.oc1.sa-bogota-1.aaaaaaaapu63vzubetdgfd3ck76fi6okgtkyws3a77vdoceegfdro7hyukwa"
SSH_AUTHORIZED_KEYS = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGBD1agOLPAzC8k6ktMhBwSsybs+jEt0lErl7qxC6qxT jaime-oracle-bogota"
KEY_FILE = os.path.expanduser("~/.oci/oci_api_key.pem")
HUNT_BUCKET = "caza-vps-bogota"
HUNT_OBJECT = "caza_status.json"

# Intentos por run (ajustable por variable de entorno del workflow).
MAX_ATTEMPTS = int(os.environ.get("HUNTER_ATTEMPTS", "4"))
SLEEP_MIN = 100
SLEEP_MAX = 130
# --------------------------------------------------------------

_os_client = None
_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)

# --- Estadisticas persistentes (v9, 2026-12-24) ---
# El conteo exacto arranca con v9. La base anterior es estimada segun el
# ritmo programado desde el primer disparo externo (2026-12-21 23:20 Bogota)
# y se marca como estimada para no inventar precision.
BASE_INTENTOS_ESTIMADOS = 1450
BASE_CORRIDAS_ESTIMADAS = 377
INICIO_CAZA_UTC = "2026-12-22 04:20:00 UTC"
ESTADOS_INTENTO = {"sin_capacidad", "throttling_429", "creada", "cuota",
                   "auth_error", "error", "red"}


def _stats_vacias():
    return {
        "inicio_caza_utc": INICIO_CAZA_UTC,
        "base_intentos_estimados": BASE_INTENTOS_ESTIMADOS,
        "base_corridas_estimadas": BASE_CORRIDAS_ESTIMADAS,
        "intentos_exactos_desde_v9": 0,
        "corridas_exactas_desde_v9": 0,
        "ultimo_run_id_contado": "",
        "por_estado_desde_v9": {},
        "por_dia_bogota_desde_v9": {},
        "por_hora_bogota_desde_v9": {},
        "historial_ultimos_30": [],
        "ultimo_reporte_utc": "",
        "huecos_sin_reporte": 0,
        "hueco_maximo_min": 0,
        "intentos_en_corrida_actual": 0,
        "corridas_incompletas": 0,
        "alertas": [],
        "oportunidades": [],
    }


def _actualizar_stats(prev, estado, detalle, run_id, ahora_utc):
    st = prev if isinstance(prev, dict) and prev else _stats_vacias()
    for k, v in _stats_vacias().items():
        st.setdefault(k, v)
    bogota = ahora_utc - timedelta(hours=5)
    # Deteccion de huecos: si el reporte anterior es viejo, el disparador
    # o GitHub fallaron un rato (normal: reportes cada ~2 min en corrida,
    # hueco entre corridas ~3 min; >25 min es anomalia).
    if st.get("ultimo_reporte_utc"):
        try:
            prev_t = datetime.strptime(st["ultimo_reporte_utc"], "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)
            hueco = (ahora_utc - prev_t).total_seconds() / 60
            if hueco > 25:
                st["huecos_sin_reporte"] += 1
                st["hueco_maximo_min"] = max(st["hueco_maximo_min"], round(hueco))
        except Exception:
            pass
    st["ultimo_reporte_utc"] = ahora_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    if estado == "iniciado" and run_id and run_id != st["ultimo_run_id_contado"]:
        if 0 < st.get("intentos_en_corrida_actual", 0) < MAX_ATTEMPTS:
            st["corridas_incompletas"] += 1
        st["intentos_en_corrida_actual"] = 0
        st["corridas_exactas_desde_v9"] += 1
        st["ultimo_run_id_contado"] = run_id
    if estado in ESTADOS_INTENTO:
        st["intentos_en_corrida_actual"] = st.get("intentos_en_corrida_actual", 0) + 1
        st["intentos_exactos_desde_v9"] += 1
        pe = st["por_estado_desde_v9"]
        pe[estado] = pe.get(estado, 0) + 1
        dia = bogota.strftime("%Y-%m-%d")
        pd = st["por_dia_bogota_desde_v9"]
        pd[dia] = pd.get(dia, 0) + 1
        hora = bogota.strftime("%H")
        ph = st["por_hora_bogota_desde_v9"]
        ph[hora] = ph.get(hora, 0) + 1
    hist = st["historial_ultimos_30"]
    hist.append({"hora_bogota": bogota.strftime("%Y-%m-%d %H:%M:%S"),
                 "estado": estado, "detalle": detalle[:120]})
    st["historial_ultimos_30"] = hist[-30:]
    # Derivados para el dashboard
    inicio = datetime.strptime(INICIO_CAZA_UTC, "%Y-%m-%d %H:%M:%S %Z").replace(tzinfo=timezone.utc)
    horas = max((ahora_utc - inicio).total_seconds() / 3600, 0.01)
    total_int = st["base_intentos_estimados"] + st["intentos_exactos_desde_v9"]
    total_cor = st["base_corridas_estimadas"] + st["corridas_exactas_desde_v9"]
    st["total_intentos_estimado"] = total_int
    st["total_corridas_estimado"] = total_cor
    st["horas_cazando"] = round(horas, 1)
    st["intentos_por_hora_promedio"] = round(total_int / horas, 1)
    exactos = st["intentos_exactos_desde_v9"]
    thr = st["por_estado_desde_v9"].get("throttling_429", 0)
    st["pct_throttling_desde_v9"] = round(100 * thr / exactos, 1) if exactos else 0
    # Alertas y oportunidades de mejora (reglas simples y explicables)
    alertas, oport = [], []
    pe = st["por_estado_desde_v9"]
    if pe.get("auth_error"):
        alertas.append("Error de autenticacion: revisar llave API y secreto OCI_PRIVATE_KEY")
    if pe.get("cuota"):
        alertas.append("Cuota/limite del tenancy: revisar limites Always Free")
    if pe.get("error", 0) >= 3:
        alertas.append("Errores repetidos de API: revisar detalle en historial")
    if st["huecos_sin_reporte"]:
        alertas.append(f"Huecos sin reporte: {st['huecos_sin_reporte']} (max {st['hueco_maximo_min']} min); revisar cron-job.org/GitHub")
    if st["corridas_incompletas"] >= 3:
        alertas.append(f"Corridas incompletas: {st['corridas_incompletas']}; posible timeout o freno temprano")
    if exactos >= 20 and st["pct_throttling_desde_v9"] > 20:
        oport.append("Throttling alto (>20%): bajar ritmo, disparador cada 15 min o pausas mas largas")
    elif exactos >= 50 and st["pct_throttling_desde_v9"] < 2:
        oport.append("Casi sin throttling: se podria subir ritmo a cada 7-8 min sin freno")
    if total_int >= 2000:
        oport.append("Mas de 2000 intentos sin capacidad: evaluar puente Altare mientras sigue la caza")
    st["alertas"] = alertas
    st["oportunidades"] = oport
    return st


def _put_report(client, ns, estado, detalle):
    ahora = datetime.now(timezone.utc)
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    prev_stats = None
    try:
        obj = client.get_object(ns, HUNT_BUCKET, HUNT_OBJECT)
        prev = json.loads(obj.data.content.decode("utf-8"))
        prev_stats = prev.get("estadisticas")
    except Exception:
        prev_stats = None
    payload = {
        "actualizado": ahora.strftime("%Y-%m-%d %H:%M:%S UTC"),
        "origen": "github-actions-v10",
        "evento": os.environ.get("GITHUB_EVENT_NAME", "desconocido"),
        "run_id": run_id,
        "estado": estado,
        "detalle": detalle,
        "estadisticas": _actualizar_stats(prev_stats, estado, detalle, run_id, ahora),
    }
    client.put_object(ns, HUNT_BUCKET, HUNT_OBJECT,
                      put_object_body=json.dumps(payload).encode("utf-8"))


def reportar(estado, detalle):
    """Sube el avance a Object Storage con timeout de 10 s. Nunca bloquea."""
    global _os_client
    if _os_client is None:
        return
    try:
        client, ns = _os_client
        fut = _executor.submit(_put_report, client, ns, estado, detalle)
        fut.result(timeout=10)
        print(f"[reporte] {estado}: {detalle}", flush=True)
    except Exception as e:
        print(f"[reporte] no se pudo subir el avance (sigo cazando): {e}", flush=True)


def _init_os_client(conf):
    """Crea el cliente de Object Storage con timeout; si se cuelga, None."""
    try:
        fut = _executor.submit(_make_os_client, conf)
        return fut.result(timeout=15)
    except Exception as e:
        print(f"Object Storage no disponible para reportes: {e}", flush=True)
        return None


def _make_os_client(conf):
    oscli = oci.object_storage.ObjectStorageClient(conf)
    return (oscli, oscli.get_namespace().data)


def ya_existe(compute):
    for i in compute.list_instances(compartment_id=TENANCY).data:
        if i.display_name == DISPLAY_NAME and i.lifecycle_state != "TERMINATED":
            return i
    return None


def intentar_crear():
    shape_cfg = oci.core.models.LaunchInstanceShapeConfigDetails(
        ocpus=OCPUS, memory_in_gbs=MEMORY_GBS)
    source = oci.core.models.InstanceSourceViaImageDetails(image_id=IMAGE_ID)
    source.boot_volume_size_in_gbs = BOOT_GBS
    vnic = oci.core.models.CreateVnicDetails(
        subnet_id=SUBNET_ID, assign_public_ip=True,
        display_name=f"{DISPLAY_NAME}-vnic")
    details = oci.core.models.LaunchInstanceDetails(
        availability_domain=AD, compartment_id=COMPARTMENT_ID, shape=SHAPE,
        shape_config=shape_cfg, display_name=DISPLAY_NAME,
        source_details=source, create_vnic_details=vnic,
        metadata={"ssh_authorized_keys": SSH_AUTHORIZED_KEYS})
    # Cliente fresco para el POST (evita problemas de conexion reutilizada).
    cli = oci.core.ComputeClient(
        {"user": USER, "fingerprint": FINGERPRINT, "tenancy": TENANCY,
         "region": REGION, "key_file": KEY_FILE})
    return cli.launch_instance(details).data


def clasificar(err):
    msg = (err.message or "").lower()
    if err.status == 429 or "toomanyrequests" in msg:
        return "throttling"
    if err.status == 500 and "capacity" in msg:
        return "sin_capacidad"
    if "limitexceeded" in msg or "quotaexceeded" in msg:
        return "cuota"
    if err.status in (401, 403) or "notauthenticated" in msg or "notauthorized" in msg:
        return "auth"
    return "otro"


def esperar_ip(compute, network, instance_id, timeout=180):
    """Espera RUNNING e IP publica, max 180 s. Si tarda, devuelve None
    pero la instancia ya existe: el vigilante la detectara con su IP."""
    print("Instancia creada, esperando RUNNING e IP publica (max 180 s)...", flush=True)
    try:
        oci.wait_until(compute, compute.get_instance(instance_id),
                       "lifecycle_state", "RUNNING",
                       max_wait_seconds=timeout, succeed_on_not_found=False)
    except oci.exceptions.MaximumWaitTimeExceeded:
        print("La IP tarda; el vigilante la detectara. No es un fallo.", flush=True)
        return None
    inst = compute.get_instance(instance_id).data
    for att in compute.list_vnic_attachments(inst.compartment_id,
                                             instance_id=inst.id).data:
        vnic = network.get_vnic(att.vnic_id).data
        if vnic.public_ip:
            return vnic.public_ip
    return None


def dormir_entre_intentos(n):
    s = random.randint(SLEEP_MIN, SLEEP_MAX)
    print(f"Pausa {s} s antes del intento #{n}...", flush=True)
    time.sleep(s)


def main():
    global _os_client
    if not os.path.exists(KEY_FILE):
        print("ERROR: no existe la llave privada en " + KEY_FILE, flush=True)
        print("El workflow debe crearla desde el Secret OCI_PRIVATE_KEY.", flush=True)
        return 4
    conf = {"user": USER, "fingerprint": FINGERPRINT, "tenancy": TENANCY,
            "region": REGION, "key_file": KEY_FILE}
    oci.config.validate_config(conf)
    compute = oci.core.ComputeClient(conf)
    network = oci.core.VirtualNetworkClient(conf)
    print("Autenticacion OK contra " + REGION, flush=True)
    print(f"Imagen fija: {IMAGE_ID}", flush=True)
    print(f"Intentos por run: {MAX_ATTEMPTS}", flush=True)

    _os_client = _init_os_client(conf)
    reportar("iniciado", "workflow v10 arrancando")

    existente = ya_existe(compute)
    if existente:
        reportar("creada", f"la instancia ya existia ({existente.id})")
        print("CAZA_RESULTADO=YA_EXISTIA " + existente.id, flush=True)
        return 0

    reportar("cazando", "intentando crear la instancia")
    throttle_seguidos = 0

    for intento in range(1, MAX_ATTEMPTS + 1):
        print(f">>> Intento {intento}/{MAX_ATTEMPTS}", flush=True)
        # Re-verifica existencia antes de cada intento (otro run pudo crearla).
        if intento > 1:
            existente = ya_existe(compute)
            if existente:
                reportar("creada", f"la instancia ya existia ({existente.id})")
                print("CAZA_RESULTADO=YA_EXISTIA " + existente.id, flush=True)
                return 0

        try:
            inst = intentar_crear()
        except oci.exceptions.ServiceError as e:
            tipo = clasificar(e)
            print(f"Error {e.status}: {e.message}", flush=True)
            if tipo == "sin_capacidad":
                reportar("sin_capacidad", f"Out of capacity (HTTP {e.status}), intento {intento}/{MAX_ATTEMPTS}")
                if intento < MAX_ATTEMPTS:
                    dormir_entre_intentos(intento + 1)
                    continue
                print("CAZA_RESULTADO=SIN_CAPACIDAD", flush=True)
                return 0
            if tipo == "throttling":
                throttle_seguidos += 1
                reportar("throttling_429", f"Oracle freno el ritmo (intento {intento}); pausa 180 s")
                if throttle_seguidos >= 2:
                    print("CAZA_RESULTADO=THROTTLING", flush=True)
                    return 0  # throttling: normal, la proxima corrida reintenta
                if intento < MAX_ATTEMPTS:
                    time.sleep(180)
                    continue
                print("CAZA_RESULTADO=THROTTLING", flush=True)
                return 0  # throttling: normal, la proxima corrida reintenta
            if tipo == "cuota":
                reportar("cuota", e.message or "")
                print("CAZA_RESULTADO=CUOTA", flush=True)
                return 3
            if tipo == "auth":
                reportar("auth_error", e.message or "")
                print("CAZA_RESULTADO=AUTH_ERROR", flush=True)
                return 4
            reportar("error", f"HTTP {e.status}: {(e.message or '')[:200]}")
            if intento < MAX_ATTEMPTS:
                dormir_entre_intentos(intento + 1)
                continue
            print("CAZA_RESULTADO=ERROR", flush=True)
            return 1
        except (oci.exceptions.RequestException, oci.exceptions.ConnectTimeout) as e:
            reportar("red", f"sin respuesta de la API ({type(e).__name__})")
            if intento < MAX_ATTEMPTS:
                dormir_entre_intentos(intento + 1)
                continue
            print("CAZA_RESULTADO=RED", flush=True)
            return 5

        # Exito: no salir sin intentar obtener la IP, pero sin bloquearse.
        ip = esperar_ip(compute, network, inst.id)
        reportar("creada", f"instancia {inst.id} IP {ip}")
        print(f"CAZA_RESULTADO=CREADA id={inst.id} ip={ip}", flush=True)
        print("=" * 50, flush=True)
        print(f"Conectate: ssh -i <tu-llave-privada> ubuntu@{ip}", flush=True)
        print("=" * 50, flush=True)
        return 0

    print("CAZA_RESULTADO=SIN_CAPACIDAD", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
