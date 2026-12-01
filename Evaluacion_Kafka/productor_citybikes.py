import json
import time

import requests
from kafka import KafkaProducer

API = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_estaciones"
INTERVALO_SEGUNDOS = 60


def publicar_consulta(productor):
    respuesta = requests.get(API, timeout=20)
    respuesta.raise_for_status()
    estaciones = respuesta.json()["data"]["stations"]

    pendientes = []
    for estacion in estaciones:
        clave = estacion["station_id"]
        envio = productor.send(TOPICO, key=clave, value=estacion)
        pendientes.append((clave, envio))

    for clave, envio in pendientes:
        confirmacion = envio.get(timeout=30)
        print(
            f"station_id={clave} particion={confirmacion.partition} "
            f"offset={confirmacion.offset}"
        )

    print(f"Consulta completada: {len(pendientes)} estaciones confirmadas.", flush=True)


def main():
    productor = KafkaProducer(
        bootstrap_servers="localhost:9092",
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda estacion: json.dumps(estacion).encode("utf-8"),
        acks="all",
    )
    try:
        while True:
            try:
                publicar_consulta(productor)
            except requests.RequestException as error:
                print(f"Error al consultar Citybikes: {error}", flush=True)
            time.sleep(INTERVALO_SEGUNDOS)
    except KeyboardInterrupt:
        print("Productor detenido.")
    finally:
        productor.close()


if __name__ == "__main__":
    main()
