import json
import time
import paho.mqtt.client as mqtt
from collections import defaultdict
from influxdb_client_3 import InfluxDBClient3, Point
from datetime import datetime, timezone

# -----------------------------
# Configuración del broker MQTT
# -----------------------------
BROKER = "test.mosquitto.org"
PORT = 1883
INPUT_TOPIC = "trafico/camaras/patentes"
OUTPUT_TOPIC = "trafico/estadisticas"
ALERT_TOPIC = "trafico/alertas"

# -----------------------------
# Configuración InfluxDB
# -----------------------------
INFLUX_HOST = "http://localhost:8181"
INFLUX_DATABASE = "trafico_data"
INFLUX_TOKEN = "apiv3_7x0kXPqP3BY5BvaJs-SH0WMWFdSuVyer2aigqI-qs4VNi23dCmrNCS1o7DGPpgSRLzhcSvocpqDKEEvi5fgapA"

client_influx = InfluxDBClient3(
    host=INFLUX_HOST, database=INFLUX_DATABASE, token=INFLUX_TOKEN
)

# -----------------------------
# Estructuras de datos
# -----------------------------
sum_velocidad = defaultdict(float)
conteo_velocidad = defaultdict(int)
patentes_detectadas = defaultdict(int)

client = mqtt.Client()


# -----------------------------
# Funciones MQTT
# -----------------------------
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("✅ Conectado al broker MQTT (Fog Node)")
        client.subscribe(INPUT_TOPIC)
    else:
        print("❌ Error de conexión MQTT:", rc)


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode())
        print(f"📥 Detección recibida: {payload}")

        camara_id = payload.get("camara_id")
        ubicacion = payload.get("ubicacion")
        velocidad = float(payload.get("velocidad_kmh", 0))
        patente = payload.get("patente")
        fecha = payload.get("datetime")

        # Actualizar promedios por cámara
        sum_velocidad[camara_id] += velocidad
        conteo_velocidad[camara_id] += 1
        promedio = sum_velocidad[camara_id] / conteo_velocidad[camara_id]

        # Registrar patente detectada
        patentes_detectadas[patente] += 1
        es_reincidente = patentes_detectadas[patente] > 1

        # -----------------------------
        # Publicar estadísticas
        # -----------------------------
        data_out = {
            "camara_id": camara_id,
            "ubicacion": ubicacion,
            "velocidad_promedio": round(promedio, 2),
            "vehiculos_detectados": conteo_velocidad[camara_id],
            "patente_actual": patente,
            "es_reincidente": es_reincidente,
        }

        client.publish(OUTPUT_TOPIC, json.dumps(data_out))
        print(f"📊 Estadísticas publicadas: {data_out}")

        # -----------------------------
        # Guardar estadísticas en InfluxDB
        # -----------------------------
        point = (
            Point("estadisticas_camara")
            .tag("camara_id", str(camara_id))
            .tag("ubicacion", ubicacion)
            .field("velocidad_promedio", promedio)
            .field("vehiculos_detectados", conteo_velocidad[camara_id])
            .field("es_reincidente", int(es_reincidente))
        )

        if fecha:
            point = point.time(datetime.fromisoformat(fecha).astimezone(timezone.utc))
        else:
            point = point.time(datetime.now(timezone.utc))

        client_influx.write(point)
        print("✅ Estadística guardada en InfluxDB")

        # -----------------------------
        # Detectar exceso de velocidad
        # -----------------------------
        if velocidad > 120:
            alerta = {
                "tipo": "Exceso de velocidad",
                "patente": patente,
                "velocidad_kmh": velocidad,
                "ubicacion": ubicacion,
                "camara_id": camara_id,
            }
            client.publish(ALERT_TOPIC, json.dumps(alerta))
            print(f"🚨 Alerta publicada: {alerta}")

            # Guardar alerta en InfluxDB
            alerta_point = (
                Point("alertas_velocidad")
                .tag("camara_id", str(camara_id))
                .tag("ubicacion", ubicacion)
                .tag("patente", patente)
                .field("velocidad_kmh", velocidad)
                .field("tipo", "Exceso de velocidad")
                .time(datetime.now(timezone.utc))
            )
            client_influx.write(alerta_point)
            print("⚠️ Alerta guardada en InfluxDB")

    except Exception as e:
        print("❌ Error procesando mensaje:", e)


# -----------------------------
# Ejecución principal
# -----------------------------
client.on_connect = on_connect
client.on_message = on_message

client.connect(BROKER, PORT, 60)
print("🚦 Nodo Fog escuchando tráfico vehicular...")
client.loop_forever()
