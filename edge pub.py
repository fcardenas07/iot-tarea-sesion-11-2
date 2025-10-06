import time
import json
import random
from datetime import datetime
import paho.mqtt.client as mqtt

# -----------------------------
# Configuración del broker MQTT
# -----------------------------
BROKER = "test.mosquitto.org"  # Cambia a la IP o dominio de tu broker
PORT = 1883
TOPIC = "trafico/camaras/patentes"

client = mqtt.Client()
client.connect(BROKER, PORT, 60)

# -----------------------------
# Funciones auxiliares
# -----------------------------


# Genera una patente chilena aleatoria (nuevo formato: 4 letras + 2 números)
def generar_patente():
    letras = "".join(random.choices("ABCDEFGHIJKLMNOPQRSTUVWXYZ", k=4))
    numeros = "".join(random.choices("0123456789", k=2))
    return letras + numeros


# Lugares de detección simulados
CAMARAS = [
    {"id": 1, "ubicacion": "Av. Kennedy - Las Condes"},
    {"id": 2, "ubicacion": "Autopista Central - Santiago Centro"},
    {"id": 3, "ubicacion": "Ruta 68 - Pudahuel"},
    {"id": 4, "ubicacion": "Costanera Norte - Providencia"},
    {"id": 5, "ubicacion": "Vespucio Sur - La Florida"},
]

# -----------------------------
# Publicación de datos
# -----------------------------
try:
    while True:
        camara = random.choice(CAMARAS)
        patente = generar_patente()
        velocidad = round(random.uniform(40, 130), 1)
        fecha = datetime.now().isoformat()

        data = {
            "datetime": fecha,
            "camara_id": camara["id"],
            "ubicacion": camara["ubicacion"],
            "patente": patente,
            "velocidad_kmh": velocidad,
        }

        payload = json.dumps(data)
        client.publish(TOPIC, payload)
        print(f"📸 Detección enviada: {payload}")

        # Espera aleatoria para simular tráfico variable
        time.sleep(random.uniform(1.5, 4.0))

except KeyboardInterrupt:
    print("\n⛔ Publicador detenido.")
    client.disconnect()
