import paho.mqtt.client as mqtt
import ssl
import time
import random
import json

# --- Configuration HiveMQ Cloud ---
MQTT_HOST = "55c71e0323aa4662bc9c9af961d7becb.s1.eu.hivemq.cloud"
MQTT_PORT = 8883
MQTT_USERNAME = "stationenv_gateway"
MQTT_PASSWORD = "chaymaslama"

DEVICE_ID = "station1"
TOPIC_DATA = f"stationenv/{DEVICE_ID}/data"
TOPIC_STATUS = f"stationenv/{DEVICE_ID}/status"
TOPIC_COMMANDE = f"stationenv/{DEVICE_ID}/commande"

# --- Etat modifiable a distance ---
etat = {
    "seuil_temp": 28.0,
    "aeration_forcee": None  # None = auto, "ouvrir" ou "fermer" = manuel
}

# --- Callbacks ---
def on_connect(client, userdata, flags, reason_code, properties=None):
    if reason_code == 0:
        print("Connecte a HiveMQ Cloud avec succes.")
        client.subscribe(TOPIC_COMMANDE, qos=1)
        print(f"Abonne au topic : {TOPIC_COMMANDE}")
        client.publish(TOPIC_STATUS, json.dumps({"status": "online"}), qos=1, retain=True)
    else:
        print(f"Echec de connexion, code : {reason_code}")

def on_message(client, userdata, msg):
    try:
        commande = json.loads(msg.payload.decode())
        print(f"Commande recue : {commande}")

        if "seuil_temp" in commande:
            etat["seuil_temp"] = float(commande["seuil_temp"])
            print(f"Nouveau seuil de temperature : {etat['seuil_temp']} C")

        if "aeration" in commande:
            if commande["aeration"] in ("ouvrir", "fermer", "auto"):
                etat["aeration_forcee"] = None if commande["aeration"] == "auto" else commande["aeration"]
                print(f"Aeration forcee : {etat['aeration_forcee']}")

    except (json.JSONDecodeError, ValueError) as e:
        print(f"Commande invalide : {e}")

def on_disconnect(client, userdata, flags, reason_code, properties=None):
    if reason_code != 0:
        print(f"Deconnexion inattendue (code {reason_code}). Tentative de reconnexion automatique...")
    else:
        print("Deconnecte proprement du broker.")

# --- Simulation de lecture capteur ---
GAZ_SEUIL = 800

def lire_capteur_simule():
    temperature = round(random.uniform(20.0, 35.0), 2)
    humidite = round(random.uniform(30.0, 60.0), 2)
    luminosite = random.randint(200, 4095)
    gaz = random.randint(300, 1000)
    mouvement = random.random() < 0.3
    return temperature, humidite, luminosite, gaz, mouvement

# --- Client MQTT ---
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
client.tls_set(cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS)

# --- Reconnexion automatique en cas de coupure (backoff exponentiel) ---
client.reconnect_delay_set(min_delay=1, max_delay=30)

# --- LWT : message publie AUTOMATIQUEMENT par le broker en cas de deconnexion brutale ---
client.will_set(
    TOPIC_STATUS,
    payload=json.dumps({"status": "offline"}),
    qos=1,
    retain=True
)

client.on_connect = on_connect
client.on_message = on_message
client.on_disconnect = on_disconnect

client.connect(MQTT_HOST, MQTT_PORT)
client.loop_start()

print("Passerelle StationEnv demarree. Ctrl+C pour arreter.")

try:
    while True:
        temperature, humidite, luminosite, gaz, mouvement = lire_capteur_simule()
        alerte_auto = temperature > etat["seuil_temp"]

        if etat["aeration_forcee"] == "ouvrir":
            aeration_ouverte = True
        elif etat["aeration_forcee"] == "fermer":
            aeration_ouverte = False
        else:
            aeration_ouverte = alerte_auto

        payload = {
            "temperature": temperature,
            "humidite": humidite,
            "luminosite": luminosite,
            "gaz": gaz,
            "mouvement": mouvement,
            "alerte": alerte_auto,
            "alerte_gaz": gaz > GAZ_SEUIL,
            "aeration_ouverte": aeration_ouverte,
            "seuil_actuel": etat["seuil_temp"],
            "timestamp": time.time()
        }

        result = client.publish(TOPIC_DATA, json.dumps(payload), qos=0)
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            print(f"Publie : {payload}")
        else:
            print(f"Echec de publication (code {result.rc}) - donnee perdue, en attente de reconnexion")

        time.sleep(3)

except KeyboardInterrupt:
    print("\nArret propre de la passerelle.")
    client.publish(TOPIC_STATUS, json.dumps({"status": "offline"}), qos=1, retain=True)
    time.sleep(0.5)
    client.loop_stop()
    client.disconnect()