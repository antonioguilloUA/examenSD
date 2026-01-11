#
# Fichero: EV_Driver.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Aplicación cliente para los usuarios (Conductores).
#
# Funciones:
# 1. Solicitud de Carga: Genera peticiones, las cifra y las envía al topic de Kafka.
# 2. Recepción de Tickets: Hilo dedicado ("Listener") que escucha notificaciones.
# 3. Interfaz CLI: Menú sencillo para interactuar con la red de carga.
#

from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
import time
import threading
import sys
import os
from dotenv import load_dotenv
from common import encrypt_message, decrypt_message

# Cargar variables de entorno
load_dotenv()
GLOBAL_KEY = os.getenv('KEY_GLOBAL')

if not GLOBAL_KEY:
    print("❌ ERROR: KEY_GLOBAL no configurado en .env")
    sys.exit(1)

# --- Configuración (Parametrizada) ---
# ✅ MODIFICADO: Soporta argumentos O variables de entorno
try:
    DRIVER_ID = sys.argv[1]
    KAFKA_BROKER = sys.argv[2]
except IndexError:
    # Intentar leer de .env si no hay argumentos
    DRIVER_ID = os.getenv('DRIVER_ID')
    KAFKA_BROKER = os.getenv('KAFKA_BROKER')
    
    if not DRIVER_ID or not KAFKA_BROKER:
        print("Error: Faltan argumentos o configuración en .env")
        print(f"Uso: python {sys.argv[0]} <Driver_ID> <Kafka_Broker_IP:Port>")
        print("  O configura DRIVER_ID y KAFKA_BROKER en .env")
        sys.exit(1)

# --- Kafka Topics ---
REQUESTS_TOPIC = 'charge_requests'  # Para enviar solicitudes de carga
NOTIFICATIONS_TOPIC = 'driver_notifications'  # Para recibir notificaciones (tickets)

# --- Hilo Consumidor (Listener de Notificaciones) ---
def notification_listener():
    """Listens for notifications (like tickets) from CENTRAL."""
    while True:
        try:
            consumer = KafkaConsumer(
                NOTIFICATIONS_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset='latest',  # Solo queremos mensajes nuevos
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                group_id=f"driver-group-{DRIVER_ID}"
            )
            print(f"[Listener] Hilo de notificaciones iniciado para {DRIVER_ID}.")
            
            # Bucle infinito escuchando mensajes
            for message in consumer:
                if message.key == DRIVER_ID:
                    # Descifrar ticket
                    encrypted_content = message.value  # Recibe bytes cifrados
                    
                    decrypted_content = decrypt_message(encrypted_content, GLOBAL_KEY)
                    
                    if decrypted_content:
                        ticket = decrypted_content.replace('#', '\n- ')
                        print("\n--- 🧾 Tu Recibo de Carga 🧾 ---")
                        print(f"- {ticket}")
                        print("-------------------------------------\n")
                    else:
                        print("\n[!] Error: Recibido mensaje que no se pudo descifrar.")
                
            consumer.close()  # Cerrar consumidor si el bucle termina
        except NoBrokersAvailable:
            print(f"[Listener] Kafka broker no disponible en {KAFKA_BROKER}. Reintentando...")
            time.sleep(5)
        except Exception as e:
            print(f"[Listener] Ocurrió un error: {e}")
            time.sleep(5)

# --- Funciones del Productor ---
def create_producer():
    """Crea y devuelve un productor de Kafka. Reintenta si falla."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER
            )
            print(f"[Producer] Productor de Kafka conectado a {KAFKA_BROKER}.")
            return producer
        except NoBrokersAvailable:
            print(f"[Producer] Kafka broker no disponible en {KAFKA_BROKER}. Reintentando...")
            time.sleep(5)

def send_charge_request(producer, cp_id):
    try:
        # 1. Crear mensaje plano
        msg_plano = f"REQUEST#{DRIVER_ID}#{cp_id}"
        
        # 2. Cifrar mensaje PASANDO LA CLAVE
        if not GLOBAL_KEY:
            print("[!] Error: No tengo clave para cifrar.")
            return

        msg_cifrado = encrypt_message(msg_plano, GLOBAL_KEY) 
        
        # 3. Enviar
        producer.send(REQUESTS_TOPIC, value=msg_cifrado)
        producer.flush()
        print(f"[*] Solicitud ENCRIPTADA enviada para cargar en '{cp_id}'")
    except Exception as e:
        print(f"[!] Error enviando mensaje: {e}")
        
# --- Aplicación Principal ---
if __name__ == "__main__":
    print(f"--- 🚗 App de Conductor ({DRIVER_ID}) ---")
    print(f"--- Kafka: {KAFKA_BROKER} ---")
    
    # 1. Arranca el hilo listener (consumidor) en segundo plano.
    listener = threading.Thread(target=notification_listener, daemon=True)
    listener.start()
    
    # 2. Crea el productor (que usará el hilo principal)
    kafka_producer = create_producer()
    
    # 3. Bucle principal (interfaz de usuario)
    while True:
        try:
            target_cp = input("\nIntroduce el ID del CP a usar (o 'q' para salir): ")
            if target_cp.lower() == 'q':
                break
            if target_cp:
                send_charge_request(kafka_producer, target_cp.upper())
        except KeyboardInterrupt:
            break

    print(f"[*] App de conductor {DRIVER_ID} apagándose.")
    kafka_producer.close()