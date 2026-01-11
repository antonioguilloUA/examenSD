#
# Fichero: EV_CP_E.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Simula el "Motor" o Hardware del Punto de Carga.
#
# Funciones:
# 1. Simulación Física: Calcula consumo de kWh y coste monetario por segundo.
# 2. Comunicación Segura: Cifra (AES) y envía actualizaciones (UPDATES) por Kafka.
# 3. Recepción de Comandos: Escucha y descifra órdenes (AUTHORIZE/STOP) de la Central.
# 4. Health Check: Expone un puerto TCP local para que el Monitor sepa que está vivo.
#
import threading
import time
import socket
import sys
import os
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from dotenv import load_dotenv
from common import encrypt_message, decrypt_message

load_dotenv()

# Clave global de respaldo
GLOBAL_KEY = os.getenv('KEY_GLOBAL')

if not GLOBAL_KEY:
    print("❌ ERROR: KEY_GLOBAL no configurado en .env")
    sys.exit(1)

# --- Configuración ---
# ✅ MODIFICADO: Soporta argumentos O variables de entorno
try:
    CP_ID = sys.argv[1]
    HEALTH_PORT = int(sys.argv[2])
    KAFKA_BROKER = sys.argv[3]
except IndexError:
    # Intentar leer de .env si no hay argumentos
    CP_ID = os.getenv('CP_ID')
    HEALTH_PORT = os.getenv('ENGINE_HEALTH_PORT')
    KAFKA_BROKER = os.getenv('KAFKA_BROKER')
    
    if not CP_ID or not HEALTH_PORT or not KAFKA_BROKER:
        print("Error: Faltan argumentos o configuración en .env")
        print(f"Uso: python {sys.argv[0]} <CP_ID> <Health_Port> <Kafka_Broker_IP:Port>")
        print("  O configura CP_ID, ENGINE_HEALTH_PORT y KAFKA_BROKER en .env")
        sys.exit(1)
    
    HEALTH_PORT = int(HEALTH_PORT)

COMMANDS_TOPIC = 'charge_commands'
UPDATES_TOPIC = 'charge_updates'
PRICE_PER_KWH = 0.45

is_charging = threading.Event()
active_simulation_thread = None
cp_encryption_key = None

def load_encryption_key():
    """Carga la clave de cifrado desde el archivo compartido con el Monitor."""
    global cp_encryption_key
    
    key_file = f"{CP_ID}_key_shared.txt"
    
    if os.path.exists(key_file):
        try:
            with open(key_file, 'r') as f:
                key = f.read().strip()
                if key:
                    cp_encryption_key = key.encode('utf-8') if isinstance(key, str) else key
                    print(f"[Engine] Clave de cifrado cargada: {key[:20]}...")
                    return True
        except Exception as e:
            print(f"[!] Error cargando clave: {e}")
    
    print("[!] No se pudo cargar clave específica. Usando GLOBAL_KEY.")
    cp_encryption_key = GLOBAL_KEY
    return False

def get_current_key():
    """Retorna la clave actual, recargándola si es necesario."""
    load_encryption_key()
    return cp_encryption_key if cp_encryption_key else GLOBAL_KEY

def health_check_server():
    """Servidor TCP para el Monitor."""
    # ✅ Siempre local (127.0.0.1) - Engine y Monitor están en la misma máquina
    health_host = '127.0.0.1'
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((health_host, HEALTH_PORT))
            s.listen()
            print(f"[*] Servidor de Health Check iniciado en {health_host}:{HEALTH_PORT}")
            while True:
                conn, addr = s.accept()
                with conn:
                    data = conn.recv(1024)
                    if data:
                        conn.sendall(b'OK')
    except Exception as e:
        print(f"[!] Servidor de Health Check falló: {e}")

def create_kafka_producer():
    """Crea un productor de Kafka."""
    try:
        producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER)
        print(f"[Engine] Productor de Kafka conectado a {KAFKA_BROKER}.")
        return producer
    except NoBrokersAvailable:
        print(f"[Engine] Kafka broker no disponible en {KAFKA_BROKER}.")
        return None

def charging_simulation(producer, driver_id):
    """Simula la carga."""
    start_time = time.time()
    kwh_consumed = 0.0
    print(f"\n[!!!] CARGA INICIADA para {driver_id} [!!!]")
    
    while is_charging.is_set():
        time.sleep(1)
        kwh_per_second = 0.025
        kwh_consumed += kwh_per_second
        elapsed_time = time.time() - start_time
        current_cost = kwh_consumed * PRICE_PER_KWH
        
        update_message = f"UPDATE#{CP_ID}#{driver_id}#{kwh_consumed:.4f}#{current_cost:.2f}#{int(elapsed_time)}"
        
        # Usar clave actual
        current_key = get_current_key()
        try:
            encrypted_update = encrypt_message(update_message, current_key)
            producer.send(UPDATES_TOPIC, key=CP_ID.encode('utf-8'), value=encrypted_update)
            producer.flush()
        except Exception as e:
            print(f"[!] Error enviando update: {e}")

    # Carga detenida
    final_elapsed_time = time.time() - start_time
    final_cost = kwh_consumed * PRICE_PER_KWH
    completion_message = f"CHARGE_COMPLETE#{CP_ID}#{driver_id}#{kwh_consumed:.4f}#{final_cost:.2f}#{int(final_elapsed_time)}"
    
    print(f"\n[DEBUG] Enviando mensaje de finalización cifrado...")
    
    current_key = get_current_key()
    try:
        encrypted_complete = encrypt_message(completion_message, current_key)
        producer.send(UPDATES_TOPIC, key=CP_ID.encode('utf-8'), value=encrypted_complete)
        producer.flush()
        print(f"\n[!!!] CARGA DETENIDA para {driver_id}. Informe final enviado. [!!!]")
    except Exception as e:
        print(f"[!] Error enviando completion: {e}")

def command_listener(producer):
    """Escucha comandos desde CENTRAL."""
    global active_simulation_thread, is_charging
    
    while True:
        try:
            consumer = KafkaConsumer(
                COMMANDS_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset='latest',
                key_deserializer=lambda k: k.decode('utf-8') if k else None
            )
            print(f"[*] Listener de comandos iniciado para '{CP_ID}'. Esperando autorización...")

            for message in consumer:
                if message.key == CP_ID:
                    # Intentar descifrar con clave actual
                    current_key = get_current_key()
                    command_value = decrypt_message(message.value, current_key)
                    
                    if command_value is None:
                        print(f"[Engine] Mensaje no se pudo descifrar. Reintentando con GLOBAL_KEY...")
                        command_value = decrypt_message(message.value, GLOBAL_KEY)
                        
                        if command_value is None:
                            print("[!] Mensaje completamente corrupto. Posible problema de claves.")
                            continue

                    print(f"\n[Engine] Comando recibido: {command_value}")
                    
                    parts = command_value.split('#')
                    command = parts[0]
                    
                    if command == "AUTHORIZE_CHARGE" and len(parts) == 2:
                        if not is_charging.is_set():
                            driver_id = parts[1]
                            is_charging.set()
                            active_simulation_thread = threading.Thread(
                                target=charging_simulation, 
                                args=(producer, driver_id)
                            )
                            active_simulation_thread.start()
                    
                    elif command == "STOP_SERVICE":
                        print("[Engine] Comando de PARADA recibido de CENTRAL.")
                        if is_charging.is_set():
                            print("[Engine] Deteniendo carga en curso...")
                            is_charging.clear()
                            if active_simulation_thread:
                                active_simulation_thread.join()
                            print("[Engine] Carga detenida.")
                        
        except NoBrokersAvailable:
            print("[Listener] Kafka broker no disponible. Reintentando...")
            time.sleep(5)
        except Exception as e:
            print(f"[Listener] Ocurrió un error: {e}")
            time.sleep(5)

# --- Main ---
if __name__ == "__main__":
    print(f"--- 🔌 Motor del Punto de Carga ({CP_ID}) ---")
    print(f"--- Health Port: {HEALTH_PORT} ---")
    print(f"--- Kafka: {KAFKA_BROKER} ---")
    
    # Cargar clave de cifrado
    load_encryption_key()

    producer = create_kafka_producer()
    if producer is None:
        sys.exit(1)

    # Iniciar hilos
    listener_thread = threading.Thread(target=command_listener, args=(producer,), daemon=True)
    listener_thread.start()
    
    health_thread = threading.Thread(target=health_check_server, daemon=True)
    health_thread.start()

    # Hilo principal
    while True:
        try:
            input("Pulsa Enter para DETENER la carga...\n")
            if is_charging.is_set():
                is_charging.clear()
                if active_simulation_thread:
                    active_simulation_thread.join()
            else:
                print("(No se está cargando actualmente. Esperando comando de Kafka.)")
        except (KeyboardInterrupt, EOFError):
            if is_charging.is_set():
                is_charging.clear()
            break
    
    print("[*] Apagando motor.")
    producer.close()