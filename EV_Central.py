#
# Fichero: EV_Central.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Núcleo del sistema (Backend). Actúa como orquestador SOA.
#
# Funciones:
# 1. Gestión Concurrente: Maneja hilos para Sockets, Kafka y API REST simultáneamente.
# 2. Seguridad: Descifra peticiones (AES) y valida topología en BBDD local.
# 3. Integración: Consulta API REST externa (EV_W) vía HTTPS para validar clima.
# 4. API Interna: Expone endpoints JSON para alimentar al Frontend (EV_Front).
#
import socket
import database
import time
import os
import threading
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
import collections
import sys
import requests
from requests.auth import HTTPBasicAuth
from dotenv import load_dotenv
from flask import Flask, jsonify, request
import logging
from common import encrypt_message, decrypt_message, generate_encryption_key
from audit_system import AuditSystem

log = logging.getLogger('werkzeug')
log.setLevel(logging.ERROR)

load_dotenv()

# Sistema de auditoría
audit = AuditSystem("central_audit.json")

GLOBAL_KEY = os.getenv('KEY_GLOBAL')
if not GLOBAL_KEY:
    print("❌ Error: No se encontró KEY_GLOBAL en el archivo .env")
    sys.exit(1)

# --- Configuración ---
# ✅ MODIFICADO: Leer configuración desde .env si no se pasan argumentos
try:
    HOST = sys.argv[1]
    PORT = int(sys.argv[2])
    KAFKA_BROKER = sys.argv[3]
except IndexError:
    print("⚠️ Faltan argumentos. Usando valores de .env")
    HOST = os.getenv('CENTRAL_HOST', '0.0.0.0')
    PORT = int(os.getenv('CENTRAL_SOCKET_PORT', '65432'))
    KAFKA_BROKER = os.getenv('KAFKA_BROKER')
    if not KAFKA_BROKER:
        print("❌ ERROR: KAFKA_BROKER no configurado en .env ni como argumento")
        print(f"Uso: python {sys.argv[0]} <HOST> <PORT> <KAFKA_BROKER>")
        print("  O configura KAFKA_BROKER en el archivo .env")
        sys.exit(1)

# ✅ MODIFICADO: Puerto API desde .env
CENTRAL_API_PORT = int(os.getenv('CENTRAL_API_PORT', '5002'))

print(f"--- CONFIGURACIÓN ACTUAL ---")
print(f"📡 SOCKET:  {HOST}:{PORT}")
print(f"🏢 KAFKA:   {KAFKA_BROKER}")
print(f"🌐 API:     puerto {CENTRAL_API_PORT}")
print(f"----------------------------")

REQUESTS_TOPIC = 'charge_requests'
COMMANDS_TOPIC = 'charge_commands'
UPDATES_TOPIC = 'charge_updates'
DRIVER_NOTIFICATIONS_TOPIC = 'driver_notifications'

kafka_producer = None
last_updates = collections.deque(maxlen=5)
live_charging_data = {}
cp_last_heartbeat = collections.defaultdict(float)
HEARTBEAT_TIMEOUT = 15

# ✅ MODIFICADO: Leer EV_W_URL desde .env (sin default hardcodeado)
EV_W_BASE = os.getenv('EV_W_URL')
if not EV_W_BASE:
    print("⚠️ WARNING: EV_W_URL no configurado en .env, usando localhost")
    EV_W_BASE = 'https://localhost:5000'

EV_W_SERVICE_URL = f"{EV_W_BASE}/api/v1/weather/check"
EV_W_LOGIN_URL = f"{EV_W_BASE}/login"

print(f"🌤️ EV_W:    {EV_W_BASE}")

# Diccionario para alertas climáticas activas
weather_alerts = {}

def get_auth_token():
    """Se conecta a EV_W para obtener un token JWT."""
    login_url = EV_W_LOGIN_URL
    try:
        response = requests.post(login_url, auth=HTTPBasicAuth('admin', 'password'), 
                               verify='certificado_CA.crt', timeout=5)
        if response.status_code == 200:
            return response.json().get('token')
        else:
            print(f"[!] Fallo login en EV_W: {response.status_code}")
            audit.log_event("ERROR", "central", "Fallo autenticación EV_W", 
                          {"status_code": response.status_code})
            return None
    except Exception as e:
        print(f"[!] Error conectando para login: {e}")
        audit.log_event("ERROR", "central", "Error conexión EV_W", {"error": str(e)})
        return None

def draw_panel():
    """Limpia la terminal y dibuja el panel de estado."""
    os.system('cls' if os.name == 'nt' else 'clear')
    print("--- ⚡ EVCharging Network Central Monitor ⚡ ---")
    print("="*80)
    print(f"{'ID':<10} | {'Location':<15} | {'Status':<50}")
    print("-"*80)

    all_cps = database.get_all_cps()
    if not all_cps:
        print("No charging points registered yet...")
    else:
        for cp in all_cps:
            cp_id, location, status = cp
            display_status = status.split('#')[0]
            
            live_data = next((up for up in last_updates if up.startswith(f"UPDATE#{cp_id}")), None)
            if live_data and display_status == "Suministrando":
                parts = live_data.split('#')
                if len(parts) >= 6:
                    status = f"Suministrando a {parts[2]} | {parts[3]} kWh | {parts[4]} EUR | {parts[5]}s"

            if display_status == "Activado":
                status_colored = f"\033[42m{status:^50}\033[0m"
            elif display_status == "Averiado":
                status_colored = f"\033[41m{status:^50}\033[0m"
            elif display_status == "Fuera de Servicio":
                status_colored = f"\033[48;5;208m{status:^50}\033[0m"
            elif display_status == "DESCONECTADO":
                status_colored = f"\033[100m{status:^50}\033[0m"
            elif display_status == "Suministrando":
                status_colored = f"\033[42m{status:^50}\033[0m"
            else:
                status_colored = f"{status:^50}"

            print(f"{cp_id:<10} | {location:<15} | {status_colored}")

    print("="*80)
    print("Recent Updates:")
    for update in last_updates:
        print(f"  {update}")
    
    print("\nComandos: PARAR <CP_ID> | REANUDAR <CP_ID> | REVOCAR <CP_ID> | SALIR")
    print("="*80)

# --- Hilo 1: Listener de Sockets (Autenticación y Heartbeats) ---
def network_listener():
    """Escucha conexiones de socket de los Monitores (CP_M)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((HOST, PORT))
        s.listen()
        print(f"[*] Socket listener iniciado en {HOST}:{PORT}")
        
        while True:
            conn, addr = s.accept()
            client_ip = addr[0]
            
            with conn:
                data = conn.recv(1024)
                if not data:
                    continue
                    
                message = data.decode('utf-8')
                
                try:
                    parts = message.split('#')
                    command = parts[0]
                    
                    if command == "AUTHENTICATE" and len(parts) == 3:
                        # Formato: AUTHENTICATE#CP_ID#CREDENTIAL
                        cp_id, provided_credential = parts[1], parts[2]
                        
                        # Verificar que el CP está registrado
                        stored_credential = database.get_cp_credential(cp_id)
                        
                        if not stored_credential:
                            audit.log_event("SECURITY", client_ip, 
                                          f"Intento autenticación CP no registrado: {cp_id}", 
                                          user_id=cp_id)
                            conn.sendall(b"AUTH_FAILED#NOT_REGISTERED")
                            continue
                        
                        # Validar credenciales
                        if provided_credential != stored_credential:
                            audit.log_event("SECURITY", client_ip, 
                                          f"Credenciales inválidas para {cp_id}", 
                                          user_id=cp_id)
                            conn.sendall(b"AUTH_FAILED#INVALID_CREDENTIALS")
                            continue
                        
                        # Autenticación exitosa - Generar clave de cifrado única
                        encryption_key = generate_encryption_key()
                        database.store_cp_encryption_key(cp_id, encryption_key)
                        
                        # Actualizar estado
                        database.update_cp_status(cp_id, "Activado")
                        cp_last_heartbeat[cp_id] = time.time()
                        
                        audit.log_event("AUTH", client_ip, 
                                      f"Autenticación exitosa: {cp_id}", 
                                      {"encryption_key_assigned": True},
                                      user_id=cp_id)
                        
                        # Enviar clave al CP
                        response = f"AUTH_SUCCESS#{encryption_key.decode('utf-8')}"
                        conn.sendall(response.encode('utf-8'))
                        print(f"[Auth] CP {cp_id} autenticado. Clave asignada.")
                    
                    elif command == "HEARTBEAT" and len(parts) == 2:
                        cp_id = parts[1]
                        cp_last_heartbeat[cp_id] = time.time()
                        
                        current_status = database.get_cp_status(cp_id)
                        if current_status != "Activado" and "Suministrando" not in str(current_status):
                            database.update_cp_status(cp_id, "Activado")
                        
                        conn.sendall(b"HEARTBEAT_ACK")
                    
                    elif command == "AVERIA" and len(parts) == 2:
                        cp_id = parts[1]
                        cp_last_heartbeat[cp_id] = time.time()
                        database.update_cp_status(cp_id, "Averiado")
                        
                        audit.log_event("SERVICE", client_ip, 
                                      f"CP averiado: {cp_id}", 
                                      user_id=cp_id)
                        conn.sendall(b"AVERIA_ACK")
                    
                    else:
                        conn.sendall(b"UNKNOWN_COMMAND")
                        
                except Exception as e:
                    print(f"[Socket] Error procesando mensaje: {e}")
                    audit.log_event("ERROR", client_ip, "Error procesando socket", 
                                  {"error": str(e)})
                    conn.sendall(b"ERROR")

# --- Hilo 2: Consumidor Kafka (Solicitudes de Drivers) ---
def kafka_requests_consumer():
    """Consume peticiones de carga y autoriza si el CP está Activado Y el clima es viable."""
    while True:
        try:
            consumer = KafkaConsumer(
                REQUESTS_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset='latest',
                group_id='central-server-group'
            )
            print("[*] Kafka consumer for requests started.")
            
            for message in consumer:
                # Obtener la clave de cifrado del CP
                cp_id_from_key = message.key.decode('utf-8') if message.key else None
                
                # Intentar con GLOBAL_KEY primero (para compatibilidad con drivers)
                request_msg = decrypt_message(message.value, GLOBAL_KEY)
                
                if request_msg is None:
                    print("[!] Mensaje corrupto recibido en REQUESTS")
                    audit.log_event("ERROR", "kafka", "Mensaje corrupto en REQUESTS")
                    continue

                print(f"\n[Kafka] Received charge request: {request_msg}")
                
                try:
                    parts = request_msg.split('#')
                    if parts[0] == "REQUEST" and len(parts) == 3:
                        driver_id, cp_id = parts[1], parts[2]
                        
                        cp_status = database.get_cp_status(cp_id)
                        
                        if cp_status == "Activado":
                            cp_location = database.get_cp_location(cp_id)
                            
                            if not cp_location:
                                print(f"[!] Denegado: {driver_id} en {cp_id}. Location unknown.")
                                audit.log_event("SERVICE", "kafka", 
                                              f"Petición denegada - Location desconocida",
                                              {"driver": driver_id, "cp": cp_id})
                                continue
                            
                            # Verificar alertas climáticas activas
                            if weather_alerts.get(cp_location, False):
                                print(f"[!] DENEGADO: {driver_id} en {cp_id}. Alerta climática activa.")
                                audit.log_event("SERVICE", "kafka",
                                              f"Petición denegada - Alerta climática",
                                              {"driver": driver_id, "cp": cp_id, "location": cp_location})
                                continue
                            
                            # Consultar clima en EV_W
                            weather_url = f"{EV_W_SERVICE_URL}/{cp_location}"
                            is_weather_viable = False
                            weather_message = ""

                            try:
                                token = get_auth_token()
                                headers = {'Authorization': f'Bearer {token}'} if token else {}
                                response = requests.get(weather_url, headers=headers, 
                                                      verify='certificado_CA.crt', timeout=5)
                                weather_data = response.json()
                                is_weather_viable = weather_data.get("viable", False)
                                weather_message = weather_data.get("message", "N/A")
                            except Exception as req_err:
                                print(f"[!] Error comunicando con EV_W: {req_err}")
                                weather_message = "Fallo de comunicación con servicio meteorológico."
                                audit.log_event("ERROR", "kafka", 
                                              "Error consultando EV_W", {"error": str(req_err)})
                            
                            if is_weather_viable:
                                new_status = f"Suministrando#{driver_id}"
                                database.update_cp_status(cp_id, new_status)
                                
                                if kafka_producer:
                                    auth_message = f"AUTHORIZE_CHARGE#{driver_id}"
                                    
                                    # Usar la clave específica del CP
                                    cp_key = database.get_cp_encryption_key(cp_id)
                                    if not cp_key:
                                        print(f"[!] No hay clave para {cp_id}. Usando GLOBAL_KEY.")
                                        cp_key = GLOBAL_KEY
                                    
                                    try:
                                        encrypted_auth = encrypt_message(auth_message, cp_key)
                                        kafka_producer.send(COMMANDS_TOPIC, 
                                                          key=cp_id.encode('utf-8'), 
                                                          value=encrypted_auth)
                                        kafka_producer.flush()
                                        print(f"[*] AUTORIZADO: {cp_id}. Clima: {weather_message}")
                                        
                                        audit.log_event("SERVICE", "kafka",
                                                      f"Carga autorizada en {cp_id}",
                                                      {"driver": driver_id, "weather": weather_message})
                                    except Exception as e:
                                        print(f"[!] Error cifrando/enviando autorización: {e}")
                                        audit.log_event("ERROR", "kafka",
                                                      "Error enviando autorización", {"error": str(e)})
                            else:
                                print(f"[!] DENEGADO: {driver_id} en {cp_id}. Motivo: {weather_message}")
                                audit.log_event("SERVICE", "kafka",
                                              f"Carga denegada - Clima inadecuado",
                                              {"driver": driver_id, "cp": cp_id, "reason": weather_message})
                        else:
                            print(f"[!] DENEGADO: {driver_id} en {cp_id}. Estado: {cp_status}")
                            audit.log_event("SERVICE", "kafka",
                                          f"Carga denegada - CP no disponible",
                                          {"driver": driver_id, "cp": cp_id, "status": cp_status})
                            
                except Exception as e:
                    print(f"[!] Error processing Kafka request: {e}")
                    audit.log_event("ERROR", "kafka", "Error procesando request", {"error": str(e)})
                    
        except NoBrokersAvailable:
            time.sleep(5)
        except Exception as e:
            print(f"[Kafka Requests] Error: {e}")
            time.sleep(5)

# --- Hilo 3: Consumidor Kafka (Updates de Motores) ---
def kafka_updates_consumer():
    """Escucha el topic 'charge_updates' de los Motores (CP_E)."""
    while True:
        try:
            consumer = KafkaConsumer(
                UPDATES_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                auto_offset_reset='latest',
                group_id='central-server-updates-group',
                key_deserializer=lambda k: k.decode('utf-8') if k else None
            )
            print("[*] Kafka consumer for updates started.")
            
            for message in consumer:
                cp_id = message.key
                
                # Obtener clave específica del CP
                cp_key = database.get_cp_encryption_key(cp_id) if cp_id else None
                if not cp_key:
                    cp_key = GLOBAL_KEY
                
                update = decrypt_message(message.value, cp_key)
                if update is None:
                    print(f"[!] Mensaje de {cp_id} no se pudo descifrar")
                    audit.log_event("SECURITY", "kafka",
                                  f"Mensaje corrupto desde {cp_id}",
                                  user_id=cp_id)
                    continue

                parts = update.split('#')
                msg_type = parts[0]

                if msg_type == "UPDATE":
                    if len(parts) >= 6:
                        cp_id = parts[1]
                        live_charging_data[cp_id] = {
                            "kwh": parts[3],
                            "cost": parts[4],
                            "time": parts[5]
                        }
                    last_updates.append(update)

                elif msg_type == "CHARGE_COMPLETE":
                    print(f"\n[Kafka] Received Charge Complete: {update}")
                    if len(parts) >= 6:
                        cp_id, driver_id = parts[1], parts[2]
                        kwh, cost, duration = parts[3], parts[4], parts[5]

                        database.update_cp_status(cp_id, "Activado")
                        print(f"[*] CP '{cp_id}' is now available.")
                        
                        if cp_id in live_charging_data:
                            del live_charging_data[cp_id]

                        if kafka_producer:
                            ticket_message = f"TICKET#CP: {cp_id}#Duration: {duration}s#Energy: {kwh} kWh#Cost: {cost} EUR"
                            encrypted_ticket = encrypt_message(ticket_message, GLOBAL_KEY)
                            kafka_producer.send(DRIVER_NOTIFICATIONS_TOPIC, 
                                              key=driver_id.encode('utf-8'), 
                                              value=encrypted_ticket)
                            kafka_producer.flush()
                            print(f"[*] Sent ticket to driver '{driver_id}'.")
                            
                            audit.log_event("SERVICE", "kafka",
                                          f"Carga completada en {cp_id}",
                                          {"driver": driver_id, "kwh": kwh, "cost": cost})

        except NoBrokersAvailable:
            print("[Kafka Updates] Broker not available. Retrying...")
            time.sleep(5)
        except Exception as e:
            print(f"[Kafka Updates] An error occurred: {e}")
            time.sleep(5)

# --- Hilo 4: Vigilante de Heartbeats (Health Checker) ---
def health_check_thread():
    """Vigilante de heartbeats."""
    print("[*] Hilo de vigilancia de heartbeats iniciado.")
    while True:
        try:
            time.sleep(HEARTBEAT_TIMEOUT / 2)
            now = time.time()
            cp_ids = list(cp_last_heartbeat.keys())
            
            for cp_id in cp_ids:
                last_heard = cp_last_heartbeat.get(cp_id, 0)
                if (now - last_heard) > HEARTBEAT_TIMEOUT:
                    current_status = database.get_cp_status(cp_id)
                    if current_status and current_status != "DESCONECTADO":
                        print(f"\n[Health] ¡Conexión perdida con {cp_id}! Marcando DESCONECTADO.")
                        database.update_cp_status(cp_id, "DESCONECTADO")
                        
                        audit.log_event("SERVICE", "central",
                                      f"CP desconectado: {cp_id}",
                                      user_id=cp_id)
                        
                        if cp_id in cp_last_heartbeat:
                            del cp_last_heartbeat[cp_id]
        except Exception as e:
            print(f"[Health] Error: {e}")

# --- Hilo 5: Comandos de Administrador ---
def admin_input_thread():
    """Hilo para leer comandos de administrador."""
    print("[*] Hilo de comandos de Admin iniciado.")
    while True:
        try:
            command_line = input()
            parts = command_line.strip().split()
            if not parts:
                continue

            command = parts[0].upper()
            
            if command == "SALIR":
                print("[Admin] (Pulsa Ctrl+C para apagar el servidor).")
                continue

            if len(parts) < 2:
                print(f"[Admin] Comando '{command}' requiere un <CP_ID>.")
                continue
            
            cp_id = parts[1].upper()

            if command == "PARAR":
                print(f"[Admin] Procesando PARAR para {cp_id}...")
                if kafka_producer:
                    cp_key = database.get_cp_encryption_key(cp_id) or GLOBAL_KEY
                    msg_encrypted = encrypt_message("STOP_SERVICE", cp_key)
                    kafka_producer.send(COMMANDS_TOPIC, key=cp_id.encode('utf-8'), 
                                      value=msg_encrypted)
                    kafka_producer.flush()
                
                database.update_cp_status(cp_id, "Fuera de Servicio")
                audit.log_event("SERVICE", "admin", f"CP parado manualmente: {cp_id}", 
                              user_id=cp_id)
                print(f"[Admin] {cp_id} puesto como 'Fuera de Servicio'.")

            elif command == "REANUDAR":
                print(f"[Admin] Procesando REANUDAR para {cp_id}...")
                database.update_cp_status(cp_id, "Activado")
                audit.log_event("SERVICE", "admin", f"CP reanudado: {cp_id}", 
                              user_id=cp_id)
                print(f"[Admin] {cp_id} puesto como 'Activado'.")
            
            elif command == "REVOCAR":
                print(f"[Admin] Revocando clave de cifrado de {cp_id}...")
                if database.revoke_cp_encryption_key(cp_id):
                    database.update_cp_status(cp_id, "Fuera de Servicio")
                    audit.log_event("SECURITY", "admin", 
                                  f"Clave revocada para {cp_id}",
                                  {"reason": "admin_command"},
                                  user_id=cp_id)
                    print(f"[Admin] Clave revocada. {cp_id} debe re-autenticarse.")
                else:
                    print(f"[Admin] Error revocando clave de {cp_id}.")
            else:
                print(f"[Admin] Comando desconocido: '{command}'")
                
        except EOFError:
            time.sleep(1)
        except Exception as e:
            print(f"[Admin] Error: {e}")

# --- SERVIDOR API REST (Para el Front) ---
app = Flask(__name__)

@app.route('/api/v1/status', methods=['GET'])
def get_global_status():
    """Devuelve el estado de todos los puntos de carga en JSON."""
    try:
        conn = database.db_connect()
        if not conn:
            return jsonify({"error": "Database error"}), 500
        
        cursor = conn.cursor()
        cursor.execute("SELECT id, location, status FROM charging_points")
        rows = cursor.fetchall()
        conn.close()
        
        results = []
        for r in rows:
            cp_data = {
                "id": r[0],
                "location": r[1],
                "status": r[2]
            }
            
            # Incluir datos en vivo de carga
            cp_id = r[0]
            if cp_id in live_charging_data:
                cp_data["live_data"] = live_charging_data[cp_id]
            else:
                cp_data["live_data"] = None
            
            results.append(cp_data)
        
        return jsonify({"timestamp": time.time(), "cps": results})
    except Exception as e:
        print(f"[API Error] {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/api/v1/weather/alert', methods=['POST'])
def receive_weather_alert():
    """Recibe alertas climáticas de EV_W."""
    try:
        data = request.json
        location = data.get('location')
        alert_active = data.get('alert', False)
        temp = data.get('temp', 'N/A')
        
        weather_alerts[location] = alert_active
        
        status_msg = "ALERTA ACTIVA" if alert_active else "Alerta cancelada"
        print(f"\n[Weather API] {status_msg} en {location} (Temp: {temp}°C)")
        
        audit.log_event("SERVICE", request.remote_addr,
                      f"Alerta climática {status_msg} en {location}",
                      {"temp": temp, "alert": alert_active})
        
        # Si hay alerta, parar CPs en esa ubicación
        if alert_active:
            all_cps = database.get_all_cps()
            for cp_id, cp_location, cp_status in all_cps:
                if cp_location == location and cp_status == "Activado":
                    if kafka_producer:
                        cp_key = database.get_cp_encryption_key(cp_id) or GLOBAL_KEY
                        msg_encrypted = encrypt_message("STOP_SERVICE", cp_key)
                        kafka_producer.send(COMMANDS_TOPIC, key=cp_id.encode('utf-8'),
                                          value=msg_encrypted)
                        kafka_producer.flush()
                    database.update_cp_status(cp_id, "Fuera de Servicio")
                    print(f"[Weather] CP {cp_id} detenido por alerta climática.")
        
        return jsonify({"status": "OK", "message": "Alert received"}), 200
    except Exception as e:
        print(f"[Weather API Error] {e}")
        return jsonify({"error": str(e)}), 500

def start_api_server():
    """Inicia el servidor API REST."""
    print(f"--- 🌐 API REST de Central iniciada en puerto {CENTRAL_API_PORT} ---")
    app.run(host='0.0.0.0', port=CENTRAL_API_PORT, debug=False, use_reloader=False)

# --- Hilo Principal (Main) ---
if __name__ == "__main__":
    database.initialize_database()
    
    while kafka_producer is None:
        try:
            kafka_producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER)
            print("[*] Kafka producer connected.")
        except NoBrokersAvailable:
            print("[Main] Kafka broker not available. Retrying in 5s...")
            time.sleep(5)

    socket_thread = threading.Thread(target=network_listener, daemon=True)
    requests_thread = threading.Thread(target=kafka_requests_consumer, daemon=True)
    updates_thread = threading.Thread(target=kafka_updates_consumer, daemon=True)
    health_thread = threading.Thread(target=health_check_thread, daemon=True)
    admin_thread = threading.Thread(target=admin_input_thread, daemon=True)
    api_thread = threading.Thread(target=start_api_server, daemon=True)

    socket_thread.start()
    requests_thread.start()
    updates_thread.start()
    health_thread.start()
    admin_thread.start()
    api_thread.start()

    audit.log_event("SERVICE", "central", "Sistema Central iniciado",
                   {"host": HOST, "port": PORT, "kafka": KAFKA_BROKER})

    try:
        while True:
            time.sleep(4)
    except KeyboardInterrupt:
        print("\n[*] Apagando servidor.")
        audit.log_event("SERVICE", "central", "Sistema Central detenido")
        if kafka_producer:
            kafka_producer.close()
        sys.exit(0)