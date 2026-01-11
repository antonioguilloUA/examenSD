#
# Fichero: EC_CP_M.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Proceso "Monitor" del CP. Es un proceso SEPARADO del Engine.
#
# Funciones:
# 1. Se registra (por socket) con la Central.
# 2. Vigila al proceso Engine (EV_CP_E.py) localmente.
# 3. Envía 'HEARTBEAT' (verde) a la Central si el Engine está OK.
# 4. Envía 'AVERIA' (rojo) a la Central si el Engine falla.
#
# Si ESTE proceso (Monitor) falla (Ctrl+C), la Central deja de recibir
# Heartbeats y lo marca como 'DESCONECTADO' (gris).
#
import socket
import time
import sys
import threading
import requests
import json
import os
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

# --- Configuración (Parametrizada) ---
try:
    CP_ID = sys.argv[1]
    CP_LOCATION = sys.argv[2]
    CENTRAL_HOST = sys.argv[3]
    CENTRAL_PORT = int(sys.argv[4])
    ENGINE_HEALTH_PORT = int(sys.argv[5])
except IndexError:
    print("Error: Faltan argumentos.")
    print(f"Uso: python {sys.argv[0]} <CP_ID> <Location> <Central_Host> <Central_Port> <Engine_Health_Port>")
    sys.exit(1)

HEARTBEAT_INTERVAL = 5
ENGINE_HOST = '127.0.0.1'  # Siempre local - Engine está en la misma máquina

# ✅ MODIFICADO: Leer REGISTRY_URL desde .env
REGISTRY_URL = os.getenv('REGISTRY_URL', 'https://localhost:5001')

# Variables globales
cp_credential = None
cp_encryption_key = None
is_running = True
is_authenticated = False

print(f"--- 📡 CP MONITOR ({CP_ID} @ {CP_LOCATION}) ---")
print(f"[Config] Registry URL: {REGISTRY_URL}")
print(f"[Config] Central: {CENTRAL_HOST}:{CENTRAL_PORT}")

def send_to_central(message):
    """Envía un mensaje a la Central por socket."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(5.0)
            s.connect((CENTRAL_HOST, CENTRAL_PORT))
            s.sendall(message.encode('utf-8'))
            response = s.recv(1024)
            return response.decode('utf-8')
    except ConnectionRefusedError:
        print(f"[!] Conexión rechazada por CENTRAL {CENTRAL_HOST}:{CENTRAL_PORT}.")
    except socket.timeout:
        print(f"[!] Timeout conectando a CENTRAL.")
    except Exception as e:
        print(f"[!] Error de conexión a CENTRAL: {e}")
    return None

def check_engine_health():
    """Comprueba si el Engine (EV_CP_E) está respondiendo."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(2.0)
            s.connect((ENGINE_HOST, ENGINE_HEALTH_PORT))
            s.sendall(b'PING')
            response = s.recv(1024)
            return response == b'OK'
    except (ConnectionRefusedError, socket.timeout):
        return False
    except Exception as e:
        print(f"[!] Error comprobando el Engine: {e}")
        return False

def register_in_registry():
    """Se registra en el EV_Registry y obtiene credenciales."""
    global cp_credential
    
    print(f"\n[*] Registrándose en Registry ({REGISTRY_URL})...")
    
    url = f"{REGISTRY_URL}/api/v1/registry/register"
    data = {
        "id": CP_ID,
        "location": CP_LOCATION
    }
    
    try:
        response = requests.post(url, json=data, verify='certificado_CA.crt', timeout=5)
        
        if response.status_code == 200:
            result = response.json()
            cp_credential = result.get('credential')
            print(f"[✓] Registro exitoso!")
            print(f"[*] Credencial recibida: {cp_credential[:20]}...")
            
            # Guardar credencial en archivo local
            with open(f"{CP_ID}_credential.txt", 'w') as f:
                f.write(cp_credential)
            
            return True
        else:
            print(f"[!] Error en registro: {response.status_code}")
            print(f"    {response.text}")
            return False
            
    except Exception as e:
        print(f"[!] Error conectando con Registry: {e}")
        return False

def authenticate_with_central():
    """Se autentica con la Central usando las credenciales."""
    global cp_encryption_key, is_authenticated
    
    if not cp_credential:
        print("[!] No hay credenciales. Debes registrarte primero.")
        return False
    
    print(f"\n[*] Autenticándose con Central ({CENTRAL_HOST}:{CENTRAL_PORT})...")
    
    auth_message = f"AUTHENTICATE#{CP_ID}#{cp_credential}"
    response = send_to_central(auth_message)
    
    if response and response.startswith("AUTH_SUCCESS"):
        parts = response.split('#')
        if len(parts) == 2:
            cp_encryption_key = parts[1]
            print(f"[✓] Autenticación exitosa!")
            print(f"[*] Clave de cifrado recibida: {cp_encryption_key[:20]}...")
            
            # Guardar clave en archivo
            with open(f"{CP_ID}_encryption_key.txt", 'w') as f:
                f.write(cp_encryption_key)
            
            # Notificar al Engine sobre la nueva clave
            with open(f"{CP_ID}_key_shared.txt", 'w') as f:
                f.write(cp_encryption_key)
            
            is_authenticated = True
            return True
        else:
            print(f"[!] Respuesta inesperada: {response}")
            return False
    else:
        print(f"[!] Autenticación fallida: {response}")
        is_authenticated = False
        return False

def load_credentials_from_file():
    """Intenta cargar credenciales desde archivos locales."""
    global cp_credential, cp_encryption_key, is_authenticated
    
    try:
        with open(f"{CP_ID}_credential.txt", 'r') as f:
            cp_credential = f.read().strip()
        print(f"[*] Credencial cargada desde archivo.")
        
        with open(f"{CP_ID}_encryption_key.txt", 'r') as f:
            cp_encryption_key = f.read().strip()
        print(f"[*] Clave de cifrado cargada desde archivo.")
        
        # Actualizar archivo compartido con Engine
        with open(f"{CP_ID}_key_shared.txt", 'w') as f:
            f.write(cp_encryption_key)
        
        is_authenticated = True
        return True
    except FileNotFoundError:
        print("[*] No se encontraron credenciales guardadas.")
        return False

def menu_thread():
    """Hilo que muestra el menú de opciones."""
    global is_running
    
    print("\n" + "="*50)
    print("MENÚ DE OPCIONES")
    print("="*50)
    print("1. Registrarse en Registry")
    print("2. Autenticarse con Central")
    print("3. Ver estado actual")
    print("4. Salir")
    print("="*50)
    
    while is_running:
        try:
            print("\nSelecciona una opción (1-4): ", end='', flush=True)
            choice = input().strip()
            
            if choice == '1':
                register_in_registry()
            elif choice == '2':
                authenticate_with_central()
            elif choice == '3':
                print(f"\n--- Estado Actual ---")
                print(f"CP ID: {CP_ID}")
                print(f"Ubicación: {CP_LOCATION}")
                print(f"Registry URL: {REGISTRY_URL}")
                print(f"Central: {CENTRAL_HOST}:{CENTRAL_PORT}")
                print(f"Registrado: {'Sí' if cp_credential else 'No'}")
                print(f"Autenticado: {'Sí' if is_authenticated else 'No'}")
                print(f"Clave de cifrado: {'Asignada' if cp_encryption_key else 'No asignada'}")
            elif choice == '4':
                print("\n[*] Saliendo del Monitor...")
                is_running = False
                break
            else:
                print("[!] Opción no válida.")
                
        except EOFError:
            break
        except Exception as e:
            print(f"[!] Error en menú: {e}")

def monitoring_thread():
    """Hilo principal de monitorización."""
    global is_running
    
    engine_was_faulty = False
    
    # Dar tiempo al Engine a iniciar
    time.sleep(2)
    
    while is_running:
        try:
            if not is_authenticated:
                # No enviar heartbeats si no estamos autenticados
                time.sleep(HEARTBEAT_INTERVAL)
                continue
            
            is_engine_ok = check_engine_health()
            
            if is_engine_ok:
                message_to_central = f"HEARTBEAT#{CP_ID}"
                if engine_was_faulty:
                    print(f"[*] Motor recuperado. Enviando heartbeat.")
                    engine_was_faulty = False
            else:
                message_to_central = f"AVERIA#{CP_ID}"
                if not engine_was_faulty:
                    print(f"[!] MOTOR NO RESPONDE! Reportando AVERIA.")
                    engine_was_faulty = True

            send_to_central(message_to_central)
            time.sleep(HEARTBEAT_INTERVAL)
            
        except Exception as e:
            print(f"[!] Error en monitorización: {e}")
            time.sleep(HEARTBEAT_INTERVAL)

# --- Arranque ---
if __name__ == "__main__":
    # Intentar cargar credenciales existentes
    load_credentials_from_file()
    
    # Iniciar hilo de monitorización
    monitor_thread = threading.Thread(target=monitoring_thread, daemon=True)
    monitor_thread.start()
    
    # Ejecutar menú en el hilo principal
    try:
        menu_thread()
    except KeyboardInterrupt:
        print("\n[*] Monitor detenido por el usuario.")
        is_running = False
    
    print("[*] Monitor apagado.")