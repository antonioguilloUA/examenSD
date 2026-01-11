#
# Fichero: EV_W.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Microservicio externo de Meteorología (Weather Control Office).
#
# Funciones:
# 1. API Segura: Servidor REST que escucha exclusivamente por HTTPS (SSL/TLS).
# 2. Gateway: Conecta con OpenWeatherMap usando la API Key protegida en .env.
# 3. Lógica de Negocio: Decide si es viable cargar según temperatura y clima.
#
import os
import time
import datetime
import requests
import jwt
import threading
import json
import sys
from functools import wraps
from flask import Flask, jsonify, request, make_response
import ssl
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)
app.config['SECRET_KEY'] = os.getenv('FLASK_SECRET', 'mi_secreto_super_seguro_default')

OPENWEATHER_API_KEY = os.getenv('OPENWEATHER_API_KEY')

if not OPENWEATHER_API_KEY:
    print("⚠️  ADVERTENCIA: No se encontró OPENWEATHER_API_KEY en .env")
    print("   El servicio no podrá consultar datos meteorológicos reales.")

# Configuración de ubicaciones (puede modificarse en tiempo real)
LOCATION_MAPPING = {
    "MADRID": (40.4165, -3.70256),
    "BARCELONA": (41.38879, 2.15899),
    "SEVILLA": (37.38283, -5.97317),
    "BILBAO": (43.26298, -2.93498),
}

# ✅ MODIFICADO: URL de la Central desde .env (sin default hardcodeado)
CENTRAL_API_URL = os.getenv('CENTRAL_API_URL')
if not CENTRAL_API_URL:
    print("⚠️ WARNING: CENTRAL_API_URL no configurado en .env")
    print("   Las alertas proactivas no funcionarán correctamente.")
    CENTRAL_API_URL = 'http://localhost:5002/api/v1/status'

# Construir endpoint de alertas
# Si CENTRAL_API_URL es "http://x.x.x.x:5002/api/v1/status", quitamos "/status"
if CENTRAL_API_URL.endswith('/status'):
    CENTRAL_ALERT_ENDPOINT = CENTRAL_API_URL.replace('/status', '/weather/alert')
elif CENTRAL_API_URL.endswith('/api/v1'):
    CENTRAL_ALERT_ENDPOINT = f"{CENTRAL_API_URL}/weather/alert"
else:
    # Asumir que es la URL base
    CENTRAL_ALERT_ENDPOINT = f"{CENTRAL_API_URL}/api/v1/weather/alert"

# ✅ MODIFICADO: Puerto desde .env
EV_W_PORT = int(os.getenv('EV_W_PORT', '5000'))

# Estado de alertas por ubicación
alert_status = {}
CHECK_INTERVAL = 30  # segundos

def token_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        token = None
        if 'Authorization' in request.headers:
            try:
                token = request.headers['Authorization'].split(" ")[1]
            except IndexError:
                return jsonify({'message': 'Token con formato inválido!'}), 401
        if not token:
            return jsonify({'message': 'Falta el Token!'}), 401
        try:
            data = jwt.decode(token, app.config['SECRET_KEY'], algorithms=["HS256"])
        except Exception as e:
            return jsonify({'message': f'Token inválido: {e}'}), 401
        return f(*args, **kwargs)
    return decorated

@app.route('/login', methods=['POST'])
def login():
    auth = request.authorization
    if auth and auth.username == 'admin' and auth.password == 'password':
        token = jwt.encode({
            'user': auth.username,
            'exp': datetime.datetime.utcnow() + datetime.timedelta(hours=1)
        }, app.config['SECRET_KEY'], algorithm="HS256")
        return jsonify({'token': token})
    return make_response('No pudo verificar', 401, 
                        {'WWW-Authenticate': 'Basic realm="Login Required"'})

@app.route('/api/v1/weather/check/<string:location>', methods=['GET'])
@token_required
def check_weather_viability(location):
    """Endpoint para consultas puntuales de clima."""
    print(f"[*] EV_W: Solicitud recibida para {location}")
    location = location.upper()
    
    if location not in LOCATION_MAPPING:
        return jsonify({"viable": False, "message": "Ubicación desconocida"}), 200

    lat, lon = LOCATION_MAPPING[location]
    
    url = f"https://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid={OPENWEATHER_API_KEY}&units=metric"
    
    try:
        response = requests.get(url, timeout=5)
        data = response.json()
        
        if response.status_code != 200:
            return jsonify({"viable": False, 
                          "message": f"Error API clima: {data.get('message')}"}), 500

        weather_main = data['weather'][0]['main']
        temp = data['main']['temp']
        
        print(f"    -> Clima en {location}: {weather_main}, {temp}°C")

        bad_weather = ["Thunderstorm", "Snow", "Extreme"]
        
        if weather_main in bad_weather or temp < 0:
            return jsonify({
                "viable": False,
                "message": f"Clima peligroso: {weather_main}, {temp}°C",
                "weather": weather_main,
                "temp": temp
            }), 200
        else:
            return jsonify({
                "viable": True,
                "message": "Clima adecuado para carga",
                "weather": weather_main,
                "temp": temp
            }), 200

    except Exception as e:
        print(f"[!] Error conectando a OpenWeather: {e}")
        return jsonify({"viable": False, 
                       "message": "Error de conexión con servicio meteorológico"}), 500

@app.route('/api/v1/weather/locations', methods=['GET', 'POST'])
def manage_locations():
    """Permite consultar y modificar las ubicaciones monitoreadas."""
    if request.method == 'GET':
        return jsonify({"locations": list(LOCATION_MAPPING.keys())})
    
    elif request.method == 'POST':
        data = request.json
        location = data.get('location', '').upper()
        lat = data.get('lat')
        lon = data.get('lon')
        
        if location and lat and lon:
            LOCATION_MAPPING[location] = (float(lat), float(lon))
            print(f"[*] Nueva ubicación añadida: {location} ({lat}, {lon})")
            return jsonify({"status": "OK", "message": f"Ubicación {location} añadida"}), 200
        else:
            return jsonify({"error": "Faltan datos"}), 400

def check_all_locations():
    """Consulta el clima de todas las ubicaciones configuradas."""
    results = {}
    
    for location, (lat, lon) in LOCATION_MAPPING.items():
        url = f"https://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid={OPENWEATHER_API_KEY}&units=metric"
        
        try:
            response = requests.get(url, timeout=5)
            data = response.json()
            
            if response.status_code == 200:
                weather_main = data['weather'][0]['main']
                temp = data['main']['temp']
                
                # Determinar si hay alerta
                bad_weather = ["Thunderstorm", "Snow", "Extreme"]
                has_alert = (weather_main in bad_weather) or (temp < 0)
                
                results[location] = {
                    "weather": weather_main,
                    "temp": temp,
                    "alert": has_alert
                }
            else:
                results[location] = {
                    "weather": "Unknown",
                    "temp": None,
                    "alert": False,
                    "error": data.get('message', 'Unknown error')
                }
        except Exception as e:
            print(f"[!] Error consultando {location}: {e}")
            results[location] = {
                "weather": "Error",
                "temp": None,
                "alert": False,
                "error": str(e)
            }
    
    return results

def notify_central(location, alert_active, temp, weather):
    """Notifica a la Central sobre un cambio en el estado climático."""
    try:
        data = {
            "location": location,
            "alert": alert_active,
            "temp": temp,
            "weather": weather
        }
        
        response = requests.post(CENTRAL_ALERT_ENDPOINT, 
                               json=data, 
                               timeout=5)
        
        if response.status_code == 200:
            status = "ALERTA ACTIVA" if alert_active else "Alerta cancelada"
            print(f"[Notify] {status} notificada a Central para {location}")
            return True
        else:
            print(f"[!] Error notificando a Central: {response.status_code}")
            return False
            
    except Exception as e:
        print(f"[!] Error conectando con Central: {e}")
        return False

def weather_monitor_thread():
    """
    Hilo que monitoriza el clima cada 30 segundos y notifica cambios.
    Este es el componente PROACTIVO del sistema.
    """
    global alert_status
    
    print("\n[*] ☁️  Monitor climático PROACTIVO iniciado")
    print(f"[*] Consultando cada {CHECK_INTERVAL} segundos")
    print(f"[*] Ubicaciones monitoreadas: {', '.join(LOCATION_MAPPING.keys())}")
    print(f"[*] Notificando alertas a: {CENTRAL_ALERT_ENDPOINT}\n")
    
    while True:
        try:
            # Consultar todas las ubicaciones
            weather_data = check_all_locations()
            
            # Analizar cambios y notificar
            for location, data in weather_data.items():
                current_alert = data.get('alert', False)
                previous_alert = alert_status.get(location, False)
                
                # Si el estado cambió, notificar a Central
                if current_alert != previous_alert:
                    temp = data.get('temp', 'N/A')
                    weather = data.get('weather', 'Unknown')
                    
                    if current_alert:
                        print(f"\n⚠️  [ALERTA] {location}: {weather}, {temp}°C")
                    else:
                        print(f"\n✓ [OK] {location}: Alerta cancelada. {weather}, {temp}°C")
                    
                    # Notificar a Central
                    notify_central(location, current_alert, temp, weather)
                    
                    # Actualizar estado
                    alert_status[location] = current_alert
                else:
                    # Sin cambios, solo log silencioso
                    temp = data.get('temp', 'N/A')
                    weather = data.get('weather', 'Unknown')
                    status_emoji = "⚠️ " if current_alert else "✓"
                    print(f"{status_emoji} {location}: {weather}, {temp}°C", end=' | ')
            
            print()  # Nueva línea después de mostrar todas las ubicaciones
            
        except Exception as e:
            print(f"[!] Error en monitor climático: {e}")
        
        # Esperar antes de la próxima consulta
        time.sleep(CHECK_INTERVAL)

def start_flask_app():
    """Inicia el servidor Flask en un hilo separado."""
    print("--- 🌤️ EV_W (Real Weather Service) ---")
    print(f"--- Puerto: {EV_W_PORT} ---")
    print(f"--- Central API: {CENTRAL_API_URL} ---")
    
    cert_file = 'certificado_servidor.crt'
    key_file = 'clave_privada_servidor.pem'
    
    if not os.path.exists(cert_file) or not os.path.exists(key_file):
        print(f"[!] ERROR: Falta {cert_file} o {key_file}")
        print("    Asegúrate de haber ejecutado 'python generar_certificados.py' primero.")
        sys.exit(1)

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_file, key_file)
    
    app.run(host='0.0.0.0', port=EV_W_PORT, ssl_context=context, threaded=True)

if __name__ == '__main__':
    # Iniciar monitor climático en hilo separado
    monitor_thread = threading.Thread(target=weather_monitor_thread, daemon=True)
    monitor_thread.start()
    
    # Pequeño delay para que el monitor arranque antes que Flask
    time.sleep(1)
    
    # Iniciar servidor Flask (bloquea el hilo principal)
    start_flask_app()