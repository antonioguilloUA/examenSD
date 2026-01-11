#
# Fichero: EV_Front.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Servidor Web (Frontend) para visualización del estado de la red.
#
# Funciones:
# 1. Renderizado: Sirve HTML dinámico con Jinja2 (Flask).
# 2. Desacoplamiento: NO accede a la BBDD. Consume datos JSON de la API de Central.
# 3. Tiempo Real: Muestra estado (Verde/Rojo/Azul) y datos de carga en vivo.
#

from flask import Flask, render_template
import requests
import os
import sys
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

app = Flask(__name__)

# ✅ MODIFICADO: Leer URL de Central desde .env (sin default hardcodeado)
CENTRAL_API_URL = os.getenv('CENTRAL_API_URL')
if not CENTRAL_API_URL:
    print("❌ ERROR: CENTRAL_API_URL no configurado en .env")
    print("   Ejemplo: CENTRAL_API_URL=http://13.48.27.135:5002/api/v1/status")
    sys.exit(1)

# ✅ MODIFICADO: Puerto configurable desde .env
FRONT_PORT = int(os.getenv('FRONT_PORT', '8080'))

def get_data_from_central():
    """Pide el JSON de estado a EV_Central"""
    try:
        # Timeout corto para no bloquear si la central está caída
        response = requests.get(CENTRAL_API_URL, timeout=2)
        if response.status_code == 200:
            data = response.json()
            return data.get("cps", [])
        else:
            print(f"Error API Central: {response.status_code}")
            return []
    except Exception as e:
        print(f"⚠️ No se puede conectar con EV_Central en {CENTRAL_API_URL}: {e}")
        return []

@app.route('/')
def index():
    # 1. Pedimos datos frescos a la Central
    cps_list = get_data_from_central()
    # 2. Renderizamos el HTML pasándole los datos
    return render_template('index.html', cps=cps_list)

if __name__ == '__main__':
    print(f"--- 🖥️ EV_Front iniciado en puerto {FRONT_PORT} ---")
    print(f"--- Conectando a Central en: {CENTRAL_API_URL} ---")
    app.run(host='0.0.0.0', port=FRONT_PORT, debug=True)