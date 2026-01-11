#
# Fichero: EV_Registry.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Servicio de Soporte para Registro de componentes.
#
# Funciones:
# 1. API REST/HTTPS: Permite el alta de nuevos Puntos de Carga de forma segura.
# 2. Persistencia: Gestiona la base de datos de inventario.
#
from flask import Flask, request, jsonify
import database
import ssl
import os
import sys
from dotenv import load_dotenv
from common import generate_cp_credentials
from audit_system import AuditSystem

load_dotenv()

app = Flask(__name__)
audit = AuditSystem("registry_audit.json")

# Clave maestra para generar credenciales
REGISTRY_MASTER_KEY = os.getenv('REGISTRY_MASTER_KEY')
if not REGISTRY_MASTER_KEY:
    print("⚠️ WARNING: REGISTRY_MASTER_KEY no configurado, usando valor por defecto")
    REGISTRY_MASTER_KEY = 'default_master_key'

# ✅ MODIFICADO: Puerto configurable desde .env
REGISTRY_PORT = int(os.getenv('REGISTRY_PORT', '5001'))

database.initialize_database()

@app.route('/api/v1/registry/register', methods=['POST'])
def register_cp():
    """
    Registra un nuevo CP y le asigna credenciales únicas.
    
    Request JSON:
    {
        "id": "CP_A",
        "location": "MADRID"
    }
    
    Response JSON:
    {
        "status": "OK",
        "message": "CP registrado",
        "credential": "hash_unico_del_cp"
    }
    """
    client_ip = request.remote_addr
    data = request.json
    cp_id = data.get('id')
    location = data.get('location')
    
    if not cp_id or not location:
        audit.log_event("ERROR", client_ip, "Registro fallido - Datos incompletos", 
                       {"cp_id": cp_id, "location": location})
        return jsonify({"error": "Faltan datos (id o location)"}), 400
    
    # Generar credenciales únicas para este CP
    credential = generate_cp_credentials(cp_id, REGISTRY_MASTER_KEY)
    
    # Registrar CP en la base de datos
    database.register_cp(cp_id, location, "DESCONECTADO")
    
    # Almacenar credenciales
    database.store_cp_credential(cp_id, credential)
    
    audit.log_event("AUTH", client_ip, f"CP registrado: {cp_id}", 
                   {"location": location}, user_id=cp_id)
    
    print(f"[Registry] CP {cp_id} registrado en {location}")
    print(f"[Registry] Credencial generada: {credential[:20]}...")
    
    return jsonify({
        "status": "OK",
        "message": f"CP {cp_id} registrado exitosamente",
        "credential": credential
    }), 200

@app.route('/api/v1/registry/delete/<string:cp_id>', methods=['DELETE'])
def delete_cp(cp_id):
    """Da de baja un CP del sistema."""
    client_ip = request.remote_addr
    
    database.register_cp(cp_id, "Unknown", "INACTIVO")
    
    audit.log_event("SERVICE", client_ip, f"CP dado de baja: {cp_id}", 
                   user_id=cp_id)
    
    print(f"[Registry] CP {cp_id} dado de baja")
    return jsonify({
        "status": "OK",
        "message": f"CP {cp_id} eliminado"
    }), 200

@app.route('/api/v1/registry/health', methods=['GET'])
def health_check():
    """Endpoint de salud del servicio."""
    return jsonify({"status": "OK", "service": "EV_Registry"}), 200

if __name__ == '__main__':
    print("--- 📋 EV_Registry (HTTPS) ---")
    print(f"--- Puerto: {REGISTRY_PORT} ---")
    print(f"Usando clave maestra: {REGISTRY_MASTER_KEY[:10]}...")
    
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    try:
        context.load_cert_chain('certificado_servidor.crt', 'clave_privada_servidor.pem')
    except FileNotFoundError:
        print("[!] No se encuentran los certificados. Ejecuta primero generar_certificados.py")
        sys.exit(1)
    except ssl.SSLError as e:
        print(f"[!] Error SSL: {e}")
        sys.exit(1)

    app.run(host='0.0.0.0', port=REGISTRY_PORT, ssl_context=context, debug=False)