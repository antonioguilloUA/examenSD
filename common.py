#
# Fichero: common.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Librería de utilidades compartidas (Seguridad).
#
# Funciones:
# 1. Cifrado Simétrico: Implementa AES (Fernet) para proteger mensajes.
# 2. Estandarización: Asegura que todos los módulos usen el mismo algoritmo.
# 3. Gestión de Errores: Controla excepciones criptográficas.
#
from cryptography.fernet import Fernet
import hashlib
import secrets
import base64

def encrypt_message(message_str, key):
    """Cifra usando la clave que le pases como argumento."""
    if not key:
        raise ValueError("Falta la clave de cifrado")
    
    cipher_suite = Fernet(key)
    
    if isinstance(message_str, str):
        message_bytes = message_str.encode('utf-8')
    else:
        message_bytes = message_str
        
    return cipher_suite.encrypt(message_bytes)

def decrypt_message(token_bytes, key):
    """Descifra usando la clave que le pases como argumento."""
    if not key:
        return None

    try:
        cipher_suite = Fernet(key)
        decrypted_bytes = cipher_suite.decrypt(token_bytes)
        return decrypted_bytes.decode('utf-8')
    except Exception as e:
        print(f"[Crypto] Error: {e}")
        return None

def generate_cp_credentials(cp_id, master_key):
    """
    Genera credenciales únicas para un CP basándose en su ID.
    Retorna un token que el CP usará para autenticarse.
    """
    # Crear un hash único combinando CP_ID con la clave maestra
    credential_string = f"{cp_id}:{master_key}:{secrets.token_hex(16)}"
    credential_hash = hashlib.sha256(credential_string.encode()).hexdigest()
    return credential_hash

def generate_encryption_key():
    """Genera una nueva clave de cifrado simétrico Fernet."""
    return Fernet.generate_key()

def derive_key_from_credential(credential, cp_id):
    """
    Deriva una clave Fernet válida desde una credencial.
    Esto asegura que cada CP tenga una clave única.
    """
    # Usar HKDF o similar para derivar clave, aquí simplificado:
    key_material = hashlib.sha256(f"{credential}:{cp_id}".encode()).digest()
    # Fernet necesita una clave de 32 bytes en base64url
    fernet_key = base64.urlsafe_b64encode(key_material)
    return fernet_key

def validate_credential(cp_id, provided_credential, stored_credential):
    """Valida si las credenciales coinciden."""
    return provided_credential == stored_credential