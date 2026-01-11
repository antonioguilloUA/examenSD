#
# Fichero: generar_certificados.py
# Autor: Antonio Vicente Guillo Oliver
# Descripción: Script de infraestructura de clave pública (PKI).
#
# Funciones:
# 1. Generación de claves: Crea pares de claves RSA privadas/públicas.
# 2. Certificados: Genera certificados X.509 autofirmados para servidor y CA.
# 3. Configuración SSL: Prepara los archivos .crt y .pem necesarios para Flask.
#
# ✅ MODIFICADO: Lee IPs adicionales desde .env (variable CERT_EXTRA_IPS)
#
import datetime
import ipaddress
import os
import sys
from cryptography import x509
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import rsa
from dotenv import load_dotenv

load_dotenv()

def generate_pki():
    print("=" * 60)
    print("       GENERADOR DE CERTIFICADOS SSL/TLS")
    print("=" * 60)
    
    # ✅ Leer IPs adicionales desde .env
    extra_ips_str = os.getenv('CERT_EXTRA_IPS', '')
    extra_ips = [ip.strip() for ip in extra_ips_str.split(',') if ip.strip()]
    
    print(f"\n[Config] IPs adicionales desde .env: {extra_ips if extra_ips else 'Ninguna'}")
    print(f"[Config] Para añadir más IPs, edita CERT_EXTRA_IPS en .env")
    print()
    
    # ===========================================
    # 1. GENERAR CA (Autoridad Certificadora)
    # ===========================================
    print("[1/3] Generando Autoridad Certificadora (CA)...")
    
    ca_key = rsa.generate_private_key(
        public_exponent=65537, 
        key_size=2048, 
        backend=default_backend()
    )
    
    ca_subject = x509.Name([
        x509.NameAttribute(x509.NameOID.COUNTRY_NAME, u"ES"),
        x509.NameAttribute(x509.NameOID.ORGANIZATION_NAME, u"EVCharging Network"),
        x509.NameAttribute(x509.NameOID.COMMON_NAME, u"EVCharging_CA"),
    ])
    
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_subject)
        .issuer_name(ca_subject)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.datetime.utcnow())
        .not_valid_after(datetime.datetime.utcnow() + datetime.timedelta(days=365))
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None), 
            critical=True
        )
        .sign(ca_key, hashes.SHA256(), default_backend())
    )
    
    # Guardar certificado CA
    with open("certificado_CA.crt", "wb") as f:
        f.write(ca_cert.public_bytes(serialization.Encoding.PEM))
    print("    ✓ certificado_CA.crt generado")

    # ===========================================
    # 2. GENERAR CERTIFICADO DEL SERVIDOR
    # ===========================================
    print("[2/3] Generando certificado del servidor...")
    
    server_key = rsa.generate_private_key(
        public_exponent=65537, 
        key_size=2048, 
        backend=default_backend()
    )
    
    server_subject = x509.Name([
        x509.NameAttribute(x509.NameOID.COUNTRY_NAME, u"ES"),
        x509.NameAttribute(x509.NameOID.ORGANIZATION_NAME, u"EVCharging Network"),
        x509.NameAttribute(x509.NameOID.COMMON_NAME, u"ev_server"),
    ])
    
    # Crear CSR (Certificate Signing Request)
    csr = (
        x509.CertificateSigningRequestBuilder()
        .subject_name(server_subject)
        .sign(server_key, hashes.SHA256(), default_backend())
    )
    
    # ===========================================
    # 3. CONSTRUIR LISTA DE SANs (Subject Alternative Names)
    # ===========================================
    print("[3/3] Configurando SANs (Subject Alternative Names)...")
    
    san_list = [
        x509.DNSName(u"ev_w"),
        x509.DNSName(u"ev_registry"),
        x509.DNSName(u"ev_central"),
        x509.DNSName(u"localhost"),
        x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
    ]
    print("    ✓ DNS: ev_w, ev_registry, ev_central, localhost")
    print("    ✓ IP: 127.0.0.1")
    
    # Añadir IPs extra desde .env
    for ip_str in extra_ips:
        try:
            ip_obj = ipaddress.IPv4Address(ip_str)
            san_list.append(x509.IPAddress(ip_obj))
            print(f"    ✓ IP: {ip_str} (desde .env)")
        except ipaddress.AddressValueError:
            print(f"    ✗ IP inválida ignorada: {ip_str}")
    
    # Firmar certificado del servidor con la CA
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(csr.subject)
        .issuer_name(ca_subject)
        .public_key(csr.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.datetime.utcnow())
        .not_valid_after(datetime.datetime.utcnow() + datetime.timedelta(days=365))
        .add_extension(
            x509.SubjectAlternativeName(san_list), 
            critical=False
        )
        .sign(ca_key, hashes.SHA256(), default_backend())
    )
    
    # Guardar clave privada del servidor
    with open("clave_privada_servidor.pem", "wb") as f:
        f.write(server_key.private_bytes(
            encoding=serialization.Encoding.PEM, 
            format=serialization.PrivateFormat.TraditionalOpenSSL, 
            encryption_algorithm=serialization.NoEncryption()
        ))
    print("    ✓ clave_privada_servidor.pem generada")
    
    # Guardar certificado del servidor
    with open("certificado_servidor.crt", "wb") as f:
        f.write(server_cert.public_bytes(serialization.Encoding.PEM))
    print("    ✓ certificado_servidor.crt generado")
    
    # ===========================================
    # RESUMEN
    # ===========================================
    print()
    print("=" * 60)
    print("✅ CERTIFICADOS GENERADOS CORRECTAMENTE")
    print("=" * 60)
    print()
    print("Archivos generados:")
    print("  • certificado_CA.crt        - Certificado de la CA (distribuir a clientes)")
    print("  • certificado_servidor.crt  - Certificado del servidor")
    print("  • clave_privada_servidor.pem - Clave privada (¡MANTENER SEGURA!)")
    print()
    print("Uso:")
    print("  1. Copiar certificado_CA.crt a todas las máquinas cliente (CP_M)")
    print("  2. Usar certificado_servidor.crt y clave_privada_servidor.pem en EV_W y EV_Registry")
    print()
    print("Si necesitas añadir más IPs, edita CERT_EXTRA_IPS en .env y ejecuta de nuevo.")
    print("=" * 60)

if __name__ == "__main__":
    generate_pki()