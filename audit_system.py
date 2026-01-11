import json
import datetime
import os
from threading import Lock

class AuditSystem:
    """Sistema de auditoría para registrar eventos del sistema."""
    
    def __init__(self, log_file="audit_log.json"):
        self.log_file = log_file
        self.lock = Lock()
        
        # Crear archivo si no existe
        if not os.path.exists(self.log_file):
            with open(self.log_file, 'w') as f:
                json.dump([], f)
    
    def log_event(self, event_type, source_ip, action, details=None, user_id=None):
        """
        Registra un evento en el sistema de auditoría.
        
        Args:
            event_type: Tipo de evento (AUTH, ERROR, SERVICE, SECURITY, etc.)
            source_ip: IP de origen del evento
            action: Acción realizada
            details: Detalles adicionales del evento
            user_id: ID del usuario/CP que genera el evento
        """
        event = {
            "timestamp": datetime.datetime.now().isoformat(),
            "event_type": event_type,
            "source_ip": source_ip,
            "user_id": user_id,
            "action": action,
            "details": details or {}
        }
        
        with self.lock:
            try:
                # Leer eventos existentes
                with open(self.log_file, 'r') as f:
                    events = json.load(f)
                
                # Agregar nuevo evento
                events.append(event)
                
                # Guardar de vuelta
                with open(self.log_file, 'w') as f:
                    json.dump(events, f, indent=2)
                    
                # También imprimir en consola
                print(f"[AUDIT] {event_type} | {source_ip} | {user_id or 'N/A'} | {action}")
                
            except Exception as e:
                print(f"[AUDIT ERROR] No se pudo registrar evento: {e}")
    
    def get_events(self, event_type=None, user_id=None, limit=100):
        """Recupera eventos filtrados del log."""
        try:
            with open(self.log_file, 'r') as f:
                events = json.load(f)
            
            # Filtrar
            if event_type:
                events = [e for e in events if e.get("event_type") == event_type]
            if user_id:
                events = [e for e in events if e.get("user_id") == user_id]
            
            # Retornar los últimos N eventos
            return events[-limit:]
        except Exception as e:
            print(f"[AUDIT ERROR] No se pudo leer log: {e}")
            return []