import sqlite3

DATABASE_FILE = "central_server.db"

def db_connect():
    """Creates a database connection to the SQLite database."""
    conn = None
    try:
        conn = sqlite3.connect(DATABASE_FILE)
    except sqlite3.Error as e:
        print(f"Error connecting to database: {e}")
    return conn

def initialize_database():
    """Initializes the database, creating the necessary tables if they don't exist."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            
            # Tabla de Charging Points
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS charging_points (
                    id TEXT PRIMARY KEY,
                    location TEXT NOT NULL,
                    status TEXT NOT NULL
                );
            """)
            
            # Nueva tabla: Credenciales de CPs
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS cp_credentials (
                    cp_id TEXT PRIMARY KEY,
                    credential TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (cp_id) REFERENCES charging_points(id)
                );
            """)
            
            # Nueva tabla: Claves de cifrado por CP
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS cp_encryption_keys (
                    cp_id TEXT PRIMARY KEY,
                    encryption_key TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (cp_id) REFERENCES charging_points(id)
                );
            """)
            
            conn.commit()
            print("[DB] Database initialized successfully.")
        except sqlite3.Error as e:
            print(f"Error creating table: {e}")
        finally:
            conn.close()
    else:
        print("[DB] Error! Cannot create the database connection.")

def register_cp(cp_id, location, status="DESCONECTADO"):
    """Register a new Charging Point or update an existing one."""
    conn = db_connect()
    if conn is not None:
        try:
            sql = """
                INSERT INTO charging_points (id, location, status)
                VALUES (?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    location=excluded.location,
                    status=excluded.status;
            """
            cursor = conn.cursor()
            cursor.execute(sql, (cp_id, location, status))
            conn.commit()
            print(f"[DB] Registered/Updated CP: {cp_id} at {location} with status {status}")
        except sqlite3.Error as e:
            print(f"Error registering CP: {e}")
        finally:
            conn.close()

def store_cp_credential(cp_id, credential):
    """Almacena las credenciales de un CP."""
    conn = db_connect()
    if conn is not None:
        try:
            sql = """
                INSERT INTO cp_credentials (cp_id, credential)
                VALUES (?, ?)
                ON CONFLICT(cp_id) DO UPDATE SET credential=excluded.credential;
            """
            cursor = conn.cursor()
            cursor.execute(sql, (cp_id, credential))
            conn.commit()
        except sqlite3.Error as e:
            print(f"Error storing credential: {e}")
        finally:
            conn.close()

def get_cp_credential(cp_id):
    """Recupera las credenciales de un CP."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT credential FROM cp_credentials WHERE cp_id = ?", (cp_id,))
            result = cursor.fetchone()
            return result[0] if result else None
        except sqlite3.Error as e:
            print(f"Error fetching credential: {e}")
            return None
        finally:
            conn.close()
    return None

def store_cp_encryption_key(cp_id, encryption_key):
    """Almacena la clave de cifrado de un CP."""
    conn = db_connect()
    if conn is not None:
        try:
            # Convertir bytes a string si es necesario
            if isinstance(encryption_key, bytes):
                encryption_key = encryption_key.decode('utf-8')
                
            sql = """
                INSERT INTO cp_encryption_keys (cp_id, encryption_key)
                VALUES (?, ?)
                ON CONFLICT(cp_id) DO UPDATE SET 
                    encryption_key=excluded.encryption_key,
                    created_at=CURRENT_TIMESTAMP;
            """
            cursor = conn.cursor()
            cursor.execute(sql, (cp_id, encryption_key))
            conn.commit()
        except sqlite3.Error as e:
            print(f"Error storing encryption key: {e}")
        finally:
            conn.close()

def get_cp_encryption_key(cp_id):
    """Recupera la clave de cifrado de un CP."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT encryption_key FROM cp_encryption_keys WHERE cp_id = ?", (cp_id,))
            result = cursor.fetchone()
            if result:
                # Retornar como bytes si está almacenado como string
                key = result[0]
                if isinstance(key, str):
                    key = key.encode('utf-8')
                return key
            return None
        except sqlite3.Error as e:
            print(f"Error fetching encryption key: {e}")
            return None
        finally:
            conn.close()
    return None

def revoke_cp_encryption_key(cp_id):
    """Revoca (elimina) la clave de cifrado de un CP."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM cp_encryption_keys WHERE cp_id = ?", (cp_id,))
            conn.commit()
            print(f"[DB] Encryption key revoked for {cp_id}")
            return True
        except sqlite3.Error as e:
            print(f"Error revoking key: {e}")
            return False
        finally:
            conn.close()
    return False

def get_all_cps():
    """Retrieves all charging points from the database."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT id, location, status FROM charging_points ORDER BY id")
            cps = cursor.fetchall()
            return cps
        except sqlite3.Error as e:
            print(f"Error fetching CPs: {e}")
            return []
        finally:
            conn.close()
    return []

def update_cp_status(cp_id, new_status):
    """Updates the status of a specific Charging Point."""
    conn = db_connect()
    if conn is not None:
        try:
            sql = "UPDATE charging_points SET status = ? WHERE id = ?"
            cursor = conn.cursor()
            cursor.execute(sql, (new_status, cp_id))
            conn.commit()
        except sqlite3.Error as e:
            print(f"Error updating status for {cp_id}: {e}")
        finally:
            conn.close()

def get_cp_status(cp_id):
    """Devuelve el estado actual de un CP específico."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT status FROM charging_points WHERE id = ?", (cp_id,))
            result = cursor.fetchone()
            return result[0] if result else None
        except sqlite3.Error as e:
            print(f"Error fetching status for {cp_id}: {e}")
            return None
        finally:
            conn.close()
    return None

def get_cp_location(cp_id):
    """Devuelve la ubicación (location) de un CP específico."""
    conn = db_connect()
    if conn is not None:
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT location FROM charging_points WHERE id = ?", (cp_id,))
            result = cursor.fetchone()
            return result[0] if result else None
        except sqlite3.Error as e:
            print(f"Error fetching location for {cp_id}: {e}")
            return None
        finally:
            conn.close()
    return None