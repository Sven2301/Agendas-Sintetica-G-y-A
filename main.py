from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Response
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel
from datetime import date, time, timedelta
import os
import psycopg2
import urllib.parse

app = FastAPI(title="Sintetica GyA API con WebSockets")

DATABASE_URL = os.getenv("DATABASE_URL")

DAYS_ES = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
WEEKS_AHEAD = 8  # Horizonte automático de reservas futuras

class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except:
                pass

manager = ConnectionManager()

def get_db_connection():
    return psycopg2.connect(DATABASE_URL)

def init_db():
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS bookings (
            id SERIAL PRIMARY KEY,
            customer_name TEXT NOT NULL,
            booking_date TEXT NOT NULL,
            start_time TEXT NOT NULL,
            end_time TEXT NOT NULL,
            amount_paid REAL NOT NULL
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS fixed_rules (
            id SERIAL PRIMARY KEY,
            customer_name TEXT NOT NULL,
            day_of_week INTEGER NOT NULL,
            start_time TEXT NOT NULL,
            end_time TEXT NOT NULL,
            amount_paid REAL NOT NULL,
            start_date TEXT NOT NULL,
            active BOOLEAN DEFAULT TRUE
        )
    """)
    conn.commit()
    cursor.close()
    conn.close()

if DATABASE_URL:
    init_db()

class Booking(BaseModel):
    customer_name: str
    booking_date: date
    start_time: time
    end_time: time
    amount_paid: float

class FixedRuleCreate(BaseModel):
    customer_name: str
    start_date: date
    start_time: time
    end_time: time
    amount_paid: float

def sync_fixed_rules(conn):
    """Asegura que todas las reglas fijas activas tengan reservas creadas hasta WEEKS_AHEAD semanas adelante."""
    cursor = conn.cursor()
    today = date.today()
    horizon = today + timedelta(weeks=WEEKS_AHEAD)

    cursor.execute("""
        SELECT id, customer_name, day_of_week, start_time, end_time, amount_paid, start_date
        FROM fixed_rules
        WHERE active = TRUE
    """)
    rules = cursor.fetchall()

    for rule_id, c_name, dow, s_time, e_time, amount, r_start_str in rules:
        r_start = date.fromisoformat(r_start_str)
        # Empezar desde hoy o desde la fecha de inicio de la regla (la que sea posterior)
        cursor_date = max(today, r_start)
        # Avanzar hasta el próximo día de la semana que coincida con la regla
        days_until = (dow - cursor_date.weekday()) % 7
        target_date = cursor_date + timedelta(days=days_until)

        while target_date <= horizon:
            t_str = target_date.isoformat()
            # Solo insertar si ese horario está libre ese día
            cursor.execute("""
                SELECT 1 FROM bookings WHERE booking_date = %s AND start_time = %s
            """, (t_str, s_time))
            if not cursor.fetchone():
                cursor.execute("""
                    INSERT INTO bookings (customer_name, booking_date, start_time, end_time, amount_paid)
                    VALUES (%s, %s, %s, %s, %s)
                """, (f"{c_name} (Fijo)", t_str, s_time, e_time, amount))
            target_date += timedelta(days=7)

    conn.commit()
    cursor.close()

@app.get("/", response_class=HTMLResponse)
def read_root():
    if os.path.exists("index.html"):
        with open("index.html", "r", encoding="utf-8") as f:
            return f.read()
    return "<h1>Archivo index.html no encontrado</h1>"

# 📷 RUTA PARA SERVIR EL LOGO OFICIAL
@app.get("/logo.png")
def get_logo():
    if os.path.exists("logo.png"):
        return FileResponse("logo.png")
    return Response(status_code=404)

@app.get("/api/bookings")
def get_bookings(response: Response):
    response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    
    conn = get_db_connection()
    # Autocompletar reservas fijas futuras antes de responder
    sync_fixed_rules(conn)

    cursor = conn.cursor()
    cursor.execute("SELECT id, customer_name, booking_date, start_time, end_time, amount_paid FROM bookings")
    rows = cursor.fetchall()
    cursor.close()
    conn.close()

    eventos_calendario = []
    for row in rows:
        booking_id, customer_name, booking_date_val, start_time_val, end_time_val, amount_paid = row
        eventos_calendario.append({
            "id": str(booking_id),
            "title": f"⚽ {customer_name}",
            "start": f"{booking_date_val}T{start_time_val}",
            "end": f"{booking_date_val}T{end_time_val}",
            "extendedProps": {
                "customer_name": customer_name,
                "amount_paid": amount_paid
            }
        })
    return eventos_calendario

@app.post("/api/bookings")
async def create_booking(booking: Booking):
    conn = get_db_connection()
    cursor = conn.cursor()
    
    cursor.execute("""
        SELECT customer_name FROM bookings 
        WHERE booking_date = %s AND start_time = %s
    """, (str(booking.booking_date), str(booking.start_time)))
    
    espacio_ocupado = cursor.fetchone()
    
    if espacio_ocupado:
        cursor.close()
        conn.close()
        return {"status": "error", "message": f"Horario ya ocupado por: {espacio_ocupado[0]}"}
    
    cursor.execute("""
        INSERT INTO bookings (customer_name, booking_date, start_time, end_time, amount_paid)
        VALUES (%s, %s, %s, %s, %s)
    """, (booking.customer_name, str(booking.booking_date), str(booking.start_time), str(booking.end_time), booking.amount_paid))
    conn.commit()
    cursor.close()
    conn.close()
    
    await manager.broadcast("refresh")
    return {"status": "success", "message": "Reserva guardada con éxito"}

@app.delete("/api/bookings/{booking_id}")
async def delete_booking(booking_id: int):
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("DELETE FROM bookings WHERE id = %s", (booking_id,))
    conn.commit()
    cursor.close()
    conn.close()
    
    await manager.broadcast("refresh")
    return {"status": "success", "message": "Reserva eliminada"}

# 📌 CREAR NUEVA REGLA DE CANCHA FIJA
@app.post("/api/fixed-rules")
async def create_fixed_rule(rule: FixedRuleCreate):
    conn = get_db_connection()
    cursor = conn.cursor()

    dow = rule.start_date.weekday()
    s_time_str = str(rule.start_time)
    e_time_str = str(rule.end_time)
    clean_name = rule.customer_name.strip()

    # Evitar duplicar una regla activa para el mismo día y hora
    cursor.execute("""
        SELECT customer_name FROM fixed_rules
        WHERE active = TRUE AND day_of_week = %s AND start_time = %s
    """, (dow, s_time_str))
    existing = cursor.fetchone()
    if existing:
        cursor.close()
        conn.close()
        return {"status": "error", "message": f"Ya existe una cancha fija los {DAYS_ES[dow]} a las {s_time_str[:5]} ({existing[0]})"}

    cursor.execute("""
        INSERT INTO fixed_rules (customer_name, day_of_week, start_time, end_time, amount_paid, start_date, active)
        VALUES (%s, %s, %s, %s, %s, %s, TRUE)
    """, (clean_name, dow, s_time_str, e_time_str, rule.amount_paid, str(rule.start_date)))
    conn.commit()
    cursor.close()

    # Generar inmediatamente las reservas futuras en bookings
    sync_fixed_rules(conn)
    conn.close()

    await manager.broadcast("refresh")
    return {"status": "success", "message": "Cancha fija creada y programada automáticamente"}

@app.get("/api/fixed-clients")
def get_fixed_clients():
    today_str = date.today().isoformat()
    conn = get_db_connection()
    sync_fixed_rules(conn)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT id, customer_name, day_of_week, start_time, amount_paid, start_date
        FROM fixed_rules
        WHERE active = TRUE
        ORDER BY day_of_week ASC, start_time ASC
    """)
    rows = cursor.fetchall()

    result = []
    for r_id, c_name, dow, s_time, amount, r_start in rows:
        cursor.execute("""
            SELECT booking_date, start_time FROM bookings
            WHERE customer_name = %s AND booking_date >= %s
            ORDER BY booking_date ASC
            LIMIT 1
        """, (f"{c_name} (Fijo)", today_str))
        next_b = cursor.fetchone()

        result.append({
            "id": r_id,
            "base_name": c_name,
            "day_name": DAYS_ES[dow],
            "start_time": s_time[:5],
            "amount_paid": amount,
            "start_date": r_start,
            "next_booking_date": next_b[0] if next_b else r_start,
            "next_booking_time": next_b[1][:5] if next_b else s_time[:5]
        })

    cursor.close()
    conn.close()
    return result

@app.delete("/api/fixed-clients/{rule_id}")
async def delete_fixed_client(rule_id: int):
    today_str = date.today().isoformat()
    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute("SELECT customer_name FROM fixed_rules WHERE id = %s", (rule_id,))
    row = cursor.fetchone()
    if not row:
        cursor.close()
        conn.close()
        return {"status": "error", "message": "Regla de cliente fijo no encontrada"}

    base_name = row[0]

    # 1. Desactivar la regla para que nunca vuelva a generar reservas futuras
    cursor.execute("UPDATE fixed_rules SET active = FALSE WHERE id = %s", (rule_id,))

    # 2. Eliminar solo las reservas de HOY en adelante (el pasado queda intacto)
    search_pattern = f"{base_name} (Fijo%"
    cursor.execute("""
        DELETE FROM bookings
        WHERE customer_name LIKE %s AND booking_date >= %s
    """, (search_pattern, today_str))

    deleted_count = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    await manager.broadcast("refresh")
    return {"status": "success", "message": f"Cancha fija de {base_name} desactivada. Se liberaron {deleted_count} reservas futuras."}

# 📊 MÓDULO DE ANALÍTICAS
@app.get("/api/analytics")
def get_analytics(
    type: str, 
    year: int = None, 
    month: int = None, 
    start_date: str = None, 
    end_date: str = None
):
    conn = get_db_connection()
    cursor = conn.cursor()
    today = date.today()

    if type == "today":
        target_date = start_date or today.isoformat()
        query = "SELECT id, customer_name, booking_date, start_time, amount_paid FROM bookings WHERE booking_date = %s ORDER BY start_time ASC"
        params = (target_date,)
    elif type == "week":
        start_w = today - timedelta(days=today.weekday())
        end_w = start_w + timedelta(days=6)
        query = "SELECT id, customer_name, booking_date, start_time, amount_paid FROM bookings WHERE booking_date >= %s AND booking_date <= %s ORDER BY booking_date ASC, start_time ASC"
        params = (start_w.isoformat(), end_w.isoformat())
    elif type == "month":
        y = year or today.year
        m = month or today.month
        pattern = f"{y:04d}-{m:02d}-%"
        query = "SELECT id, customer_name, booking_date, start_time, amount_paid FROM bookings WHERE booking_date LIKE %s ORDER BY booking_date ASC, start_time ASC"
        params = (pattern,)
    elif type == "year":
        y = year or today.year
        pattern = f"{y:04d}-%"
        query = "SELECT id, customer_name, booking_date, start_time, amount_paid FROM bookings WHERE booking_date LIKE %s ORDER BY booking_date ASC, start_time ASC"
        params = (pattern,)
    elif type == "range":
        s_date = start_date or today.isoformat()
        e_date = end_date or today.isoformat()
        query = "SELECT id, customer_name, booking_date, start_time, amount_paid FROM bookings WHERE booking_date >= %s AND booking_date <= %s ORDER BY booking_date ASC, start_time ASC"
        params = (s_date, e_date)
    else:
        cursor.close()
        conn.close()
        return {"status": "error", "message": "Tipo de consulta no válido"}

    cursor.execute(query, params)
    rows = cursor.fetchall()
    cursor.close()
    conn.close()

    total_earnings = sum(row[4] for row in rows)
    bookings_count = len(rows)
    
    details = []
    for r in rows:
        details.append({
            "id": r[0],
            "customer_name": r[1],
            "booking_date": r[2],
            "start_time": r[3][:5],
            "amount_paid": r[4]
        })

    return {
        "status": "success",
        "total_earnings": total_earnings,
        "bookings_count": bookings_count,
        "average_per_booking": (total_earnings / bookings_count) if bookings_count > 0 else 0,
        "details": details
    }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)