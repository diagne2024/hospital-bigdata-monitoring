import threading
import time
import psycopg2
import psycopg2.extras
import os

from flask_socketio import SocketIO
from flask import Flask, render_template, request, redirect, url_for


# ─────────────────────────────────────────────────────
# CONFIGURATION POSTGRESQL
# ─────────────────────────────────────────────────────

PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "hospital_db")
PG_USER = os.environ.get("POSTGRES_USER", "hospital_user")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "hospital_pass")


# ─────────────────────────────────────────────────────
# INITIALISATION FLASK
# ─────────────────────────────────────────────────────

app = Flask(__name__)

socketio = SocketIO(app)


# ─────────────────────────────────────────────────────
# CONNEXION POSTGRESQL
# ─────────────────────────────────────────────────────

def get_db_connection():

    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD
    )


# ─────────────────────────────────────────────────────
# WEBSOCKET TEMPS RÉEL
# ─────────────────────────────────────────────────────

def send_live_data():

    while True:

        try:

            conn = get_db_connection()

            cur = conn.cursor(
                cursor_factory=psycopg2.extras.RealDictCursor
            )

            # ── Données services ───────────────────

            cur.execute("""

                SELECT
                    service,
                    COUNT(*) AS total
                FROM patient_events
                GROUP BY service
                ORDER BY total DESC

            """)

            services_data = cur.fetchall()

            # ── Alertes temps réel ─────────────────

            cur.execute("""

                SELECT
                    service,
                    current_count,
                    ratio
                FROM spike_alerts
                ORDER BY created_at DESC
                LIMIT 1

            """)

            alert_data = cur.fetchone()

            # ── Envoi WebSocket ────────────────────

            socketio.emit("hospital_data", {

                "services": services_data,

                "alert": alert_data

            })

            conn.close()

        except Exception as e:

            print("Erreur WebSocket :", e)

        time.sleep(5)


# ─────────────────────────────────────────────────────
# PAGE LOGIN
# ─────────────────────────────────────────────────────

@app.route("/login", methods=["GET", "POST"])
def login():

    if request.method == "POST":

        username = request.form["username"]
        password = request.form["password"]

        if username == "admin" and password == "admin123":

            return redirect(url_for("dashboard"))

    return render_template("login.html")


# ─────────────────────────────────────────────────────
# PAGE HOME
# ─────────────────────────────────────────────────────

@app.route("/")
def home():

    return redirect(url_for("login"))


# ─────────────────────────────────────────────────────
# DASHBOARD PRINCIPAL
# ─────────────────────────────────────────────────────

@app.route("/dashboard")
def dashboard():

    conn = get_db_connection()

    cur = conn.cursor(
        cursor_factory=psycopg2.extras.RealDictCursor
    )

    # ── Total patients ───────────────────────────

    cur.execute("""

        SELECT COUNT(*) AS total_patients
        FROM patient_events

    """)

    total_patients = cur.fetchone()["total_patients"]

    # ── Patients critiques ──────────────────────

    cur.execute("""

        SELECT COUNT(*) AS critiques
        FROM patient_events
        WHERE severity >= 4

    """)

    critical_patients = cur.fetchone()["critiques"]

    # ── Patients en attente ─────────────────────

    cur.execute("""

        SELECT COUNT(*) AS waiting
        FROM patient_events
        WHERE status = 'waiting'

    """)

    waiting_patients = cur.fetchone()["waiting"]

    # ── Patients en traitement ──────────────────

    cur.execute("""

        SELECT COUNT(*) AS treatment
        FROM patient_events
        WHERE status = 'in_treatment'

    """)

    treatment_patients = cur.fetchone()["treatment"]

    # ── Agrégats par service ────────────────────

    cur.execute("""

        SELECT
            service,
            COUNT(*) AS total
        FROM patient_events
        GROUP BY service
        ORDER BY total DESC

    """)

    services_data = cur.fetchall()

    # ── Construction stats ──────────────────────

    stats = {

        "patients": total_patients,

        "critiques": critical_patients,

        "waiting": waiting_patients,

        "treatment": treatment_patients,

        "medecins": 25,

        "lits": 12
    }

    # ── Construction services ───────────────────

    services = []

    for row in services_data:

        services.append({

            "nom": row["service"],

            "valeur": row["total"]

        })

    conn.close()

    return render_template(
        "dashboard.html",
        stats=stats,
        services=services
    )


# ─────────────────────────────────────────────────────
# PAGE PATIENTS
# ─────────────────────────────────────────────────────

@app.route("/patients")
def patients():

    conn = get_db_connection()

    cur = conn.cursor(
        cursor_factory=psycopg2.extras.RealDictCursor
    )

    cur.execute("""

        SELECT
            patient_id,
            service,
            severity,
            age,
            wait_time_min,
            status,
            timestamp
        FROM patient_events
        ORDER BY timestamp DESC
        LIMIT 50

    """)

    patients_data = cur.fetchall()

    conn.close()

    return render_template(
        "patients.html",
        patients=patients_data
    )


# ─────────────────────────────────────────────────────
# PAGE ALERTES
# ─────────────────────────────────────────────────────

@app.route("/alertes")
def alertes():

    try:

        conn = get_db_connection()

        cur = conn.cursor(
            cursor_factory=psycopg2.extras.RealDictCursor
        )

        cur.execute("""

            SELECT
                service,
                current_count,
                baseline_avg,
                ratio,
                window_start,
                window_end
            FROM spike_alerts
            ORDER BY window_start DESC
            LIMIT 50

        """)

        alerts_data = cur.fetchall()

        conn.close()

    except Exception as e:

        print("Erreur alertes :", e)

        alerts_data = []

    return render_template(
        "alertes.html",
        alerts=alerts_data
    )

# ─────────────────────────────────────────────────────
# PAGE STATISTIQUES
# ─────────────────────────────────────────────────────

@app.route("/stats")
def stats():

    conn = get_db_connection()

    cur = conn.cursor(
        cursor_factory=psycopg2.extras.RealDictCursor
    )

    # ── Temps attente moyen ───────────────────

    cur.execute("""

        SELECT ROUND(AVG(wait_time_min), 2) AS avg_wait
        FROM patient_events

    """)

    avg_wait = cur.fetchone()["avg_wait"]

    # ── Gravité moyenne ───────────────────────

    cur.execute("""

        SELECT ROUND(AVG(severity), 2) AS avg_severity
        FROM patient_events

    """)

    avg_severity = cur.fetchone()["avg_severity"]

    # ── Top services ──────────────────────────

    cur.execute("""

        SELECT
            service,
            COUNT(*) AS total
        FROM patient_events
        GROUP BY service
        ORDER BY total DESC
        LIMIT 5

    """)

    top_services = cur.fetchall()

    conn.close()

    return render_template(
        "stats.html",
        avg_wait=avg_wait,
        avg_severity=avg_severity,
        top_services=top_services
    )

# ─────────────────────────────────────────────────────
# PAGE SETTINGS
# ─────────────────────────────────────────────────────

@app.route("/settings")
def settings():

    return render_template("settings.html")

# ─────────────────────────────────────────────────────
# PAGE MINIO
# ─────────────────────────────────────────────────────

@app.route("/minio")
def minio():

    files = [

        {
            "nom": "events_2026_05_08.parquet",
            "taille": "12 MB",
            "type": "Parquet"
        },

        {
            "nom": "patients_archive.parquet",
            "taille": "8 MB",
            "type": "Parquet"
        },

        {
            "nom": "aggregates_2026.parquet",
            "taille": "5 MB",
            "type": "Parquet"
        }

    ]

    return render_template(
        "minio.html",
        files=files
    )
# ─────────────────────────────────────────────────────
# THREAD WEBSOCKET
# ─────────────────────────────────────────────────────

thread = threading.Thread(target=send_live_data)

thread.daemon = True

thread.start()


# ─────────────────────────────────────────────────────
# LANCEMENT APPLICATION
# ─────────────────────────────────────────────────────

if __name__ == "__main__":

    socketio.run(
        app,
        host="0.0.0.0",
        port=5000
    )