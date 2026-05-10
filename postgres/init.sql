-- ============================================================
-- Initialisation de la base de données hospital_db
-- ============================================================

-- Table des événements patients bruts
CREATE TABLE IF NOT EXISTS patient_events (
    id              BIGSERIAL PRIMARY KEY,
    patient_id      VARCHAR(36)     NOT NULL,
    timestamp       TIMESTAMPTZ     NOT NULL,
    service         VARCHAR(50)     NOT NULL,
    severity        INTEGER         NOT NULL CHECK (severity BETWEEN 1 AND 5),
    age             INTEGER         NOT NULL CHECK (age BETWEEN 0 AND 120),
    wait_time_min   INTEGER,
    status          VARCHAR(20)     NOT NULL DEFAULT 'waiting',
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Index pour les requêtes fréquentes
CREATE INDEX IF NOT EXISTS idx_patient_events_timestamp
    ON patient_events (timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_patient_events_service
    ON patient_events (service);

CREATE INDEX IF NOT EXISTS idx_patient_events_status
    ON patient_events (status);

-- Table des agrégats par fenêtre temporelle (produits par Spark)
CREATE TABLE IF NOT EXISTS window_aggregates (
    id              BIGSERIAL PRIMARY KEY,
    window_start    TIMESTAMPTZ     NOT NULL,
    window_end      TIMESTAMPTZ     NOT NULL,
    service         VARCHAR(50)     NOT NULL,
    patient_count   INTEGER         NOT NULL DEFAULT 0,
    avg_severity    NUMERIC(4,2),
    avg_wait_time   NUMERIC(8,2),
    computed_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE (window_start, service)
);

CREATE INDEX IF NOT EXISTS idx_window_aggregates_window_start
    ON window_aggregates (window_start DESC);

-- Table des alertes de pics
CREATE TABLE IF NOT EXISTS spike_alerts (
    id              BIGSERIAL PRIMARY KEY,
    detected_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    service         VARCHAR(50)     NOT NULL,
    window_start    TIMESTAMPTZ     NOT NULL,
    window_end      TIMESTAMPTZ     NOT NULL,
    current_count   INTEGER         NOT NULL,
    baseline_avg    NUMERIC(8,2)    NOT NULL,
    ratio           NUMERIC(8,4)    NOT NULL,
    is_resolved     BOOLEAN         NOT NULL DEFAULT FALSE,
    resolved_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_spike_alerts_detected_at
    ON spike_alerts (detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_spike_alerts_is_resolved
    ON spike_alerts (is_resolved);

-- Vue pratique pour le dashboard : patients actifs
CREATE OR REPLACE VIEW active_patients AS
SELECT
    patient_id,
    timestamp       AS arrival_time,
    service,
    severity,
    age,
    wait_time_min,
    status,
    EXTRACT(EPOCH FROM (NOW() - timestamp)) / 60 AS minutes_waiting
FROM patient_events
WHERE timestamp >= NOW() - INTERVAL '2 hours'
  AND status IN ('waiting', 'in_treatment')
ORDER BY timestamp DESC;

-- Vue : agrégats des 30 dernières minutes
CREATE OR REPLACE VIEW recent_aggregates AS
SELECT
    wa.window_start,
    wa.window_end,
    wa.service,
    wa.patient_count,
    wa.avg_severity,
    wa.avg_wait_time,
    EXISTS (
        SELECT 1 FROM spike_alerts sa
        WHERE sa.window_start = wa.window_start
          AND sa.service = wa.service
          AND NOT sa.is_resolved
    ) AS has_active_spike
FROM window_aggregates wa
WHERE wa.window_start >= NOW() - INTERVAL '30 minutes'
ORDER BY wa.window_start DESC, wa.service;

-- Données de test initiales (optionnel, pour vérifier l'interface)
INSERT INTO patient_events (patient_id, timestamp, service, severity, age, wait_time_min, status)
VALUES
    (gen_random_uuid(), NOW() - INTERVAL '5 minutes',  'Cardiologie',   3, 65, 12, 'waiting'),
    (gen_random_uuid(), NOW() - INTERVAL '8 minutes',  'Traumatologie', 5, 34, 3,  'in_treatment'),
    (gen_random_uuid(), NOW() - INTERVAL '12 minutes', 'Pédiatrie',     2, 7,  20, 'waiting'),
    (gen_random_uuid(), NOW() - INTERVAL '15 minutes', 'Neurologie',    4, 72, 8,  'in_treatment'),
    (gen_random_uuid(), NOW() - INTERVAL '20 minutes', 'Cardiologie',   1, 55, 30, 'waiting')
ON CONFLICT DO NOTHING;
