-- =============================================================
-- Database Schema: Books + CDC (Change Data Capture)
-- Datenbankschema: Bücher + CDC (Änderungsdatenerfassung)
--
-- This script runs automatically on first PostgreSQL start.
-- Dieses Skript wird beim ersten PostgreSQL-Start automatisch ausgeführt.
-- =============================================================

-- -------------------------------------------------------
-- 1. Main books table with CDC metadata columns
--    Haupt-Büchertabelle mit CDC-Metadaten-Spalten
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS books (
    id          SERIAL PRIMARY KEY,
    title       VARCHAR(500) UNIQUE NOT NULL,
    price_gbp   DECIMAL(10, 2) NOT NULL,
    price_eur   DECIMAL(10, 2) NOT NULL,
    rate        DECIMAL(10, 6) NOT NULL,
    rating      INTEGER DEFAULT 0,           -- star rating 1-5 / Sternebewertung
    in_stock    BOOLEAN DEFAULT TRUE,
    created_at  TIMESTAMP DEFAULT NOW(),
    updated_at  TIMESTAMP DEFAULT NOW(),
    cdc_action  VARCHAR(10) DEFAULT 'INSERT'  -- INSERT / UPDATE / DELETE
);

-- Index for faster lookups / Index für schnellere Abfragen
CREATE INDEX IF NOT EXISTS idx_books_title ON books (title);
CREATE INDEX IF NOT EXISTS idx_books_cdc_action ON books (cdc_action);
CREATE INDEX IF NOT EXISTS idx_books_updated_at ON books (updated_at);

-- -------------------------------------------------------
-- 2. CDC History / Audit Log Table
--    CDC-Verlaufs- / Audit-Protokolltabelle
--
--    Tracks every change: what changed, old vs new value.
--    Verfolgt jede Änderung: was sich geändert hat.
-- -------------------------------------------------------
CREATE TABLE IF NOT EXISTS books_cdc_log (
    log_id       SERIAL PRIMARY KEY,
    book_id      INTEGER REFERENCES books(id) ON DELETE SET NULL,
    book_title   VARCHAR(500),
    action       VARCHAR(10) NOT NULL,  -- INSERT, UPDATE, DELETE
    old_gbp      DECIMAL(10, 2),
    new_gbp      DECIMAL(10, 2),
    old_eur      DECIMAL(10, 2),
    new_eur      DECIMAL(10, 2),
    old_rate     DECIMAL(10, 6),
    new_rate     DECIMAL(10, 6),
    old_rating   INTEGER,
    new_rating   INTEGER,
    old_in_stock BOOLEAN,
    new_in_stock BOOLEAN,
    changed_at   TIMESTAMP DEFAULT NOW(),
    changed_by   VARCHAR(100) DEFAULT 'airflow_pipeline'
);

CREATE INDEX IF NOT EXISTS idx_cdc_log_action ON books_cdc_log (action);
CREATE INDEX IF NOT EXISTS idx_cdc_log_changed_at ON books_cdc_log (changed_at);

-- -------------------------------------------------------
-- 3. Trigger Function: Automatically log changes to CDC
--    Trigger-Funktion: Änderungen automatisch ins CDC loggen
-- -------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_books_cdc_trigger()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO books_cdc_log
            (book_id, book_title, action, new_gbp, new_eur, new_rate, new_rating, new_in_stock)
        VALUES
            (NEW.id, NEW.title, 'INSERT', NEW.price_gbp, NEW.price_eur, NEW.rate, NEW.rating, NEW.in_stock);
        RETURN NEW;

    ELSIF TG_OP = 'UPDATE' THEN
        -- Log tracked field changes / Änderungen an getrackten Feldern loggen
        IF OLD.price_gbp IS DISTINCT FROM NEW.price_gbp
           OR OLD.price_eur IS DISTINCT FROM NEW.price_eur
           OR OLD.rate IS DISTINCT FROM NEW.rate
           OR OLD.rating IS DISTINCT FROM NEW.rating
           OR OLD.in_stock IS DISTINCT FROM NEW.in_stock THEN
            INSERT INTO books_cdc_log
                (book_id, book_title, action,
                 old_gbp, new_gbp, old_eur, new_eur, old_rate, new_rate,
                 old_rating, new_rating, old_in_stock, new_in_stock)
            VALUES
                (NEW.id, NEW.title, 'UPDATE',
                 OLD.price_gbp, NEW.price_gbp,
                 OLD.price_eur, NEW.price_eur,
                 OLD.rate, NEW.rate,
                 OLD.rating, NEW.rating,
                 OLD.in_stock, NEW.in_stock);
        END IF;
        RETURN NEW;

    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO books_cdc_log
            (book_id, book_title, action, old_gbp, old_eur, old_rate, old_rating, old_in_stock)
        VALUES
            (OLD.id, OLD.title, 'DELETE', OLD.price_gbp, OLD.price_eur, OLD.rate, OLD.rating, OLD.in_stock);
        RETURN OLD;
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- -------------------------------------------------------
-- 4. Attach trigger to books table
--    Trigger an Büchertabelle anhängen
-- -------------------------------------------------------
DROP TRIGGER IF EXISTS trg_books_cdc ON books;
CREATE TRIGGER trg_books_cdc
    AFTER INSERT OR UPDATE OR DELETE ON books
    FOR EACH ROW
    EXECUTE FUNCTION fn_books_cdc_trigger();

-- -------------------------------------------------------
-- 5. Helper views for analysis / Hilfsviews für Analyse
-- -------------------------------------------------------

-- View: Latest CDC changes / Letzte CDC-Änderungen
CREATE OR REPLACE VIEW v_recent_changes AS
SELECT
    log_id,
    book_title,
    action,
    old_eur,
    new_eur,
    old_rating,
    new_rating,
    old_in_stock,
    new_in_stock,
    CASE
        WHEN old_eur IS NOT NULL AND new_eur IS NOT NULL
        THEN ROUND(((new_eur - old_eur) / old_eur * 100)::numeric, 2)
        ELSE NULL
    END AS price_change_pct,
    changed_at
FROM books_cdc_log
ORDER BY changed_at DESC
LIMIT 50;

-- View: Price change summary / Preisänderungs-Zusammenfassung
CREATE OR REPLACE VIEW v_cdc_summary AS
SELECT
    action,
    COUNT(*) AS total_events,
    MIN(changed_at) AS first_event,
    MAX(changed_at) AS last_event
FROM books_cdc_log
GROUP BY action
ORDER BY action;

-- View: Books with price history count / Bücher mit Preisverlauf
CREATE OR REPLACE VIEW v_books_with_history AS
SELECT
    b.id,
    b.title,
    b.price_gbp,
    b.price_eur,
    b.rating,
    b.cdc_action AS current_status,
    b.updated_at,
    COUNT(c.log_id) AS total_changes
FROM books b
LEFT JOIN books_cdc_log c ON b.id = c.book_id
GROUP BY b.id, b.title, b.price_gbp, b.price_eur, b.rating, b.cdc_action, b.updated_at
ORDER BY total_changes DESC;

-- -------------------------------------------------------
-- Done! / Fertig!
-- -------------------------------------------------------
DO $$
BEGIN
    RAISE NOTICE '✅ Database schema initialized with CDC support';
    RAISE NOTICE '✅ Datenbankschema mit CDC-Unterstützung initialisiert';
END $$;
