"""
=============================================================
Books ETL Pipeline with PostgreSQL CDC
=============================================================

Pipeline: Scrape → Convert GBP→EUR → Store with CDC → Report
DAG ID:   books_scrape_pipeline

This DAG:
  1. Scrapes book data from books.toscrape.com (free sandbox)
  2. Converts GBP prices to EUR using a free exchange rate API
  3. Stores/updates data in PostgreSQL with UPSERT + CDC tracking
  4. Generates a summary report of changes
=============================================================
"""

import logging
import re
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------
# Default arguments / Standard-Argumente
# ---------------------------------------------------------
default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
    "email_on_failure": False,
    "email_on_retry": False,
}

# ---------------------------------------------------------
# DAG Definition
# ---------------------------------------------------------
with DAG(
    dag_id="books_scrape_pipeline",
    default_args=default_args,
    description="Scrape books, convert GBP to EUR, and store changes with PostgreSQL CDC",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["portfolio", "airflow", "postgresql", "cdc", "etl"],
    doc_md=__doc__,
) as dag:
    # =====================================================
    # Task 1: Scrape Books / Bücher scrapen
    # =====================================================
    def scrape_books(**context):
        """
        Scrape book titles, prices, ratings, and stock status
        from books.toscrape.com (pages 1-5).

        """
        import requests
        from bs4 import BeautifulSoup

        # Rating text → number mapping
        rating_map = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}

        books = []
        base_url = "https://books.toscrape.com/catalogue/page-{}.html"

        # Scrape pages 1-5 (100 books)
        for page in range(1, 6):
            url = base_url.format(page)
            logger.info(f"Scraping page {page}: {url}")

            try:
                resp = requests.get(url, timeout=30)
                resp.raise_for_status()
            except requests.RequestException as e:
                logger.warning(f"Failed to scrape page {page}: {e}")
                continue

            soup = BeautifulSoup(resp.text, "html.parser")

            for article in soup.select("article.product_pod"):
                try:
                    # Title / Titel
                    title = article.h3.a["title"]

                    # Price in GBP / Preis in GBP
                    price_text = article.select_one(".price_color").text
                    price_match = re.search(r"\d+(?:\.\d+)?", price_text)
                    if price_match is None:
                        raise ValueError(f"Could not parse price: {price_text!r}")
                    price_gbp = float(price_match.group())

                    # Star rating / Sternebewertung
                    rating_class = article.select_one("p.star-rating")["class"]
                    rating_word = [c for c in rating_class if c != "star-rating"][0]
                    rating = rating_map.get(rating_word, 0)

                    # Stock availability / Verfügbarkeit
                    in_stock = "In stock" in article.select_one(".availability").text

                    books.append(
                        {
                            "title": title,
                            "price_gbp": price_gbp,
                            "rating": rating,
                            "in_stock": in_stock,
                        }
                    )
                except (AttributeError, ValueError, IndexError) as e:
                    logger.warning(f"Error parsing book: {e}")
                    continue

        logger.info(f"Scraped {len(books)} books from {5} pages")
        # Push to XCom for the next task
        context["ti"].xcom_push(key="raw_books", value=books)
        return len(books)

    task_scrape = PythonOperator(
        task_id="scrape_books",
        python_callable=scrape_books,
        doc_md="Scrapes books.toscrape.com pages 1-5 for titles, GBP prices, ratings, and stock status.",
    )

    # =====================================================
    # Task 2: Convert GBP → EUR / GBP in EUR umrechnen
    # =====================================================
    def convert_gbp_to_eur(**context):
        """
        Convert GBP prices to EUR.
        Uses open.er-api.com (free, no API key needed).
        Falls back to a fixed rate if API is unavailable.

        """
        import requests

        ti = context["ti"]
        books = ti.xcom_pull(task_ids="scrape_books", key="raw_books")

        if not books:
            raise ValueError("No books data from scraping task!")

        # -----------------------------------------------
        # Get live exchange rate (FREE, no key required)
        # -----------------------------------------------
        rate = None
        try:
            resp = requests.get("https://open.er-api.com/v6/latest/GBP", timeout=15)
            resp.raise_for_status()
            data = resp.json()
            if data.get("result") == "success":
                rate = data["rates"]["EUR"]
                logger.info(f"Live rate GBP -> EUR: {rate}")
        except Exception as e:
            logger.warning(f"Exchange API failed: {e}")

        # Fallback rate
        if rate is None:
            rate = 1.17
            logger.info(f"Using fallback rate: {rate}")

        # -----------------------------------------------
        # Enrich books with EUR prices
        # -----------------------------------------------
        enriched = []
        for book in books:
            book["price_eur"] = round(book["price_gbp"] * rate, 2)
            book["exchange_rate"] = round(rate, 6)
            enriched.append(book)

        # Stats
        total_gbp = sum(b["price_gbp"] for b in enriched)
        total_eur = sum(b["price_eur"] for b in enriched)
        logger.info(f"💱 Converted {len(enriched)} books")
        logger.info(f"   Total GBP: £{total_gbp:.2f} → EUR: €{total_eur:.2f}")
        logger.info(f"   Rate: {rate}")

        ti.xcom_push(key="enriched_books", value=enriched)
        ti.xcom_push(key="exchange_rate", value=rate)
        return len(enriched)

    task_convert = PythonOperator(
        task_id="convert_prices",
        python_callable=convert_gbp_to_eur,
        doc_md="Converts GBP prices to EUR using live exchange rate from open.er-api.com (free, unlimited).",
    )

    # =====================================================
    # Task 3: Store with CDC / Speichern mit CDC
    # =====================================================
    def store_with_cdc(**context):
        """
        UPSERT books into PostgreSQL with CDC tracking.
        - New books → INSERT (cdc_action = 'INSERT')
        - Changed tracked fields → UPDATE (cdc_action = 'UPDATE')
        - The DB trigger automatically logs to books_cdc_log.

        """
        from datetime import datetime as dt

        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from sqlalchemy import text

        ti = context["ti"]
        books = ti.xcom_pull(task_ids="convert_prices", key="enriched_books")

        if not books:
            raise ValueError("No enriched books data!")

        engine = PostgresHook(postgres_conn_id="books_postgres").get_sqlalchemy_engine()

        inserted = 0
        updated = 0
        unchanged = 0

        upsert = text("""
            INSERT INTO books
                (title, price_gbp, price_eur, rate, rating, in_stock, created_at, updated_at, cdc_action)
            VALUES
                (:title, :gbp, :eur, :rate, :rating, :in_stock, :now, :now, 'INSERT')
            ON CONFLICT (title) DO UPDATE SET
                price_gbp = EXCLUDED.price_gbp,
                price_eur = EXCLUDED.price_eur,
                rate = EXCLUDED.rate,
                rating = EXCLUDED.rating,
                in_stock = EXCLUDED.in_stock,
                updated_at = EXCLUDED.updated_at,
                cdc_action = 'UPDATE'
            WHERE books.price_gbp IS DISTINCT FROM EXCLUDED.price_gbp
               OR books.price_eur IS DISTINCT FROM EXCLUDED.price_eur
               OR books.rate IS DISTINCT FROM EXCLUDED.rate
               OR books.rating IS DISTINCT FROM EXCLUDED.rating
               OR books.in_stock IS DISTINCT FROM EXCLUDED.in_stock
            RETURNING (xmax = 0) AS inserted
        """)

        with engine.begin() as conn:
            for book in books:
                result = conn.execute(
                    upsert,
                    {
                        "title": book["title"],
                        "gbp": book["price_gbp"],
                        "eur": book["price_eur"],
                        "rate": book["exchange_rate"],
                        "rating": book["rating"],
                        "in_stock": book["in_stock"],
                        "now": dt.utcnow(),
                    },
                ).fetchone()

                if result is None:
                    unchanged += 1
                elif result.inserted:
                    inserted += 1
                else:
                    updated += 1

        logger.info(f"✅ Store complete: {inserted} inserted, {updated} updated, {unchanged} unchanged")
        # Push stats for report task
        stats = {
            "inserted": inserted,
            "updated": updated,
            "unchanged": unchanged,
            "total": len(books),
        }
        ti.xcom_push(key="store_stats", value=stats)
        return stats

    task_store = PythonOperator(
        task_id="store_with_cdc",
        python_callable=store_with_cdc,
        doc_md="Upserts books into PostgreSQL. The database trigger "
        "automatically logs all changes to the CDC audit table.",
    )

    # =====================================================
    # Task 4: CDC Report
    # =====================================================
    def generate_cdc_report(**context):
        """
        Query the CDC log and print a summary report.
        """
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from sqlalchemy import text

        ti = context["ti"]
        stats = ti.xcom_pull(task_ids="store_with_cdc", key="store_stats")
        rate = ti.xcom_pull(task_ids="convert_prices", key="exchange_rate")

        engine = PostgresHook(postgres_conn_id="books_postgres").get_sqlalchemy_engine()

        with engine.connect() as conn:
            # Total books
            total = conn.execute(text("SELECT COUNT(*) FROM books")).scalar()

            # CDC summary
            cdc_rows = conn.execute(
                text("""
                SELECT action, COUNT(*) as cnt
                FROM books_cdc_log
                GROUP BY action
                ORDER BY action
            """)
            ).fetchall()

            # Recent changes
            recent = conn.execute(
                text("""
                SELECT book_title, action, old_eur, new_eur, old_rating, new_rating, old_in_stock, new_in_stock, changed_at
                FROM books_cdc_log
                ORDER BY changed_at DESC
                LIMIT 10
            """)
            ).fetchall()

            # Price stats
            price_stats = conn.execute(
                text("""
                SELECT
                    ROUND(AVG(price_eur)::numeric, 2) as avg_eur,
                    ROUND(MIN(price_eur)::numeric, 2) as min_eur,
                    ROUND(MAX(price_eur)::numeric, 2) as max_eur
                FROM books
            """)
            ).fetchone()

        # Build report
        report = []
        report.append("=" * 60)
        report.append("CDC PIPELINE REPORT")
        report.append("=" * 60)
        report.append("")
        report.append(f"📅 Run Date: {context['ds']}")
        report.append(f"💱 Exchange Rate (GBP→EUR): {rate}")
        report.append("")
        report.append("--- This Run ---")
        report.append(f"  📥 Inserted:  {stats.get('inserted', 0)}")
        report.append(f"  🔄 Updated:   {stats.get('updated', 0)}")
        report.append(f"  ⏸️  Unchanged: {stats.get('unchanged', 0)}")
        report.append(f"  📊 Total:     {stats.get('total', 0)}")
        report.append("")
        report.append("--- Database Stats ---")
        report.append(f"  📚 Total books in DB: {total}")
        if price_stats:
            report.append(f"  💰 Price range: €{price_stats[1]} - €{price_stats[2]}")
            report.append(f"  📈 Average price: €{price_stats[0]}")
        report.append("")
        report.append("--- CDC Log Summary ---")
        for row in cdc_rows:
            report.append(f"  {row[0]:>8}: {row[1]} events")
        report.append("")
        report.append("--- Last 10 Changes ---")
        for row in recent:
            title = row[0][:40] if row[0] else "?"
            action = row[1]
            old_eur = f"€{row[2]}" if row[2] else "-"
            new_eur = f"€{row[3]}" if row[3] else "-"
            report.append(f"  [{action:>6}] {title:<40} {old_eur} → {new_eur} rating {row[4]} → {row[5]} stock {row[6]} → {row[7]}")
        report.append("")
        report.append("=" * 60)

        report_text = "\n".join(report)
        logger.info(report_text)
        print(report_text)
        return report_text

    task_report = PythonOperator(
        task_id="cdc_report",
        python_callable=generate_cdc_report,
        doc_md="Generates a CDC summary report from the audit log.",
    )

    # =====================================================
    # Task Dependencies
    #
    #   scrape → convert → store → report
    # =====================================================
    task_scrape >> task_convert >> task_store >> task_report
