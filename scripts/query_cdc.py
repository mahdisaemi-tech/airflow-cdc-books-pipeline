#!/usr/bin/env python3
"""
=============================================================
CDC Query Helper / CDC-Abfrage-Hilfsprogramm
=============================================================

Usage / Verwendung:
    python scripts/query_cdc.py              # Show all stats
    python scripts/query_cdc.py --changes    # Show recent changes
    python scripts/query_cdc.py --books      # Show all books
    python scripts/query_cdc.py --summary    # Show CDC summary

Requires: pip install psycopg2-binary
Verbindung: localhost:5432 (when Docker Compose is running)
"""

import argparse
import sys

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor
except ImportError:
    print("❌ Please install psycopg2: pip install psycopg2-binary")
    sys.exit(1)

# Database connection / Datenbankverbindung
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "airflow",
    "user": "airflow",
    "password": "airflow",
}


def get_connection():
    """Get database connection / Datenbankverbindung herstellen"""
    return psycopg2.connect(**DB_CONFIG, cursor_factory=RealDictCursor)


def show_books():
    """Show all books / Alle Bücher anzeigen"""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("""
                SELECT title, price_gbp, price_eur, rating,
                       in_stock, cdc_action, updated_at
                FROM books
                ORDER BY title
            """)
        rows = cur.fetchall()

    print(f"\n📚 Books in Database: {len(rows)}")
    print("-" * 100)
    print(f"{'Title':<45} {'GBP':>8} {'EUR':>8} {'⭐':>4} {'Stock':>6} {'CDC':>8}")
    print("-" * 100)
    for r in rows:
        title = r["title"][:43]
        stock = "✅" if r["in_stock"] else "❌"
        print(
            f"{title:<45} £{r['price_gbp']:>6.2f} €{r['price_eur']:>6.2f} "
            f"{r['rating']:>4} {stock:>6} {r['cdc_action']:>8}"
        )
    print(f"\nTotal: {len(rows)} books")


def show_changes():
    """Show recent CDC changes / Letzte CDC-Änderungen anzeigen"""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("""
                SELECT book_title, action,
                       old_gbp, new_gbp, old_eur, new_eur,
                       old_rate, new_rate, old_rating, new_rating,
                       old_in_stock, new_in_stock, changed_at
                FROM books_cdc_log
                ORDER BY changed_at DESC
                LIMIT 30
            """)
        rows = cur.fetchall()

    print(f"\n🔄 Recent CDC Changes: {len(rows)} (last 30)")
    print("-" * 140)
    print(
        f"{'Title':<35} {'Action':>8} {'Old GBP':>9} {'New GBP':>9} "
        f"{'Old EUR':>9} {'New EUR':>9} {'Rating':>11} {'Stock':>11} {'When'}"
    )
    print("-" * 140)
    for r in rows:
        title = (r["book_title"] or "?")[:33]
        old_g = f"£{r['old_gbp']:.2f}" if r["old_gbp"] else "   -"
        new_g = f"£{r['new_gbp']:.2f}" if r["new_gbp"] else "   -"
        old_e = f"€{r['old_eur']:.2f}" if r["old_eur"] else "   -"
        new_e = f"€{r['new_eur']:.2f}" if r["new_eur"] else "   -"
        rating = f"{r['old_rating']}→{r['new_rating']}" if r["old_rating"] is not None else f"-→{r['new_rating']}"
        stock = f"{r['old_in_stock']}→{r['new_in_stock']}" if r["old_in_stock"] is not None else f"-→{r['new_in_stock']}"
        when = r["changed_at"].strftime("%Y-%m-%d %H:%M")
        print(f"{title:<35} {r['action']:>8} {old_g:>9} {new_g:>9} {old_e:>9} {new_e:>9} {rating:>11} {stock:>11} {when}")


def show_summary():
    """Show CDC summary / CDC-Zusammenfassung"""
    with get_connection() as conn, conn.cursor() as cur:
        # Book count
        cur.execute("SELECT COUNT(*) as cnt FROM books")
        total_books = cur.fetchone()["cnt"]

        # CDC events by action
        cur.execute("""
                SELECT action, COUNT(*) as cnt,
                       MIN(changed_at) as first_at,
                       MAX(changed_at) as last_at
                FROM books_cdc_log
                GROUP BY action ORDER BY action
            """)
        cdc_stats = cur.fetchall()

        # Price stats
        cur.execute("""
                SELECT
                    ROUND(AVG(price_eur)::numeric, 2) as avg_eur,
                    ROUND(MIN(price_eur)::numeric, 2) as min_eur,
                    ROUND(MAX(price_eur)::numeric, 2) as max_eur,
                    ROUND(AVG(price_gbp)::numeric, 2) as avg_gbp
                FROM books
            """)
        prices = cur.fetchone()

        # Total CDC events
        cur.execute("SELECT COUNT(*) as cnt FROM books_cdc_log")
        total_events = cur.fetchone()["cnt"]

    print("\n" + "=" * 60)
    print("📊 CDC SUMMARY / CDC-ZUSAMMENFASSUNG")
    print("=" * 60)
    print(f"\n📚 Total books:      {total_books}")
    print(f"📝 Total CDC events: {total_events}")
    if prices and prices["avg_eur"]:
        print("\n💰 Price Statistics:")
        print(f"   Average: €{prices['avg_eur']}  (£{prices['avg_gbp']})")
        print(f"   Range:   €{prices['min_eur']} – €{prices['max_eur']}")
    print("\n📋 CDC Events by Type:")
    print(f"   {'Action':<10} {'Count':>8}  {'First':>20}  {'Last':>20}")
    print(f"   {'-' * 10} {'-' * 8}  {'-' * 20}  {'-' * 20}")
    for s in cdc_stats:
        first = s["first_at"].strftime("%Y-%m-%d %H:%M")
        last = s["last_at"].strftime("%Y-%m-%d %H:%M")
        print(f"   {s['action']:<10} {s['cnt']:>8}  {first:>20}  {last:>20}")
    print()


def main():
    parser = argparse.ArgumentParser(description="Query CDC data / CDC-Daten abfragen")
    parser.add_argument("--books", action="store_true", help="Show all books / Alle Bücher")
    parser.add_argument("--changes", action="store_true", help="Show recent CDC changes / Letzte Änderungen")
    parser.add_argument("--summary", action="store_true", help="Show CDC summary / CDC-Zusammenfassung")
    args = parser.parse_args()

    try:
        if args.books:
            show_books()
        elif args.changes:
            show_changes()
        elif args.summary:
            show_summary()
        else:
            # Show everything / Alles anzeigen
            show_summary()
            show_books()
            show_changes()
    except psycopg2.OperationalError as e:
        print("\n❌ Cannot connect to database / Keine Datenbankverbindung")
        print("   Is Docker Compose running? / Läuft Docker Compose?")
        print("   → docker compose up -d")
        print(f"\n   Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
