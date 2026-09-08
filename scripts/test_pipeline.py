#!/usr/bin/env python3
"""
=============================================================
Standalone Pipeline Test / Eigenständiger Pipeline-Test
=============================================================

Run the pipeline logic WITHOUT Airflow to test locally.
Pipeline-Logik OHNE Airflow lokal testen.

Usage / Verwendung:
    python scripts/test_pipeline.py

This script:
  1. Scrapes books.toscrape.com
  2. Converts GBP → EUR
  3. Prints results (no database needed)

Dieses Skript:
  1. Scraped books.toscrape.com
  2. Konvertiert GBP → EUR
  3. Gibt Ergebnisse aus (keine Datenbank nötig)

Requirements: pip install beautifulsoup4 requests
"""

import json
import re
import sys

try:
    import requests
    from bs4 import BeautifulSoup
except ImportError:
    print("❌ Install dependencies: pip install beautifulsoup4 requests")
    sys.exit(1)


def scrape_books(pages=2):
    """Scrape books from books.toscrape.com"""
    rating_map = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}
    books = []
    base_url = "https://books.toscrape.com/catalogue/page-{}.html"

    for page in range(1, pages + 1):
        print(f"📖 Scraping page {page}...")
        resp = requests.get(base_url.format(page), timeout=30)
        soup = BeautifulSoup(resp.text, "html.parser")

        for article in soup.select("article.product_pod"):
            title = article.h3.a["title"]
            price_text = article.select_one(".price_color").text
            price_match = re.search(r"\d+(?:\.\d+)?", price_text)
            if price_match is None:
                raise ValueError(f"Could not parse price: {price_text!r}")
            price = float(price_match.group())
            rating_class = article.select_one("p.star-rating")["class"]
            rating_word = [c for c in rating_class if c != "star-rating"][0]

            books.append(
                {
                    "title": title,
                    "price_gbp": price,
                    "rating": rating_map.get(rating_word, 0),
                }
            )

    return books


def get_exchange_rate():
    """Get live GBP→EUR rate from free API"""
    print("💱 Fetching exchange rate...")
    try:
        resp = requests.get("https://open.er-api.com/v6/latest/GBP", timeout=15)
        data = resp.json()
        if data.get("result") == "success":
            rate = data["rates"]["EUR"]
            print(f"   Live rate: 1 GBP = {rate} EUR")
            return rate
    except Exception as e:
        print(f"   ⚠️ API failed: {e}")

    fallback = 1.17
    print(f"   Using fallback: 1 GBP = {fallback} EUR")
    return fallback


def convert_prices(books, rate):
    """Add EUR prices to books"""
    for book in books:
        book["price_eur"] = round(book["price_gbp"] * rate, 2)
        book["exchange_rate"] = rate
    return books


def print_results(books, rate):
    """Print formatted results table"""
    print("\n" + "=" * 80)
    print("📊 PIPELINE RESULTS / PIPELINE-ERGEBNISSE")
    print("=" * 80)
    print(f"\n💱 Exchange Rate: 1 GBP = {rate} EUR")
    print(f"📚 Total Books: {len(books)}\n")

    print(f"{'#':>3} {'Title':<45} {'GBP':>8} {'EUR':>8} {'⭐':>3}")
    print("-" * 72)

    for i, b in enumerate(books, 1):
        title = b["title"][:43]
        print(f"{i:>3} {title:<45} £{b['price_gbp']:>6.2f} €{b['price_eur']:>6.2f} {b['rating']:>3}")

    # Summary stats / Zusammenfassungsstatistiken
    total_gbp = sum(b["price_gbp"] for b in books)
    total_eur = sum(b["price_eur"] for b in books)
    avg_gbp = total_gbp / len(books) if books else 0
    avg_eur = total_eur / len(books) if books else 0

    print("-" * 72)
    print(f"{'':>3} {'TOTAL':<45} £{total_gbp:>6.2f} €{total_eur:>6.2f}")
    print(f"{'':>3} {'AVERAGE':<45} £{avg_gbp:>6.2f} €{avg_eur:>6.2f}")
    print()

    # Rating distribution / Bewertungsverteilung
    print("⭐ Rating Distribution / Bewertungsverteilung:")
    for stars in range(5, 0, -1):
        count = sum(1 for b in books if b["rating"] == stars)
        bar = "█" * count
        print(f"   {stars}⭐: {bar} ({count})")
    print()


def main():
    print("\n🚀 Starting Standalone Pipeline Test")
    print("🚀 Starte eigenständigen Pipeline-Test\n")

    # Step 1: Scrape / Schritt 1: Scrapen
    books = scrape_books(pages=2)
    print(f"✅ Scraped {len(books)} books\n")

    # Step 2: Convert / Schritt 2: Konvertieren
    rate = get_exchange_rate()
    books = convert_prices(books, rate)
    print(f"✅ Converted {len(books)} prices\n")

    # Step 3: Display / Schritt 3: Anzeigen
    print_results(books, rate)

    # Optional: save to JSON / Optional: als JSON speichern
    output_file = "pipeline_test_output.json"
    with open(output_file, "w") as f:
        json.dump(books, f, indent=2)
    print(f"💾 Results saved to {output_file}")
    print(f"💾 Ergebnisse gespeichert in {output_file}\n")


if __name__ == "__main__":
    main()
