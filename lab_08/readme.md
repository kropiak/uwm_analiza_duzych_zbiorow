# Przetwarzanie dużych zbiorów danych

## Lab 8: PySpark i Nowoczesna Hurtownia Danych (Delta Lakehouse – część 2)

W tej części domykamy architekturę **Data Lakehouse** rozpoczętą w **Lab 7**. Na bazie oczyszczonych tabel z warstwy **Silver** zbudujemy analityczną warstwę **Gold** w układzie wymiarowym, obsłużymy historię zmian wymiarów, zoptymalizujemy fizyczny układ plików Delta i odczytamy gotowe tabele bez udziału maszyny wirtualnej Javy (JVM) za pomocą silnika **DuckDB**.

Zakres dwuczęściowego cyklu:
* **Lab 7 (część 1 – zrealizowane):** Spark SQL, dziennik transakcyjny `_delta_log`, operacje DML (`UPDATE`, `DELETE`, `MERGE INTO`), *Time Travel*, *Schema Evolution* oraz potok **Bronze -> Silver**.
* **Lab 8 (część 2 – bieżące zajęcia):** modelowanie wymiarowe (**Star Schema**), **Slowly Changing Dimensions Type 2 (`SCD2`)** przez `MERGE INTO` wraz ze złączeniami historycznymi (*Point-in-Time Join*), tabele **Gold** (KPI, funkcje oknowe, segmentacja RFM), optymalizacja fizyczna (`OPTIMIZE`, *Liquid Clustering* `CLUSTER BY`, `VACUUM`) oraz lekka warstwa BI z **DuckDB (`delta_scan`)**.

---

## Ciągłość danych między Lab 7 i Lab 8

Notatnik Lab 8 korzysta ze wspólnego katalogu hurtowni `../lakehouse_data/`:
* **Jeśli pracujesz w tym samym środowisku (np. ten sam GitHub Codespace co na Lab 7):** moduł pomocniczy `bootstrap_silver.py` automatycznie wykryje gotowe tabele w `lakehouse_data/silver/` i zarejestruje je w bieżącej sesji `SparkSession` w ułamku sekundy.
* **Jeśli uruchamiasz Lab 8 w świeżym środowisku:** `bootstrap_silver.py` automatycznie wywoła generator danych i w ok. 5 sekund odtworzy całą warstwę `Bronze -> Silver`, dzięki czemu Lab 8 działa również w 100% niezależnie.

---

## Środowisko uruchomieniowe

### Scenariusz 1 (Rekomendowany): GitHub Codespaces (kontynuacja z Lab 7)

1. Otwórz swój istniejący **Codespace** na GitHubie (`<> Code` -> zakładka **`Codespaces`** -> kliknij utworzoną na poprzednich zajęciach instancję) i pobierz najnowsze zmiany z repozytorium:
   ```bash
   git pull
   ```
   *(Konfiguracja kontenera `.devcontainer` nie uległa zmianie, więc Codespace nie wymaga przebudowy).*
2. Otwórz plik **`lab_08/02_delta_warehouse_scd2_duckdb.ipynb`** bezpośrednio w VS Code (kernel Python 3.11) **lub** w klasycznym JupyterLab (`jupyter lab --ip=0.0.0.0 --port=8888 --no-browser`).
3. Po zakończeniu zajęć zatrzymaj Codespace (*Stop Current Codespace*), aby oszczędzać darmowy limit godzinowy konta GitHub Free.

---

### Scenariusz 2: Lokalny kontener Docker (fallback)

Konfiguracja w `lab_08/docker-compose.yml` wykorzystuje ten sam obraz `spark-delta-lab7:4.1.4` co Lab 7 (bez konieczności budowania drugiego obrazu):

```powershell
cd lab_08
docker compose up -d
```

Otwórz **http://localhost:8888** i przejdź do `02_delta_warehouse_scd2_duckdb.ipynb`. Po zakończeniu pracy zatrzymaj kontener poleceniem `docker compose down`.

---

### Scenariusz 3: Lokalne środowisko Pythona (Linux / macOS / Windows z Hadoop winutils)

1. Aktywuj środowisko z Pythonem 3.11, Javą 17/21 oraz pakietami z `lab_07/requirements_delta.txt`.
2. Uruchom `jupyter lab` i otwórz **`lab_08/02_delta_warehouse_scd2_duckdb.ipynb`**.

---

## Powiązanie z projektem zaliczeniowym

Rozwiązania przedstawione w tym laboratorium stanowią bezpośredni wzorzec implementacyjny dla **Etapów 2–4 projektu zaliczeniowego**:
* budowa modelu gwiazdy (*Star Schema*) i obsługa zmian wymiarów (`SCD Type 2`),
* tworzenie zagregowanych tabel raportowych w warstwie **Gold** z użyciem funkcji oknowych,
* optymalizacja odczytu tabel Delta (`OPTIMIZE`, `CLUSTER BY`),
* podłączenie lekkiego dashboardu (np. **Streamlit**) poprzez **DuckDB (`delta_scan`)** bez konieczności utrzymywania działającego klastra Spark i pobierania milionów surowych rekordów do Pandas.

---

## Materiały

* Notatnik główny: **[02_delta_warehouse_scd2_duckdb.ipynb](02_delta_warehouse_scd2_duckdb.ipynb)**
* Skrypt ciągłości warstwy Silver: **[bootstrap_silver.py](bootstrap_silver.py)**
* Panel diagnostyczny Spark Web UI (aktywny przed zamknięciem sesji w Module 5): **http://localhost:4040**
