# Przetwarzanie dużych zbiorów danych

## Lab 9: Przetwarzanie strumieniowe (Apache Kafka + PySpark Structured Streaming -> Delta Lake)

W tym laboratorium przechodzimy z przetwarzania wsadowego (*batch*, Lab 6–8) do **przetwarzania strumieniowego w czasie rzeczywistym (*stream processing*)**. Zbudujemy kompletny lokalny potok **Real-Time Lakehouse**:

* **Apache Kafka 3.9 (tryb KRaft)** — rozproszony dziennik zdarzeń bez ZooKeepera,
* **Kafka UI** — panel webowy do podglądu tematów, partycji, offsetów i wiadomości na żywo,
* **Symulator strumienia (`order-producer`)** — ciągle działający generator zamówień *Mini-E-Commerce* z celowymi anomaliami i zdarzeniami opóźnionymi,
* **PySpark 4.1.4 Structured Streaming + Delta Lake 4.4.1** — parsowanie JSON, okna czasowe, *watermarking*, *checkpointing* oraz zapis do tabel Delta i z powrotem do Kafki,
* **DuckDB (`delta_scan`)** — lekki podgląd rosnących tabel Delta bez udziału JVM.

---

## Uruchomienie środowiska (lokalny Docker Desktop)

1. Upewnij się, że uruchomiony jest **Docker Desktop**.
2. W terminalu przejdź do katalogu `lab_09` i uruchom cały stos (przy pierwszym uruchomieniu zbuduje się obraz Sparka z zapisanym w cache konektorem **Delta + Kafka**, co zajmie kilka minut; kolejne starty trwają kilka sekund):

```powershell
cd lab_09
docker compose up -d --build
```

3. Sprawdź, czy wszystkie 4 kontenery działają poprawnie:

```powershell
docker compose ps
```

---

## Dostępne interfejsy webowe

| Usługa | Adres | Przeznaczenie |
| :--- | :--- | :--- |
| **JupyterLab** | http://localhost:8888 | Notatnik główny `01_kafka_structured_streaming.ipynb` |
| **Kafka UI** | http://localhost:8080 | Podgląd na żywo tematów (`orders_stream`, `orders_alerts`), partycji i offsetów |
| **Spark Web UI** | http://localhost:4040 | Zakładka **Structured Streaming** (aktywna po uruchomieniu `SparkSession`) |

---

## Sterowanie symulatorem strumienia (`order-producer`)

Symulator startuje automatycznie wraz z `docker compose up -d` i wysyła domyślnie **2 zdarzenia/s** na temat `orders_stream` (ok. 8% anomalii, ok. 10% zdarzeń spóźnionych).

* **Podgląd logów na żywo (widzisz każde wysyłane zdarzenie i anomalie):**
  ```powershell
  docker compose logs -f order-producer
  ```
* **Zatrzymanie / wznowienie strumienia (np. do testu checkpointów):**
  ```powershell
  docker compose stop order-producer
  docker compose start order-producer
  ```
* **Uruchomienie własnego, szybszego strumienia ręcznie (np. w terminalu JupyterLab):**
  ```bash
  python stream_producer.py --rate 5 --anomaly-rate 0.15 --late-rate 0.15
  ```

---

## Zakończenie pracy i sprzątanie

Po zakończeniu laboratorium zatrzymaj i usuń kontenery (wraz z tymczasowymi wolumenami Kafki):

```powershell
docker compose down -v
```

---

## Materiały

* Notatnik główny: **[01_kafka_structured_streaming.ipynb](01_kafka_structured_streaming.ipynb)**
* Ciągły symulator strumienia: **[stream_producer.py](stream_producer.py)**
* Konfiguracja klastra: **[docker-compose.yml](docker-compose.yml)**
