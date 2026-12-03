# Sentinel-FinFlow — Real-Time FinTech Fraud Detection & Data Platform

[![Sentinel FinFlow CI](https://github.com/HelenAktas7/sentinel-finflow/actions/workflows/ci.yml/badge.svg)](https://github.com/HelenAktas7/sentinel-finflow/actions/workflows/ci.yml)

Gerçek zamanlı finansal işlemleri Kafka üzerinden alıp PySpark Structured Streaming ile anlık dolandırıcılık (fraud) analizi yapan, ham ve alarm verilerini MinIO (S3 uyumlu Data Lake) üzerinde Parquet olarak saklayan, Apache Airflow ile saatlik olarak Google BigQuery'ye artımlı yükleyen ve dbt ile dönüştürüp test eden uçtan uca veri mühendisliği platformu.

---

## Mimari Akış

```mermaid
flowchart LR
    P["Python Producer<br/>(Faker)"] -->|"transactions.raw"| K["Apache Kafka<br/>(KRaft)"]
    K --> S["PySpark Structured Streaming"]
    S -->|"Hot Path: Alarmlar"| KA["Kafka: fraud.alerts"]
    S -->|"Cold Path: Tüm İşlemler (Parquet)"| M1["MinIO: financial-lake/transactions"]
    KA -->|"Arşiv (Parquet)"| M2["MinIO: financial-lake/fraud_alerts"]

    subgraph Orchestration ["Apache Airflow (@hourly DAG)"]
        direction LR
        I["minio_to_bigquery.py<br/>(Incremental + Idempotent)"] --> D["dbt build<br/>(BigQuery Views + Tests)"]
    end

    M1 --> I
    M2 --> I
    I -->|"transactions_lake_raw<br/>fraud_alerts_raw"| BQ["Google BigQuery"]
    D -->|"stg_* → clean_transactions / suspicious_transactions"| BQ
```

---

## Gerçek Zamanlı Fraud Kuralları (`fraud_detector.py`)

| Kural | Koşul | Üretilen `fraud_reason` |
|---|---|---|
| Yüksek Tutar | `amount >= 50000.0` | `HIGH_AMOUNT_SPIKE` |
| Yabancı Ülke | `location_country != "TR"` | `FOREIGN_COUNTRY` |
| Hız Saldırısı (Sliding Window) | Kart başına 10 sn içinde > 3 işlem | `VELOCITY_LIMIT_EXCEEDED` |
| İmkansız Seyahat (Sliding Window) | Kart başına 5 dk içinde > 1 farklı şehir | `IMPOSSIBLE_TRAVEL` |

---

## Başka Bir Ortamda Sıfırdan Kurulum

### 1. Ön Gereksinimler
- **Docker** ve **Docker Compose v2**
- **Python 3.12+**
- **Google Cloud SDK (`gcloud`)** ve bir GCP projesi (BigQuery API açık, `sentinel_finflow` dataset'i oluşturulmuş)
- Host makinede hazır kimlik/profil dosyaları:
  - GCP Application Default Credentials (`gcloud auth application-default login` ile oluşturulur)
  - dbt BigQuery profili (`~/.dbt/profiles.yml` içinde `sentinel_finflow_dbt` profili)

> **Not:** `docker-compose.yml` varsayılan olarak Windows ortam değişkenlerini (`%APPDATA%\gcloud` ve `%USERPROFILE%\.dbt`) bağlar. Linux/macOS üzerinde çalıştırıyorsanız bu iki bind mount kaynağını `$HOME/.config/gcloud` ve `$HOME/.dbt` olarak güncelleyin.

### 2. Repoyu Klonla ve Ortam Değişkenlerini Ayarla

```bash
git clone https://github.com/HelenAktas7/sentinel-finflow.git
cd sentinel-finflow
cp .env.example .env
```

`.env` dosyasını açıp yerel MinIO kullanıcı adı ve şifreni belirle:

```env
MINIO_ACCESS_KEY=sentinel
MINIO_SECRET_KEY=sentinel123
```

### 3. Python Sanal Ortamını Kur

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
```

### 4. Docker Servislerini Başlat ve MinIO Bucket'ını Oluştur

```bash
docker compose up -d --build
```

MinIO ayağa kalktıktan sonra `financial-lake` bucket'ını bir kez oluştur (`.env` içindeki kullanıcı/şifre ile):

```bash
docker compose exec minio mc alias set local http://localhost:9000 sentinel sentinel123
docker compose exec minio mc mb --ignore-existing local/financial-lake
```

### 5. Streaming Akışını Başlat

1. **Terminal 1 (Spark Fraud Detector):**
   ```powershell
   .\src\streaming\run_spark_stream.ps1
   ```
2. **Terminal 2 (Transaction Producer):**
   ```powershell
   .\.venv\Scripts\Activate.ps1
   python src\producer\transaction_producer.py
   ```

### 6. Arayüzler (Web UI)

| Servis | Adres |
|---|---|
| Kafka UI | http://localhost:8085 |
| Spark Master UI | http://localhost:8080 |
| Spark Worker UI | http://localhost:8081 |
| MinIO Console | http://localhost:9001 |
| Apache Airflow UI | http://localhost:8082 |

> Airflow içindeki `sentinel_minio_bigquery_dbt` DAG'ı her saat başı otomatik çalışır; istersen Airflow UI üzerinden manuel olarak da tetikleyebilirsin.

---

## Test, Linter ve CI/CD

Yerelde kod kalitesini ve testleri çalıştırmak için:

```bash
ruff check src tests airflow/dags
python -m pytest -v
```

`main` branch'ine yapılan her `push` ve `pull_request` işleminde GitHub Actions (`.github/workflows/ci.yml`) otomatik olarak:
1. `ruff` linter ve `pytest` suite'ini (MinIO/BigQuery mock ingestion testleri + Airflow DAG & dbt `ref()` lineage testleri) çalıştırır.
2. `docker compose config` doğrulaması yapar ve `./airflow/Dockerfile` imajını sıfırdan build ederek Airflow SDK ve `dbt-bigquery` bağımlılıklarını kontrol eder.
