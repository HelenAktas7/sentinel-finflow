import hashlib
import json
import os
import tempfile
from pathlib import Path

import pyarrow.dataset as ds
import pyarrow.parquet as pq
from google.api_core.exceptions import Conflict
from google.cloud import bigquery
from minio import Minio

PROJECT_ID = "sentinel-finflow"
DATASET_ID = "sentinel_finflow"
BUCKET_NAME = "financial-lake"

PREFIXES_AND_TABLES = {
    "transactions/": "transactions_lake_raw",
    "fraud_alerts/": "fraud_alerts_raw",
}

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = Path(
    os.environ.get(
        "MINIO_BQ_MANIFEST_PATH",
        PROJECT_ROOT / "state" / "minio_bigquery" / ".minio_bigquery_manifest.json",
    )
)


def read_manifest():
    if not MANIFEST_PATH.exists():
        return {
            "bootstrapped": False,
            "loaded_objects": {},
        }

    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def save_manifest(manifest):
    temp_path = MANIFEST_PATH.with_suffix(".tmp")
    temp_path.write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )
    temp_path.replace(MANIFEST_PATH)


def list_parquet_objects(minio_client, prefix):
    return sorted(
        obj.object_name
        for obj in minio_client.list_objects(
            BUCKET_NAME,
            prefix=prefix,
            recursive=True,
        )
        if obj.object_name.lower().endswith(".parquet")
    )


def load_prefix(
    minio_client,
    bq_client,
    manifest,
    prefix,
    table_name,
    location,
    bootstrap,
):
    all_objects = list_parquet_objects(minio_client, prefix)

    if bootstrap:
        objects_to_load = all_objects
        write_disposition = bigquery.WriteDisposition.WRITE_TRUNCATE
    else:
        previously_loaded = set(
            manifest["loaded_objects"].get(prefix, [])
        )
        objects_to_load = [
            name for name in all_objects
            if name not in previously_loaded
        ]
        write_disposition = bigquery.WriteDisposition.WRITE_APPEND

    if not objects_to_load:
        print(f"{prefix}: yeni Parquet dosyası yok.")
        return

    with tempfile.TemporaryDirectory(prefix="sentinel_batch_") as temp_dir:
        work_dir = Path(temp_dir)
        download_dir = work_dir / "downloaded"
        download_dir.mkdir()

        local_files = []

        for index, object_name in enumerate(objects_to_load):
            local_path = download_dir / f"{index:06d}.parquet"
            minio_client.fget_object(
                BUCKET_NAME,
                object_name,
                str(local_path),
            )
            local_files.append(str(local_path))

        parquet_dataset = ds.dataset(local_files, format="parquet")
        table = parquet_dataset.to_table()

        combined_file = work_dir / "combined.parquet"
        pq.write_table(table, combined_file, compression="snappy")

        destination = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=write_disposition,
            autodetect=True,
        )

        batch_identity = table_name + "\n" + "\n".join(objects_to_load)
        batch_hash = hashlib.sha256(
            batch_identity.encode("utf-8")
        ).hexdigest()[:40]
        job_id = f"minio_{batch_hash}"

        try:
            with combined_file.open("rb") as file_obj:
                job = bq_client.load_table_from_file(
                    file_obj,
                    destination,
                    job_config=job_config,
                    job_id=job_id,
                    location=location,
                )
        except Conflict:
            job = bq_client.get_job(job_id, location=location)

        job.result()

    loaded = set(manifest["loaded_objects"].get(prefix, []))
    loaded.update(objects_to_load)
    manifest["loaded_objects"][prefix] = sorted(loaded)
    save_manifest(manifest)

    print(
        f"{destination}: {table.num_rows} satır yüklendi "
        f"({len(objects_to_load)} yeni dosya)."
    )


def main():
    access_key = os.environ.get("MINIO_ACCESS_KEY")
    secret_key = os.environ.get("MINIO_SECRET_KEY")

    if not access_key or not secret_key:
        raise SystemExit(
            "MINIO_ACCESS_KEY ve MINIO_SECRET_KEY ayarlı değil."
        )

    minio_client = Minio(
        os.environ.get("MINIO_ENDPOINT", "localhost:9000"),
        access_key=access_key,
        secret_key=secret_key,
        secure=False,
    )

    if not minio_client.bucket_exists(BUCKET_NAME):
        raise SystemExit(f"MinIO bucket bulunamadı: {BUCKET_NAME}")

    bq_client = bigquery.Client(project=PROJECT_ID)
    dataset = bq_client.get_dataset(f"{PROJECT_ID}.{DATASET_ID}")

    manifest = read_manifest()
    bootstrap = not manifest.get("bootstrapped", False)

    for prefix, table_name in PREFIXES_AND_TABLES.items():
        load_prefix(
            minio_client,
            bq_client,
            manifest,
            prefix,
            table_name,
            dataset.location,
            bootstrap,
        )

    manifest["bootstrapped"] = True
    save_manifest(manifest)

    if bootstrap:
        print(
            "İlk tam yükleme tamamlandı. Sonraki çalıştırmalar "
            "yalnızca yeni dosyaları ekleyecek."
        )


if __name__ == "__main__":
    main()