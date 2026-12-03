from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery

from src.ingestion import minio_to_bigquery as m2b


class FakeMinioClient:
    def __init__(self, object_names):
        self.object_names = object_names
        self.downloaded = []

    def list_objects(self, bucket_name, prefix, recursive=True):
        return [SimpleNamespace(object_name=name) for name in self.object_names]

    def fget_object(self, bucket_name, object_name, file_path):
        self.downloaded.append(object_name)
        table = pa.table({"transaction_id": [object_name], "amount": [100.0]})
        pq.write_table(table, file_path)


class FakeLoadJob:
    def result(self):
        return None


class FakeBigQueryClient:
    def __init__(self):
        self.calls = []

    def load_table_from_file(
        self, file_obj, destination, job_config, job_id, location
    ):
        self.calls.append(
            {
                "destination": destination,
                "write_disposition": job_config.write_disposition,
                "job_id": job_id,
                "location": location,
            }
        )
        return FakeLoadJob()


def test_read_manifest_returns_default_when_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(m2b, "MANIFEST_PATH", tmp_path / "missing_manifest.json")

    manifest = m2b.read_manifest()

    assert manifest == {"bootstrapped": False, "loaded_objects": {}}


def test_list_parquet_objects_filters_non_parquet_and_sorts():
    fake_minio = FakeMinioClient(
        [
            "transactions/year=2026/b.parquet",
            "transactions/_SUCCESS",
            "transactions/year=2026/a.PARQUET",
            "transactions/part-0.crc",
        ]
    )

    result = m2b.list_parquet_objects(fake_minio, "transactions/")

    assert result == [
        "transactions/year=2026/a.PARQUET",
        "transactions/year=2026/b.parquet",
    ]


def test_load_prefix_skips_already_loaded_and_appends_only_new(
    tmp_path, monkeypatch
):
    manifest_file = tmp_path / "manifest.json"
    monkeypatch.setattr(m2b, "MANIFEST_PATH", manifest_file)

    fake_minio = FakeMinioClient(
        [
            "transactions/old.parquet",
            "transactions/new.parquet",
        ]
    )
    fake_bq = FakeBigQueryClient()
    manifest = {
        "bootstrapped": True,
        "loaded_objects": {"transactions/": ["transactions/old.parquet"]},
    }

    m2b.load_prefix(
        minio_client=fake_minio,
        bq_client=fake_bq,
        manifest=manifest,
        prefix="transactions/",
        table_name="transactions_lake_raw",
        location="US",
        bootstrap=False,
    )

    assert fake_minio.downloaded == ["transactions/new.parquet"]
    assert len(fake_bq.calls) == 1
    assert (
        fake_bq.calls[0]["write_disposition"]
        == bigquery.WriteDisposition.WRITE_APPEND
    )
    assert fake_bq.calls[0]["job_id"].startswith("minio_")
    assert manifest["loaded_objects"]["transactions/"] == [
        "transactions/new.parquet",
        "transactions/old.parquet",
    ]