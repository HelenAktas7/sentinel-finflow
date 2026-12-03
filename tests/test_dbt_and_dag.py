import ast
import re
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_MODELS_DIR = PROJECT_ROOT / "sentinel_finflow_dbt" / "models"
DAG_FILE = (
    PROJECT_ROOT / "airflow" / "dags" / "sentinel_minio_bigquery_dbt.py"
)


def _all_dbt_model_names():
    return {path.stem for path in DBT_MODELS_DIR.rglob("*.sql")}


def test_airflow_dag_syntax_and_flow():
    source = DAG_FILE.read_text(encoding="utf-8")
    ast.parse(source, filename=str(DAG_FILE))

    assert 'dag_id="sentinel_minio_bigquery_dbt"' in source
    assert "load_minio_to_bigquery() >> run_dbt_build()" in source


def test_dbt_ref_calls_point_to_existing_models():
    existing_models = _all_dbt_model_names()
    ref_pattern = re.compile(r"\{\{\s*ref\(['\"]([a-zA-Z0-9_]+)['\"]\)\s*\}\}")

    for sql_file in DBT_MODELS_DIR.rglob("*.sql"):
        sql_text = sql_file.read_text(encoding="utf-8")
        for referenced_model in ref_pattern.findall(sql_text):
            assert referenced_model in existing_models, (
                f"{sql_file.name} içinde tanımsız ref(): {referenced_model}"
            )


def test_dbt_schema_models_exist():
    existing_models = _all_dbt_model_names()
    schema_file = DBT_MODELS_DIR / "staging" / "_stg_transactions.yml"
    yml_text = schema_file.read_text(encoding="utf-8")

    documented_models = re.findall(
        r"^  - name:\s*([a-zA-Z0-9_]+)", yml_text, flags=re.MULTILINE
    )
    assert len(documented_models) >= 4
    for model_name in documented_models:
        assert model_name in existing_models