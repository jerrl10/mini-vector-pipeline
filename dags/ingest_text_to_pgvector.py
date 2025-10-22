# mypy: ignore-errors
# ruff: noqa: E402

import importlib.util
import os
import sys

UTILS_PATH = "/opt/airflow/utils"
if UTILS_PATH not in sys.path:
    sys.path.append(UTILS_PATH)

try:
    from utils.ollama_client import get_embedding
except ModuleNotFoundError:
    spec = importlib.util.spec_from_file_location(
        "utils.ollama_client", os.path.join(UTILS_PATH, "ollama_client.py")
    )
    utils_module = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    spec.loader.exec_module(utils_module)  # type: ignore[union-attr]
    get_embedding = utils_module.get_embedding  # type: ignore[attr-defined]

from datetime import datetime

import psycopg2
from airflow.decorators import dag, task  # type: ignore[attr-defined]


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["vector", "ollama", "pipeline"],
)
def ingest_text_to_pgvector():
    @task
    def load_texts():
        """Load sample texts from local data directory"""
        path = "/opt/airflow/data/texts.txt"
        with open(path) as f:
            lines = [line.strip() for line in f if line.strip()]
        return lines

    @task
    def embed_texts(texts: list[str]):
        """Generate embeddings using Ollama"""
        return [(text, get_embedding(text)) for text in texts]

    @task
    def save_to_postgres(data: list[tuple[str, list[float]]]):
        """Save embeddings into Postgres (vector table)"""
        conn = psycopg2.connect(os.environ["PG_DATABASE_URL"])
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS text_vectors (
                id SERIAL PRIMARY KEY,
                content TEXT,
                embedding VECTOR(768)
            )
        """
        )
        for text, emb in data:
            cur.execute(
                "INSERT INTO text_vectors (content, embedding) VALUES (%s, %s)",
                (text, emb),
            )
        conn.commit()
        cur.close()
        conn.close()

    texts = load_texts()
    embeddings = embed_texts(texts)
    save_to_postgres(embeddings)


pipeline = ingest_text_to_pgvector()
