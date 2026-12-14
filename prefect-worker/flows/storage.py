"""
Gravação e leitura do resultado de cada dia num storage compartilhado (MinIO/S3).

O resultado fica identificado pela data, acessível a qualquer worker: a coleta
e a indenização podem rodar em containers diferentes. Entre os dois pipelines
trafega apenas a data de referência; os dados ficam aqui.
"""

import json
import os
import boto3
BUCKET = os.getenv("MINIO_BUCKET")
ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")


def _client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
    )


def _garante_bucket(client) -> None:
    buckets = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if BUCKET not in buckets:
        client.create_bucket(Bucket=BUCKET)


def _chave(data_ref: str, nome: str) -> str:
    return f"{data_ref}/{nome}.json"


def grava_resultado_dia(data_ref: str, nome: str, resultado: dict) -> str:
    """Grava o JSON do dia em s3://BUCKET/<data>/<nome>.json e devolve a chave."""
    client = _client()
    _garante_bucket(client)
    chave = _chave(data_ref, nome)
    client.put_object(
        Bucket=BUCKET,
        Key=chave,
        Body=json.dumps(resultado, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    return chave


def le_resultado_dia(data_ref: str, nome: str) -> dict:
    """Lê o JSON gravado para a data de referência."""
    client = _client()
    obj = client.get_object(Bucket=BUCKET, Key=_chave(data_ref, nome))
    return json.loads(obj["Body"].read().decode("utf-8"))
