import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

RESUME_PATH = "/opt/airflow/data/resume.md"
CHUNK_SIZE = 500
OVERLAP = 100


def readResume(**context):
    with open(RESUME_PATH, "r", encoding="utf-8") as f:
        content = f.read()
    context["ti"].xcom_push(key="resumeContent", value=content)
    print(f"[readResume] {len(content)}자 읽기 완료")


def chunkResume(**context):
    content = context["ti"].xcom_pull(key="resumeContent", task_ids="readResume")
    chunks = []
    i = 0
    while i < len(content):
        chunk = content[i: i + CHUNK_SIZE]
        if chunk.strip():
            chunks.append(chunk)
        i += CHUNK_SIZE - OVERLAP
    context["ti"].xcom_push(key="chunks", value=chunks)
    print(f"[chunkResume] {len(chunks)}개 청크 생성 완료")


def embedChunks(**context):
    from openai import OpenAI

    chunks = context["ti"].xcom_pull(key="chunks", task_ids="chunkResume")
    client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])

    embeddings = []
    for chunk in chunks:
        response = client.embeddings.create(
            model="text-embedding-3-small",
            input=chunk,
        )
        embeddings.append(response.data[0].embedding)

    context["ti"].xcom_push(key="embeddings", value=embeddings)
    print(f"[embedChunks] {len(embeddings)}개 임베딩 생성 완료")


def storeEmbeddings(**context):
    import numpy as np
    import psycopg2
    from pgvector.psycopg2 import register_vector

    chunks = context["ti"].xcom_pull(key="chunks", task_ids="chunkResume")
    embeddings = context["ti"].xcom_pull(key="embeddings", task_ids="embedChunks")
    dbUrl = os.environ["RESUME_DB_URL"]

    conn = psycopg2.connect(dbUrl)
    register_vector(conn)
    try:
        cur = conn.cursor()
        cur.execute("TRUNCATE TABLE resume_chunks RESTART IDENTITY")
        for chunk, embedding in zip(chunks, embeddings):
            embeddingArray = np.array(embedding, dtype=np.float32)
            cur.execute(
                "INSERT INTO resume_chunks (content, embedding) VALUES (%s, %s)",
                (chunk, embeddingArray),
            )
        conn.commit()
        print(f"[storeEmbeddings] {len(chunks)}개 청크 저장 완료")
    finally:
        conn.close()


with DAG(
    dag_id="resume_embedding_pipeline",
    default_args=default_args,
    description="resume.md를 청크 분할 → OpenAI 임베딩 → pgvector 저장",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["resume", "embedding"],
) as dag:

    t1 = PythonOperator(task_id="readResume", python_callable=readResume)
    t2 = PythonOperator(task_id="chunkResume", python_callable=chunkResume)
    t3 = PythonOperator(task_id="embedChunks", python_callable=embedChunks)
    t4 = PythonOperator(task_id="storeEmbeddings", python_callable=storeEmbeddings)

    t1 >> t2 >> t3 >> t4
