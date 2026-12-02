"""
Carga dos CSVs brutos no schema bronze, com controle de ingestão por hash.
"""
import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)

# o nome do dataset vira nome de tabela no SQL, então só aceitamos os conhecidos
DATASETS_VALIDOS = {"acidentes", "multas"}


def carregar_bronze(csv: Path, dataset: str, ano: int, sha: str, engine) -> None:
    if dataset not in DATASETS_VALIDOS:
        raise ValueError(f"Dataset desconhecido: {dataset!r}. Esperado um de {sorted(DATASETS_VALIDOS)}")

    with engine.begin() as conn:
        ja_carregado = conn.execute(
            text("SELECT sha256 FROM bronze.controle_ingestao WHERE arquivo = :a"),
            {"a": csv.name}).scalar()

        if ja_carregado == sha:
            logger.info("Sem mudanças, pulando %s", csv.name)
            return

        # na primeira carga a tabela ainda não existe (o to_sql cria abaixo)
        tabela_existe = conn.execute(
            text("SELECT to_regclass(:t)"), {"t": f"bronze.{dataset}"}).scalar() is not None
        if tabela_existe:
            conn.execute(text(f"DELETE FROM bronze.{dataset} WHERE _arquivo = :a"), {"a": csv.name})

        linhas = 0
        for chunk in pd.read_csv(csv, sep=";", encoding="latin-1", dtype=str, chunksize=100_000):
            chunk["_arquivo"] = csv.name
            chunk["_ano_fonte"] = ano
            chunk.to_sql(dataset, conn, schema="bronze", if_exists="append", index=False)
            linhas += len(chunk)

        conn.execute(text("""
            INSERT INTO bronze.controle_ingestao (arquivo, dataset, ano, sha256, linhas)
            VALUES (:a, :d, :y, :s, :l)
            ON CONFLICT (arquivo) DO UPDATE SET sha256 = EXCLUDED.sha256,
                linhas = EXCLUDED.linhas, carregado_em = now()"""),
            {"a": csv.name, "d": dataset, "y": ano, "s": sha, "l": linhas})

        logger.info("Carregado %s: %d linhas em bronze.%s", csv.name, linhas, dataset)
