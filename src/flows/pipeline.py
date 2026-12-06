"""
Orquestra o pipeline v2: download -> bronze -> transformações SQL (silver/gold).
"""
import logging
from pathlib import Path

from extract.download import baixar_dados
from load.carga_bronze import carregar_bronze

logger = logging.getLogger(__name__)

RAIZ = Path(__file__).resolve().parents[2]
CONFIG_FONTES = RAIZ / "config" / "fontes.yaml"
RAW_DIR = RAIZ / "data" / "raw"
TRANSFORM_DIR = RAIZ / "sql" / "transform"


def executar_sql(engine, arquivo: Path) -> None:
    """Executa um arquivo .sql inteiro (vários statements) numa transação."""
    sql = arquivo.read_text(encoding="utf-8")
    # conexão crua do psycopg: aceita vários statements num execute() sem parâmetros
    raw = engine.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.execute(sql)
        raw.commit()
    except Exception:
        raw.rollback()
        raise
    finally:
        raw.close()


def rodar_transformacoes(engine, pasta: Path = TRANSFORM_DIR) -> None:
    """Roda os .sql de sql/transform em ordem alfabética (use prefixos 01_, 02_... se precisar de ordem)."""
    arquivos = sorted(pasta.glob("*.sql"))
    if not arquivos:
        logger.warning("Nenhuma transformação encontrada em %s", pasta)
    for arquivo in arquivos:
        logger.info("Transformando: %s", arquivo.name)
        executar_sql(engine, arquivo)


def rodar_pipeline(engine) -> None:
    logger.info("Etapa 1/3: extração")
    csvs = baixar_dados(config_path=str(CONFIG_FONTES), raw_dir=str(RAW_DIR))

    logger.info("Etapa 2/3: carga bronze (%d arquivos)", len(csvs))
    for item in csvs:
        carregar_bronze(item["zip"], item["membro"], item["dataset"], item["ano"], item["sha256"], engine)

    logger.info("Etapa 3/3: transformações SQL")
    rodar_transformacoes(engine)

    logger.info("Pipeline concluído")
