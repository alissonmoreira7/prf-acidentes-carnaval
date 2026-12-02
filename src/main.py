import logging
import os

from dotenv import load_dotenv

from databases.conector import GestaoBanco
from flows.pipeline import rodar_pipeline

load_dotenv()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    prf_db_url = os.getenv("DB_CONNECTION_STRING")
    if not prf_db_url:
        raise RuntimeError("DB_CONNECTION_STRING não definida. Copie o .env.example para .env")

    engine = GestaoBanco(prf_db_url).conectar_banco()
    rodar_pipeline(engine)


if __name__ == "__main__":
    main()
