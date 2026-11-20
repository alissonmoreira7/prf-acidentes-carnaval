"""
Extração dos dados abertos da PRF (Google Drive) para data/raw/.
"""
import hashlib
import logging
import zipfile
from pathlib import Path

import gdown
import pandas as pd
import yaml

logger = logging.getLogger(__name__)

COLUNAS_DATA = {
    "acidentes": "data_inversa",
    "multas": "Data da Infração (DD/MM/AAAA)",
}

def baixar_arquivo(drive_id: str, destino: Path) -> Path:
    """Baixa um arquivo do Google Drive. Se ele já existir, não baixa de novo."""
    if destino.exists() and destino.stat().st_size > 0:
        logger.info("Já existe, pulando download: %s", destino.name)
        return destino

    destino.parent.mkdir(parents=True, exist_ok=True)
    temporario = destino.with_suffix(destino.suffix + ".part")

    logger.info("Baixando %s (id=%s)", destino.name, drive_id)
    resultado = gdown.download(id=drive_id, output=str(temporario), quiet=False)

    if resultado is None or not temporario.exists():
        raise RuntimeError(f"Falha no download de {destino.name} (id={drive_id})")

    temporario.rename(destino)  
    return destino

def calcular_sha256(caminho: Path) -> str:
    """Gera o hash do arquivo, lendo em blocos para não carregar tudo na memória."""
    sha = hashlib.sha256()
    with open(caminho, "rb") as f:
        for bloco in iter(lambda: f.read(1024 * 1024), b""):
            sha.update(bloco)
    return sha.hexdigest()

def extrair_zip(caminho_zip: Path, pasta_destino: Path) -> list[Path]:
    """Extrai apenas os .csv do zip para pasta_destino e devolve os caminhos."""
    pasta_destino.mkdir(parents=True, exist_ok=True)
    extraidos = []

    with zipfile.ZipFile(caminho_zip) as z:
        for nome in z.namelist():
            if not nome.lower().endswith(".csv"):
                continue

            destino = pasta_destino / Path(nome).name
            with z.open(nome) as origem, open(destino, "wb") as saida:
                saida.write(origem.read())
            extraidos.append(destino)

    if not extraidos:
        raise ValueError(f"Nenhum CSV encontrado em {caminho_zip.name}")
    return extraidos


def validar_ano(csv: Path, ano_esperado: int, coluna_data: str, linhas: int = 1000) -> None:
    """Confere se o CSV é do ano esperado, por causa dos links trocados na página da PRF."""
    amostra = pd.read_csv(csv, sep=";", encoding="latin-1", nrows=linhas, dtype=str)

    if coluna_data not in amostra.columns:
        raise ValueError(f"{csv.name}: coluna '{coluna_data}' não encontrada. "
                         f"Colunas: {list(amostra.columns)[:10]}...")

    # a PRF mistura formatos: tenta ISO (AAAA-MM-DD) e depois BR (DD/MM/AAAA)
    datas = pd.to_datetime(amostra[coluna_data], format="%Y-%m-%d", errors="coerce")
    datas = datas.fillna(pd.to_datetime(amostra[coluna_data], format="%d/%m/%Y", errors="coerce"))

    anos = datas.dt.year.dropna()
    if anos.empty:
        raise ValueError(f"{csv.name}: nenhuma data válida na coluna '{coluna_data}'")

    ano_dominante = int(anos.mode()[0])
    if ano_dominante != ano_esperado:
        raise ValueError(f"{csv.name}: esperado {ano_esperado}, encontrado {ano_dominante}. "
                         f"Confira o ID no config/fontes.yaml")


def baixar_dados(config_path: str = "config/fontes.yaml", raw_dir: str = "data/raw") -> list[dict]:
    """
    Orquestra a extração: baixa, extrai e valida cada arquivo do config.
    Devolve a lista de CSVs prontos para a carga na bronze.
    """
    fontes = yaml.safe_load(Path(config_path).read_text(encoding="utf-8"))
    resultado = []

    for dataset, anos in fontes.items():
        pasta = Path(raw_dir) / dataset
        for ano, drive_id in anos.items():
            zip_path = baixar_arquivo(drive_id, pasta / "zip" / f"{dataset}_{ano}.zip")
            sha = calcular_sha256(zip_path)

            for csv in extrair_zip(zip_path, pasta):
                validar_ano(csv, int(ano), COLUNAS_DATA[dataset])
                logger.info("OK: %s (%s)", csv.name, ano)
                resultado.append({"dataset": dataset, "ano": int(ano),
                                  "csv": csv, "sha256": sha})
    return resultado