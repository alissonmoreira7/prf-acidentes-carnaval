"""
Extração dos dados abertos da PRF (Google Drive) para data/raw/<dataset>/zip/.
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

def listar_csvs(caminho_zip: Path) -> list[str]:
    """Devolve os nomes dos .csv dentro do zip, sem extrair nada."""
    with zipfile.ZipFile(caminho_zip) as z:
        membros = [nome for nome in z.namelist() if nome.lower().endswith(".csv")]

    if not membros:
        raise ValueError(f"Nenhum CSV encontrado em {caminho_zip.name}")
    return membros


def validar_ano(caminho_zip: Path, membro: str, ano_esperado: int, coluna_data: str, linhas: int = 1000) -> None:
    """Confere se o CSV é do ano esperado, por causa dos links trocados na página da PRF."""
    with zipfile.ZipFile(caminho_zip) as z, z.open(membro) as f:
        amostra = pd.read_csv(f, sep=";", encoding="latin-1", nrows=linhas, dtype=str)

    if coluna_data not in amostra.columns:
        raise ValueError(f"{membro}: coluna '{coluna_data}' não encontrada. "
                         f"Colunas: {list(amostra.columns)[:10]}...")

    # a PRF mistura formatos: tenta ISO (AAAA-MM-DD) e depois BR (DD/MM/AAAA)
    datas = pd.to_datetime(amostra[coluna_data], format="%Y-%m-%d", errors="coerce")
    datas = datas.fillna(pd.to_datetime(amostra[coluna_data], format="%d/%m/%Y", errors="coerce"))

    anos = datas.dt.year.dropna()
    if anos.empty:
        raise ValueError(f"{membro}: nenhuma data válida na coluna '{coluna_data}'")

    ano_dominante = int(anos.mode()[0])
    if ano_dominante != ano_esperado:
        raise ValueError(f"{membro}: esperado {ano_esperado}, encontrado {ano_dominante}. "
                         f"Confira o ID no config/fontes.yaml")


def baixar_dados(config_path: str = "config/fontes.yaml", raw_dir: str = "data/raw") -> list[dict]:
    """
    Orquestra a extração: baixa (se preciso) e valida cada CSV de dentro dos zips.
    Nada é extraído para o disco: o zip é a cópia bruta oficial.
    Devolve a lista de {dataset, ano, zip, membro, sha256} prontos para a carga na bronze.
    """
    fontes = yaml.safe_load(Path(config_path).read_text(encoding="utf-8"))
    resultado = []

    for dataset, anos in fontes.items():
        pasta = Path(raw_dir) / dataset
        for ano, drive_id in anos.items():
            zip_path = baixar_arquivo(drive_id, pasta / "zip" / f"{dataset}_{ano}.zip")
            sha = calcular_sha256(zip_path)

            for membro in listar_csvs(zip_path):
                validar_ano(zip_path, membro, int(ano), COLUNAS_DATA[dataset])
                logger.info("OK: %s (%s)", membro, ano)
                resultado.append({"dataset": dataset, "ano": int(ano),
                                  "zip": zip_path, "membro": membro, "sha256": sha})
    return resultado