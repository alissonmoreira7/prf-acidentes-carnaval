"""
Carga dos CSVs brutos no schema bronze, com controle de ingestão por hash.

O zip é a cópia fiel da fonte. A bronze guarda o texto original (sem tipar nada),
mas, para multas, só as colunas que a silver usa: são 24,8 milhões de linhas e o
disco é limitado. A descrição da infração (a maior coluna, ~65 bytes, que se repete
em todas as linhas) não vai para bronze.multas: é contada por código em
bronze.multas_descricoes, e a silver monta uma tabela com uma descrição por código.
"""
import io
import logging
import zipfile
from pathlib import Path

import pandas as pd
from psycopg import sql
from sqlalchemy import text

logger = logging.getLogger(__name__)

# o nome do dataset vira nome de tabela no SQL, então só aceitamos os conhecidos
DATASETS_VALIDOS = {"acidentes", "multas"}

COL_CODIGO = "Código da Infração"
COL_DESCRICAO = "Descrição Abreviada Infração"

# colunas que vão para a bronze; None = todas (acidentes é pequeno, ~70 mil linhas/ano)
# por nome, não por posição: se a PRF mudar a ordem, o pandas acha a coluna certa;
# se uma coluna sumir, ele falha com erro claro em vez de ler a coluna errada
COLUNAS_BRONZE = {
    "acidentes": None,
    "multas": [
        "Número do Auto",
        "Data da Infração (DD/MM/AAAA)",
        "Hora Infração",
        "Indicador de Abordagem",
        "UF Infração",
        "BR Infração",
        "Km Infração",
        "Município",
        COL_CODIGO,
        "Enquadramento da Infração",
        "Descrição Tipo Veículo",
        "Qtd Infrações",
    ],
}

def _apagar_linhas_do_arquivo(conn, tabela: str, arquivo: str) -> None:
    """Remove o que um arquivo carregou antes (se a tabela já existir), para recarregar sem duplicar."""
    if conn.execute(text("SELECT to_regclass(:t)"), {"t": tabela}).scalar() is not None:
        conn.execute(text(f"DELETE FROM {tabela} WHERE _arquivo = :a"), {"a": arquivo})

def _criar_tabela_se_nao_existe(cur, tabela: str, colunas: list[str]) -> None:
    """Cria a tabela da bronze só com colunas texto (+ _ano_fonte numérico), como o to_sql fazia."""
    definicoes = [
        sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL("BIGINT" if c == "_ano_fonte" else "TEXT"))
        for c in colunas
    ]
    cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
        sql.Identifier("bronze", tabela), sql.SQL(", ").join(definicoes)))


def _copiar_chunk(cur, tabela: str, chunk: pd.DataFrame) -> None:
    """Envia o DataFrame ao Postgres como CSV em memória, via COPY."""
    buffer = io.StringIO()
    chunk.to_csv(buffer, index=False, header=False, lineterminator="\n")

    comando = sql.SQL("COPY {} ({}) FROM STDIN (FORMAT csv)").format(
        sql.Identifier("bronze", tabela),
        sql.SQL(", ").join(map(sql.Identifier, chunk.columns)))

    with cur.copy(comando) as copy:
        copy.write(buffer.getvalue())

def carregar_bronze(caminho_zip: Path, membro: str, dataset: str, ano: int, sha: str, engine) -> None:
    """Carrega um CSV lendo direto de dentro do zip (nada é extraído para o disco)."""
    if dataset not in DATASETS_VALIDOS:
        raise ValueError(f"Dataset desconhecido: {dataset!r}. Esperado um de {sorted(DATASETS_VALIDOS)}")

    # chave do controle de ingestão: só o nome do arquivo, como na versão que extraía o CSV
    arquivo = Path(membro).name
    eh_multas = dataset == "multas"

    colunas = COLUNAS_BRONZE[dataset]
    if eh_multas:
        colunas = colunas + [COL_DESCRICAO]  # lida só para contar; não vai para bronze.multas

    with engine.begin() as conn:
        ja_carregado = conn.execute(
            text("SELECT sha256 FROM bronze.controle_ingestao WHERE arquivo = :a"),
            {"a": arquivo}).scalar()

        if ja_carregado == sha:
            logger.info("Sem mudanças, pulando %s", arquivo)
            return

        _apagar_linhas_do_arquivo(conn, f"bronze.{dataset}", arquivo)
        if eh_multas:
            _apagar_linhas_do_arquivo(conn, "bronze.multas_descricoes", arquivo)

        linhas = 0
        contagens = []  
        cur = conn.connection.driver_connection.cursor()         
        tabela_criada = False


        with zipfile.ZipFile(caminho_zip) as z, z.open(membro) as f:
            for chunk in pd.read_csv(f, sep=";", encoding="latin-1", dtype=str,
                                     usecols=colunas, chunksize=100_000):
                if eh_multas:
                    contagens.append(chunk.groupby([COL_CODIGO, COL_DESCRICAO], dropna=False).size())
                    chunk = chunk.drop(columns=[COL_DESCRICAO])

                chunk["_arquivo"] = arquivo
                chunk["_ano_fonte"] = ano
                if not tabela_criada:  # só no 1º chunk: aí já sabemos as colunas
                    _criar_tabela_se_nao_existe(cur, dataset, list(chunk.columns))
                    tabela_criada = True

                _copiar_chunk(cur, dataset, chunk)
                linhas += len(chunk)

        if eh_multas and contagens:
            descricoes = (pd.concat(contagens)
                          .groupby(level=[0, 1], dropna=False).sum()
                          .rename("qtd")
                          .rename_axis(["codigo_infracao", "descricao"])
                          .reset_index())
            descricoes["_arquivo"] = arquivo
            descricoes.to_sql("multas_descricoes", conn, schema="bronze", if_exists="append", index=False)

        conn.execute(text("""
            INSERT INTO bronze.controle_ingestao (arquivo, dataset, ano, sha256, linhas)
            VALUES (:a, :d, :y, :s, :l)
            ON CONFLICT (arquivo) DO UPDATE SET sha256 = EXCLUDED.sha256,
                linhas = EXCLUDED.linhas, carregado_em = now()"""),
            {"a": arquivo, "d": dataset, "y": ano, "s": sha, "l": linhas})

        logger.info("Carregado %s: %d linhas em bronze.%s", arquivo, linhas, dataset)
