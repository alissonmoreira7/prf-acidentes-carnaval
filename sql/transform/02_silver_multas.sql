-- Silver: tabela de infrações (dimensão) + multas (fato) tipadas, com flag de carnaval.

------------------------------------------------------------------------------
-- Infrações: uma descrição por código.
-- 55 dos 391 códigos aparecem com mais de uma grafia na fonte (ex.: "s/" x "sem",
-- ponto final). Fica a descrição mais frequente; empate desempata pela ordem alfabética.
------------------------------------------------------------------------------
DROP TABLE IF EXISTS silver.infracoes;
CREATE TABLE silver.infracoes AS
SELECT DISTINCT ON (codigo_infracao)
       codigo_infracao,
       descricao
FROM (
    SELECT codigo_infracao, descricao, SUM(qtd) AS qtd
    FROM bronze.multas_descricoes
    WHERE codigo_infracao IS NOT NULL
    GROUP BY codigo_infracao, descricao
) t
ORDER BY codigo_infracao, qtd DESC, descricao;

ALTER TABLE silver.infracoes ADD PRIMARY KEY (codigo_infracao);

------------------------------------------------------------------------------
-- Multas: só o código da infração; a descrição vem de silver.infracoes via JOIN.
-- Obs.: o cabeçalho diz "DD/MM/AAAA", mas os arquivos de 2023-2025 vêm em AAAA-MM-DD; tratamos os dois.
-- Obs.: "Qtd Infrações" é sempre 1 nesses anos, então cada linha = 1 infração.
------------------------------------------------------------------------------
DROP TABLE IF EXISTS silver.multas;
CREATE TABLE silver.multas AS
SELECT
    m."Número do Auto"                                           AS numero_auto,
    d.data,
    EXTRACT(YEAR FROM d.data)::INT                               AS ano,
    EXISTS (SELECT 1 FROM silver.feriados f
            WHERE f.nome = 'carnaval' AND d.data BETWEEN f.inicio AND f.fim) AS eh_carnaval,
    CAST(m."Hora Infração" AS INT)                               AS hora,
    m."Indicador de Abordagem" = 'C'                             AS com_abordagem,
    m."UF Infração"                                              AS uf,
    CAST(m."BR Infração" AS INT)                                 AS br,
    CAST(REPLACE(m."Km Infração", ',', '.') AS NUMERIC)          AS km,
    m."Município"                                                AS municipio,
    m."Código da Infração"                                       AS codigo_infracao,
    m."Enquadramento da Infração"                                AS enquadramento,
    m."Descrição Tipo Veículo"                                   AS tipo_veiculo,
    CAST(m."Qtd Infrações" AS INT)                               AS qtd_infracoes
FROM bronze.multas m
CROSS JOIN LATERAL (
    SELECT CASE WHEN m."Data da Infração (DD/MM/AAAA)" ~ '^\d{4}-'
                THEN to_date(m."Data da Infração (DD/MM/AAAA)", 'YYYY-MM-DD')
                ELSE to_date(m."Data da Infração (DD/MM/AAAA)", 'DD/MM/YYYY') END AS data
) d
WHERE m."Número do Auto" IS NOT NULL
  AND m."Data da Infração (DD/MM/AAAA)" IS NOT NULL;

CREATE INDEX ON silver.multas (data);
