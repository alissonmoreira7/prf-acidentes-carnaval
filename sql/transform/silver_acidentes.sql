-- Roda DEPOIS da carga na bronze (não pode ficar no sql/init, que roda antes de existir bronze.acidentes)
DROP TABLE IF EXISTS silver.acidentes;
CREATE TABLE silver.acidentes AS
SELECT
    CAST(CAST(id AS NUMERIC) AS BIGINT)                         AS id,
    CASE WHEN data_inversa ~ '^\d{4}-' THEN to_date(data_inversa, 'YYYY-MM-DD')
         ELSE to_date(data_inversa, 'DD/MM/YYYY') END           AS data,
    CAST(horario AS TIME)                                       AS horario,
    uf,
    br,
    CAST(REPLACE(km, ',', '.') AS NUMERIC)                      AS km,
    causa_acidente, tipo_acidente, classificacao_acidente,
    CAST(mortos AS INT) AS mortos, CAST(feridos_graves AS INT) AS feridos_graves,
    CAST(feridos AS INT) AS feridos, CAST(veiculos AS INT) AS veiculos
    -- ... demais colunas que você usa
FROM bronze.acidentes
WHERE id IS NOT NULL;

ALTER TABLE silver.acidentes ADD PRIMARY KEY (id);
CREATE INDEX ON silver.acidentes (data);
