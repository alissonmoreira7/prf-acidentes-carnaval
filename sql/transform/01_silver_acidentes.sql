-- Silver: acidentes tipados, com flag de carnaval vinda de silver.feriados.
-- Roda DEPOIS da carga na bronze (não pode ficar no sql/init, que roda antes de existir bronze.acidentes).
DROP TABLE IF EXISTS silver.acidentes;
CREATE TABLE silver.acidentes AS
SELECT
    CAST(CAST(a.id AS NUMERIC) AS BIGINT)                        AS id,
    d.data,
    EXTRACT(YEAR FROM d.data)::INT                               AS ano,
    EXISTS (SELECT 1 FROM silver.feriados f
            WHERE f.nome = 'carnaval' AND d.data BETWEEN f.inicio AND f.fim) AS eh_carnaval,
    a.dia_semana,
    CAST(a.horario AS TIME)                                      AS horario,
    a.fase_dia,
    a.uf,
    CAST(a.br AS INT)                                            AS br,
    CAST(REPLACE(a.km, ',', '.') AS NUMERIC)                     AS km,
    a.municipio,
    a.causa_acidente,
    a.tipo_acidente,
    a.classificacao_acidente,
    a.condicao_metereologica,
    a.tipo_pista,
    a.tracado_via,
    CAST(a.pessoas AS INT)                                       AS pessoas,
    CAST(a.mortos AS INT)                                        AS mortos,
    CAST(a.feridos_leves AS INT)                                 AS feridos_leves,
    CAST(a.feridos_graves AS INT)                                AS feridos_graves,
    CAST(a.feridos AS INT)                                       AS feridos,
    CAST(a.ilesos AS INT)                                        AS ilesos,
    CAST(a.veiculos AS INT)                                      AS veiculos,
    CAST(REPLACE(a.latitude, ',', '.') AS NUMERIC)               AS latitude,
    CAST(REPLACE(a.longitude, ',', '.') AS NUMERIC)              AS longitude,
    a.regional,
    a.delegacia
FROM bronze.acidentes a
CROSS JOIN LATERAL (
    SELECT CASE WHEN a.data_inversa ~ '^\d{4}-' THEN to_date(a.data_inversa, 'YYYY-MM-DD')
                ELSE to_date(a.data_inversa, 'DD/MM/YYYY') END AS data
) d
WHERE a.id IS NOT NULL;

ALTER TABLE silver.acidentes ADD PRIMARY KEY (id);
CREATE INDEX ON silver.acidentes (data);
