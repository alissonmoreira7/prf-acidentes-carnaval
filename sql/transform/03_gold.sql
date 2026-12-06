-- Gold: tabelas prontas para responder às perguntas de negócio.
--
-- Duas bases de comparação para o carnaval:
--   * resto do ano: todos os dias do mesmo ano fora do carnaval (método do README);
--   * janela: 4 semanas antes + 4 semanas depois do carnaval, mesmo ano. Controla
--     sazonalidade e a tendência de alta das multas entre 2023 e 2025.
-- Médias diárias = total / dias. Para multas, só contam dias que têm dados
-- (a fonte da PRF não tem junho/2024).

------------------------------------------------------------------------------
-- Séries diárias
------------------------------------------------------------------------------
DROP TABLE IF EXISTS gold.acidentes_diario;
CREATE TABLE gold.acidentes_diario AS
WITH dias AS (
    SELECT generate_series(MIN(data), MAX(data), INTERVAL '1 day')::DATE AS data
    FROM silver.acidentes
), agg AS (
    SELECT data,
           COUNT(*)                                                  AS acidentes,
           COUNT(*) FILTER (WHERE classificacao_acidente = 'Com Vítimas Fatais') AS acidentes_fatais,
           SUM(mortos)                                               AS mortos,
           SUM(feridos_graves)                                       AS feridos_graves,
           SUM(feridos)                                              AS feridos
    FROM silver.acidentes
    GROUP BY data
)
SELECT d.data,
       EXTRACT(YEAR FROM d.data)::INT AS ano,
       EXISTS (SELECT 1 FROM silver.feriados f
               WHERE f.nome = 'carnaval' AND d.data BETWEEN f.inicio AND f.fim) AS eh_carnaval,
       COALESCE(a.acidentes, 0)        AS acidentes,
       COALESCE(a.acidentes_fatais, 0) AS acidentes_fatais,
       COALESCE(a.mortos, 0)           AS mortos,
       COALESCE(a.feridos_graves, 0)   AS feridos_graves,
       COALESCE(a.feridos, 0)          AS feridos
FROM dias d
LEFT JOIN agg a USING (data);

ALTER TABLE gold.acidentes_diario ADD PRIMARY KEY (data);

DROP TABLE IF EXISTS gold.multas_diario;
CREATE TABLE gold.multas_diario AS
SELECT data,
       ano,
       eh_carnaval,
       SUM(qtd_infracoes)                          AS infracoes,
       COUNT(*) FILTER (WHERE com_abordagem)       AS infracoes_com_abordagem
FROM silver.multas
GROUP BY data, ano, eh_carnaval;

ALTER TABLE gold.multas_diario ADD PRIMARY KEY (data);

------------------------------------------------------------------------------
-- Resumo por ano (e consolidado 2023-2025): carnaval x resto do ano x janela
------------------------------------------------------------------------------
DROP TABLE IF EXISTS gold.resumo_carnaval;
CREATE TABLE gold.resumo_carnaval AS
WITH carnaval AS (
    SELECT EXTRACT(YEAR FROM inicio)::INT AS ano, inicio, fim
    FROM silver.feriados WHERE nome = 'carnaval'
), ac AS (
    SELECT d.*, (NOT d.eh_carnaval AND d.data BETWEEN c.inicio - 28 AND c.fim + 28) AS eh_janela
    FROM gold.acidentes_diario d JOIN carnaval c USING (ano)
), mu AS (
    SELECT d.*, (NOT d.eh_carnaval AND d.data BETWEEN c.inicio - 28 AND c.fim + 28) AS eh_janela
    FROM gold.multas_diario d JOIN carnaval c USING (ano)
), acid AS (
    SELECT COALESCE(ano::TEXT, '2023-2025')                                 AS periodo,
           COUNT(*) FILTER (WHERE eh_carnaval)                              AS dias_carnaval,
           AVG(acidentes) FILTER (WHERE eh_carnaval)                        AS acidentes_dia_carnaval,
           AVG(acidentes) FILTER (WHERE NOT eh_carnaval)                    AS acidentes_dia_resto,
           AVG(acidentes) FILTER (WHERE eh_janela)                          AS acidentes_dia_janela,
           AVG(mortos)    FILTER (WHERE eh_carnaval)                        AS mortos_dia_carnaval,
           AVG(mortos)    FILTER (WHERE NOT eh_carnaval)                    AS mortos_dia_resto,
           AVG(mortos)    FILTER (WHERE eh_janela)                          AS mortos_dia_janela
    FROM ac
    GROUP BY GROUPING SETS ((ano), ())
), mult AS (
    SELECT COALESCE(ano::TEXT, '2023-2025')                                 AS periodo,
           AVG(infracoes) FILTER (WHERE eh_carnaval)                        AS infracoes_dia_carnaval,
           AVG(infracoes) FILTER (WHERE NOT eh_carnaval)                    AS infracoes_dia_resto,
           AVG(infracoes) FILTER (WHERE eh_janela)                          AS infracoes_dia_janela
    FROM mu
    GROUP BY GROUPING SETS ((ano), ())
)
SELECT a.periodo,
       a.dias_carnaval,
       ROUND(a.acidentes_dia_carnaval, 2)                                              AS acidentes_dia_carnaval,
       ROUND(a.acidentes_dia_resto, 2)                                                 AS acidentes_dia_resto,
       ROUND(100 * (a.acidentes_dia_carnaval - a.acidentes_dia_resto)  / NULLIF(a.acidentes_dia_resto, 0), 2)  AS var_pct_acidentes_vs_resto,
       ROUND(a.acidentes_dia_janela, 2)                                                AS acidentes_dia_janela,
       ROUND(100 * (a.acidentes_dia_carnaval - a.acidentes_dia_janela) / NULLIF(a.acidentes_dia_janela, 0), 2) AS var_pct_acidentes_vs_janela,
       ROUND(a.mortos_dia_carnaval, 2)                                                 AS mortos_dia_carnaval,
       ROUND(a.mortos_dia_resto, 2)                                                    AS mortos_dia_resto,
       ROUND(100 * (a.mortos_dia_carnaval - a.mortos_dia_resto)        / NULLIF(a.mortos_dia_resto, 0), 2)     AS var_pct_mortos_vs_resto,
       ROUND(a.mortos_dia_janela, 2)                                                   AS mortos_dia_janela,
       ROUND(100 * (a.mortos_dia_carnaval - a.mortos_dia_janela)       / NULLIF(a.mortos_dia_janela, 0), 2)    AS var_pct_mortos_vs_janela,
       ROUND(m.infracoes_dia_carnaval, 2)                                              AS infracoes_dia_carnaval,
       ROUND(m.infracoes_dia_resto, 2)                                                 AS infracoes_dia_resto,
       ROUND(100 * (m.infracoes_dia_carnaval - m.infracoes_dia_resto)  / NULLIF(m.infracoes_dia_resto, 0), 2)  AS var_pct_infracoes_vs_resto,
       ROUND(m.infracoes_dia_janela, 2)                                                AS infracoes_dia_janela,
       ROUND(100 * (m.infracoes_dia_carnaval - m.infracoes_dia_janela) / NULLIF(m.infracoes_dia_janela, 0), 2) AS var_pct_infracoes_vs_janela
FROM acid a
LEFT JOIN mult m USING (periodo)
ORDER BY a.periodo;

------------------------------------------------------------------------------
-- Causas de acidente: carnaval x resto (2023-2025 consolidado, por dia)
------------------------------------------------------------------------------
DROP TABLE IF EXISTS gold.causas_carnaval;
CREATE TABLE gold.causas_carnaval AS
WITH dias AS (
    SELECT COUNT(*) FILTER (WHERE eh_carnaval)     AS dias_carnaval,
           COUNT(*) FILTER (WHERE NOT eh_carnaval) AS dias_resto
    FROM gold.acidentes_diario
), por_causa AS (
    SELECT causa_acidente,
           COUNT(*) FILTER (WHERE eh_carnaval)         AS acidentes_carnaval,
           COUNT(*) FILTER (WHERE NOT eh_carnaval)     AS acidentes_resto,
           SUM(mortos) FILTER (WHERE eh_carnaval)      AS mortos_carnaval,
           SUM(mortos) FILTER (WHERE NOT eh_carnaval)  AS mortos_resto
    FROM silver.acidentes
    GROUP BY causa_acidente
)
SELECT p.causa_acidente,
       p.acidentes_carnaval,
       p.acidentes_resto,
       ROUND(p.acidentes_carnaval::NUMERIC / d.dias_carnaval, 2)                         AS por_dia_carnaval,
       ROUND(p.acidentes_resto::NUMERIC    / d.dias_resto, 2)                            AS por_dia_resto,
       ROUND(100 * (p.acidentes_carnaval::NUMERIC / d.dias_carnaval - p.acidentes_resto::NUMERIC / d.dias_resto)
             / NULLIF(p.acidentes_resto::NUMERIC / d.dias_resto, 0), 2)                  AS var_pct,
       ROUND(100 * p.acidentes_carnaval::NUMERIC / SUM(p.acidentes_carnaval) OVER (), 2) AS participacao_carnaval_pct,
       ROUND(100 * p.acidentes_resto::NUMERIC    / SUM(p.acidentes_resto) OVER (), 2)    AS participacao_resto_pct,
       COALESCE(p.mortos_carnaval, 0)                                                    AS mortos_carnaval,
       COALESCE(p.mortos_resto, 0)                                                       AS mortos_resto
FROM por_causa p CROSS JOIN dias d
ORDER BY p.acidentes_carnaval DESC;

------------------------------------------------------------------------------
-- Infrações (proxy das ações da PRF): carnaval x resto (2023-2025, por dia com dados)
------------------------------------------------------------------------------
DROP TABLE IF EXISTS gold.infracoes_carnaval;
CREATE TABLE gold.infracoes_carnaval AS
WITH dias AS (
    SELECT COUNT(*) FILTER (WHERE eh_carnaval)     AS dias_carnaval,
           COUNT(*) FILTER (WHERE NOT eh_carnaval) AS dias_resto
    FROM gold.multas_diario
), por_infracao AS (
    SELECT codigo_infracao,
           SUM(qtd_infracoes) FILTER (WHERE eh_carnaval)       AS infracoes_carnaval,
           SUM(qtd_infracoes) FILTER (WHERE NOT eh_carnaval)   AS infracoes_resto
    FROM silver.multas
    GROUP BY codigo_infracao
)
SELECT p.codigo_infracao,
       i.descricao                                                                              AS descricao_infracao,
       COALESCE(p.infracoes_carnaval, 0)                                                         AS infracoes_carnaval,
       COALESCE(p.infracoes_resto, 0)                                                            AS infracoes_resto,
       ROUND(COALESCE(p.infracoes_carnaval, 0)::NUMERIC / NULLIF(d.dias_carnaval, 0), 2)         AS por_dia_carnaval,
       ROUND(COALESCE(p.infracoes_resto, 0)::NUMERIC    / NULLIF(d.dias_resto, 0), 2)            AS por_dia_resto,
       ROUND(100 * (COALESCE(p.infracoes_carnaval, 0)::NUMERIC / NULLIF(d.dias_carnaval, 0)
                    - COALESCE(p.infracoes_resto, 0)::NUMERIC / NULLIF(d.dias_resto, 0))
             / NULLIF(COALESCE(p.infracoes_resto, 0)::NUMERIC / NULLIF(d.dias_resto, 0), 0), 2) AS var_pct,
       ROUND(100 * COALESCE(p.infracoes_carnaval, 0)::NUMERIC
             / NULLIF(SUM(COALESCE(p.infracoes_carnaval, 0)) OVER (), 0), 2)                     AS participacao_carnaval_pct
FROM por_infracao p
CROSS JOIN dias d
LEFT JOIN silver.infracoes i USING (codigo_infracao)   -- LEFT: um código sem descrição não some do resultado
ORDER BY infracoes_carnaval DESC;
