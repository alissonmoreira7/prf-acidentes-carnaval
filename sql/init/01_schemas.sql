CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.controle_ingestao (
    arquivo TEXT PRIMARY KEY, 
    dataset TEXT NOT NULL,
    ano INT NOT NULL,
    sha256 TEXT NOT NULL,
    linhas INT NOT NULL, 
    carregado_em TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS silver.feriados (
    nome   TEXT NOT NULL,
    inicio DATE NOT NULL,
    fim    DATE NOT NULL,
    PRIMARY KEY (nome, inicio)
);

INSERT INTO silver.feriados VALUES
  ('carnaval','2023-02-17','2023-02-22'),
  ('carnaval','2024-02-09','2024-02-14'),
  ('carnaval','2025-02-28','2025-03-05')
ON CONFLICT DO NOTHING;
