# Arquitetura do pipeline v2

## 1. Introdução

O projeto mede o efeito do Carnaval nos acidentes das rodovias federais e relaciona esse efeito com a fiscalização da Polícia Rodoviária Federal (PRF). Ele usa os dados abertos da PRF de 2023, 2024 e 2025.

São três perguntas de negócio:

1. O número de acidentes por dia muda no Carnaval? Em quantos por cento?
2. Quais causas de acidente crescem ou diminuem nesse período?
3. A fiscalização da PRF muda no Carnaval? Essa mudança acompanha os acidentes?

### Os dados

| Conjunto | Arquivos | Linhas | Observações |
|---|---|---|---|
| Acidentes (`datatran`) | 3 CSVs, um por ano | 213.497 | Um registro por acidente. `id` é único entre os anos. |
| Multas (autos de infração) | 36 CSVs, um por mês | 24.860.979 | **Não há dados de junho de 2024** na fonte da PRF. Dezembro de 2024 vem em dois arquivos (`12a` e `12b`). |

Características que influenciaram o código:

- Todos os CSVs usam encoding **latin-1** e separador **`;`**.
- O cabeçalho das multas diz `Data da Infração (DD/MM/AAAA)`, mas as datas vêm no formato **`AAAA-MM-DD`**. O código aceita os dois formatos.
- O campo `Qtd Infrações` é sempre 1, então cada linha corresponde a uma infração.
- Os cabeçalhos são idênticos em todos os anos.

### Do v1 para o v2

No v1, o arquivo `src/etl/pipeline_etl.py`, que já foi removido, fazia tudo com pandas na memória. Ele lia todos os CSVs, tratava os dados e sobrescrevia tabelas soltas no banco (`acidentes_carnaval`, `multas_carnaval`, `multas_normal`).

O v2 troca isso por uma **arquitetura medalhão** (bronze → silver → gold) num Postgres:

- **O Python só baixa e carrega os dados brutos.** Toda a transformação é feita em SQL, dentro do banco.
- **Cada etapa pode ser rodada de novo sem efeitos colaterais.** Um arquivo que já foi carregado não é carregado outra vez, e as camadas silver e gold são reconstruídas a cada execução.
- **As datas do Carnaval ficam num único lugar**, a tabela `silver.feriados`.

---

## 2. Visão geral do fluxo

```mermaid
flowchart LR
    GD[(Google Drive<br/>dados da PRF)] -->|download.py| RAW[data/raw<br/>zip + csv]
    RAW -->|carga_bronze.py| B[(bronze<br/>texto bruto)]
    B -->|01_ e 02_*.sql| S[(silver<br/>tipado + flag carnaval)]
    S -->|03_gold.sql| G[(gold<br/>métricas prontas)]
    G --> A[análises / notebooks]
```

Quem coordena tudo é o [src/flows/pipeline.py](../src/flows/pipeline.py), chamado pelo [src/main.py](../src/main.py):

```
main.py
 └─ rodar_pipeline(engine)
     ├─ 1. baixar_dados()          → lista de CSVs validados
     ├─ 2. carregar_bronze(csv)    → para cada CSV
     └─ 3. rodar_transformacoes()  → sql/transform/*.sql, em ordem alfabética
```

---

## 3. Responsabilidade de cada camada

### 3.0 Infraestrutura: o banco

| Arquivo | O que faz |
|---|---|
| [docker-compose.yml](../docker-compose.yml) | Sobe o Postgres 16. As credenciais vêm do `.env`. O volume `pg_data` guarda os dados. |
| [.env.example](../.env.example) | Modelo das variáveis: `POSTGRES_*` e `DB_CONNECTION_STRING`. |
| [sql/init/01_schemas.sql](../sql/init/01_schemas.sql) | Cria os schemas `bronze`, `silver` e `gold`, a tabela de controle de ingestão e a tabela `silver.feriados` com as datas do Carnaval. |

> ⚠️ O Postgres só roda os scripts de `sql/init/` **quando o volume está vazio**, ou seja, na primeira vez que o banco sobe. Por isso esse arquivo cria apenas a estrutura, e nunca algo que dependa de dados. Para rodar o init de novo, use `docker compose down -v`, que **apaga todos os dados do banco**.

### 3.1 Extração (Python): fonte → `data/raw`

**Arquivo:** [src/extract/download.py](../src/extract/download.py). **Configuração:** [config/fontes.yaml](../config/fontes.yaml), que guarda o ID do Google Drive de cada conjunto e ano.

**Responsabilidade:** colocar os zips corretos em `data/raw/<conjunto>/zip/`, sem alterar o conteúdo deles. **Nenhum CSV é extraído para o disco:** o zip é a cópia bruta oficial (0,8 GB, contra 6 GB dos CSVs extraídos), e tudo é lido direto de dentro dele.

| Função | O que faz | Por quê |
|---|---|---|
| `baixar_arquivo` | Baixa o zip com o `gdown`, gravando primeiro como `.part` e renomeando no final. Se o arquivo já existe, não baixa de novo. | Um download interrompido nunca deixa um zip pela metade com o nome final. |
| `calcular_sha256` | Calcula o hash do zip, lendo em blocos de 1 MB. | O hash é a "impressão digital" usada pela bronze para saber se o arquivo mudou. |
| `listar_csvs` | Lista os `.csv` de dentro do zip, lendo só o índice dele, sem descompactar nada. | |
| `validar_ano` | Lê 1.000 linhas de dentro do zip e confere se o ano mais frequente é o ano esperado. | A página da PRF já teve links trocados entre anos. Isso barra o arquivo errado antes de ele entrar no banco. |
| `baixar_dados` | Coordena as funções acima e devolve uma lista com `{dataset, ano, zip, membro, sha256}`. O `membro` é o nome do CSV dentro do zip. | |

O hash é do **zip**, não de cada CSV. Se um único CSV de dentro do zip mudar, todos os CSVs daquele zip são carregados de novo.

### 3.2 Bronze: cópia fiel da fonte

**Arquivo:** [src/load/carga_bronze.py](../src/load/carga_bronze.py). **Tabelas:** `bronze.acidentes`, `bronze.multas`, `bronze.multas_descricoes` e `bronze.controle_ingestao`.

**Responsabilidade:** guardar os dados **como vieram**. As colunas mantêm os nomes originais, todas são do tipo texto (`dtype=str`) e nenhuma linha é filtrada. Se uma regra da silver estiver errada, dá para corrigir e reprocessar sem baixar nada de novo.

**Exceção consciente, nas multas:** são 24,8 milhões de linhas e o disco é limitado. Por isso a `bronze.multas` guarda só as **12 colunas que a silver usa**, das 25 que existem (o `usecols` do `read_csv`). A cópia completa continua disponível no zip, protegida pelo hash.

A maior coluna, a `Descrição Abreviada Infração` (~65 bytes por linha, ou ~1,6 GB no total), também fica fora. Ela só repete o que o código da infração já diz. Em vez dela, a carga **conta** quantas vezes cada par código e descrição aparece em cada arquivo, e grava essas contagens em `bronze.multas_descricoes` (algumas centenas de linhas por arquivo). Na silver, isso vira uma tabela com uma descrição por código.

Fluxo de `carregar_bronze`, que roda **numa única transação por arquivo**:

1. Rejeita qualquer conjunto fora de `{"acidentes", "multas"}`, porque esse nome entra direto no SQL.
2. Consulta `controle_ingestao`. Se o arquivo já foi carregado com o mesmo hash, pula.
3. Se as tabelas já existem, apaga as linhas daquele arquivo (`WHERE _arquivo = ...`) na bronze e, nas multas, também em `multas_descricoes`. Assim, recarregar um arquivo nunca duplica dados.
4. Lê o CSV de dentro do zip, em blocos de 100 mil linhas e só com as colunas definidas em `COLUNAS_BRONZE`. Grava cada bloco com `COPY ... FROM STDIN`: o bloco é convertido em CSV na memória (`io.StringIO`) e enviado pelo cursor do `psycopg`, dentro da mesma transação. Antes do primeiro bloco, a tabela é criada com `CREATE TABLE IF NOT EXISTS`, todas as colunas como texto. As contagens de `multas_descricoes`, que são poucas linhas, continuam com `to_sql`.
5. Acrescenta duas colunas de rastreio: `_arquivo` (de qual arquivo a linha veio) e `_ano_fonte`.
6. Nas multas, grava as contagens de descrição do arquivo em `bronze.multas_descricoes`.
7. Registra o arquivo, o hash e o número de linhas em `controle_ingestao`.

Como tudo acontece numa transação, uma falha no meio de um arquivo desfaz a carga inteira dele. Não sobra arquivo carregado pela metade.

### 3.3 Silver: dados limpos e tipados

**Arquivos:** [sql/transform/01_silver_acidentes.sql](../sql/transform/01_silver_acidentes.sql) e [02_silver_multas.sql](../sql/transform/02_silver_multas.sql). **Tabelas:** `silver.acidentes`, `silver.multas`, `silver.infracoes` e `silver.feriados`, esta criada no init.

**Responsabilidade:** transformar o texto bruto em dados confiáveis. Cada linha continua representando um acidente ou uma infração; nada é agregado nesta camada.

**Fato e dimensão nas multas:** a `silver.multas` guarda só o `codigo_infracao`. A descrição fica em `silver.infracoes`, com **uma linha por código** (391 códigos). Quem precisa do texto faz um `JOIN` pelo código. Na fonte, 55 códigos aparecem com mais de uma grafia, como `s/` e `sem`, ou com e sem ponto final. A regra é ficar com **a descrição mais frequente** daquele código, somando todos os arquivos.

- **Tipos:** as datas viram `DATE`, aceitando `AAAA-MM-DD` e `DD/MM/AAAA`. O horário vira `TIME`. Contagens viram `INT`. O km, a latitude e a longitude viram `NUMERIC`, com a vírgula trocada por ponto.
- **Nomes:** as colunas de multas ganham nomes simples. Por exemplo, `"Data da Infração (DD/MM/AAAA)"` vira `data`.
- **Colunas derivadas:**
  - `ano`;
  - `eh_carnaval`: verdadeiro quando a data cai em algum período de `silver.feriados`;
  - `com_abordagem` (só nas multas): verdadeiro quando `Indicador de Abordagem = 'C'`. ⚠️ Estou supondo que `C` significa "com abordagem" e `S` significa "sem abordagem". Isso precisa ser confirmado no dicionário de dados da PRF.
- **Integridade:** registros sem ID ou sem data são descartados. `silver.acidentes` tem chave primária em `id`. As duas tabelas têm índice em `data`.
- **Reconstrução:** cada execução faz `DROP TABLE` e `CREATE TABLE ... AS SELECT`. A silver é sempre derivada da bronze inteira e nunca é atualizada aos poucos.

### 3.4 Gold: respostas de negócio

**Arquivo:** [sql/transform/03_gold.sql](../sql/transform/03_gold.sql).

**Responsabilidade:** agregar os dados no formato das perguntas, para que as análises só precisem de um `SELECT`.

| Tabela | Uma linha por | Responde |
|---|---|---|
| `gold.acidentes_diario` | dia (todos os dias de 2023 a 2025) | Série diária de acidentes, acidentes com morte, mortos e feridos. |
| `gold.multas_diario` | dia **com dados** | Série diária de infrações e de infrações com abordagem. |
| `gold.resumo_carnaval` | ano, mais uma linha consolidada `2023-2025` | Pergunta 1: média diária no Carnaval comparada com as duas bases abaixo, para acidentes, mortos e infrações. |
| `gold.causas_carnaval` | causa de acidente | Pergunta 2: taxa diária no Carnaval contra o resto do ano, variação % e participação no total. |
| `gold.infracoes_carnaval` | código de infração | Pergunta 3: quais infrações a PRF autua mais no Carnaval. A descrição vem de `silver.infracoes`. |

**As duas bases de comparação** do `resumo_carnaval`:

- **Resto do ano:** todos os dias do mesmo ano fora do Carnaval. É o método descrito no README.
- **Janela:** as 4 semanas antes e as 4 semanas depois do Carnaval, no mesmo ano. Ela compensa a sazonalidade e a tendência de alta das multas, que quase dobraram entre 2023 e 2025. Sem a janela, um Carnaval de 2025 seria comparado com uma média puxada para baixo pelos meses mais fracos.

**Regras das médias:**

- Média diária = total dividido pelo número de dias.
- Nos acidentes, a série diária é gerada com `generate_series`. Um dia sem nenhum acidente entra com zero, em vez de sumir da conta.
- Nas multas, só entram **dias que têm dados**. Assim, a ausência de junho de 2024 não puxa a média para baixo.

---

## 4. Roteiro de leitura do código

Leia nesta ordem, que é a mesma ordem em que os dados percorrem o pipeline:

1. **[docker-compose.yml](../docker-compose.yml) e [.env.example](../.env.example):** o ambiente.
2. **[sql/init/01_schemas.sql](../sql/init/01_schemas.sql):** a estrutura que existe antes de qualquer dado.
3. **[src/main.py](../src/main.py):** o ponto de entrada. É curto: configura o log, lê a URL do banco e chama o pipeline.
4. **[src/flows/pipeline.py](../src/flows/pipeline.py):** as três etapas. Repare como `executar_sql` roda um arquivo `.sql` inteiro de uma vez.
5. **[config/fontes.yaml](../config/fontes.yaml) e [src/extract/download.py](../src/extract/download.py):** comece por `baixar_dados`, no fim do arquivo, e depois desça para as funções que ela chama.
6. **[src/load/carga_bronze.py](../src/load/carga_bronze.py):** acompanhe os seis passos da seção 3.2.
7. **[sql/transform/01_silver_acidentes.sql](../sql/transform/01_silver_acidentes.sql) e [02_silver_multas.sql](../sql/transform/02_silver_multas.sql):** compare cada coluna com o CSV original.
8. **[sql/transform/03_gold.sql](../sql/transform/03_gold.sql):** leia primeiro as séries diárias e depois o `resumo_carnaval`. Dois recursos do Postgres aparecem aqui: `FILTER (WHERE ...)` e `GROUPING SETS`.

Dica: depois de rodar o pipeline, faça um `SELECT * ... LIMIT 10` em cada tabela, de `bronze` até `gold`, para ver a mesma informação mudando de forma.

### Conceitos SQL usados

| Recurso | Onde | Para que serve |
|---|---|---|
| `CROSS JOIN LATERAL (SELECT ... AS data)` | silver | Calcula a data convertida uma vez e reaproveita em várias colunas. |
| `EXISTS (SELECT 1 FROM silver.feriados ...)` | silver e gold | Define a flag `eh_carnaval` sem repetir as datas no código. |
| `COUNT(*) FILTER (WHERE eh_carnaval)` | gold | Faz várias contagens condicionais numa única consulta. |
| `GROUPING SETS ((ano), ())` | gold | Gera a linha de cada ano e a linha consolidada na mesma consulta. |
| `NULLIF(x, 0)` | gold | Evita divisão por zero, devolvendo `NULL`. |
| `SUM(...) OVER ()` | gold | Calcula o total geral para a participação %. |

---

## 5. Decisões de projeto

| Decisão | Motivo |
|---|---|
| A transformação é feita em SQL, não em pandas. | As 24,8 milhões de linhas de multas não cabem com folga na memória. O banco processa o volume todo sem carregá-lo no Python. |
| A bronze guarda tudo como texto. | A carga nunca falha por causa de tipo. A interpretação dos dados fica concentrada na silver, onde é fácil de corrigir. |
| A ingestão é controlada por hash. | Rodar o pipeline de novo só carrega o que mudou. |
| A silver e a gold são reconstruídas do zero a cada execução. | É mais simples e evita inconsistências entre execuções. Com este volume de dados, o custo é aceitável. |
| A transformação fica fora do `sql/init`. | O init roda antes de existirem dados na bronze. |
| Os arquivos de transformação têm prefixo numérico (`01_`, `02_`, `03_`). | A gold depende da silver, e a ordem alfabética garante que a silver rode antes. |

---

## 6. Estado atual

| Parte | Situação |
|---|---|
| Init, extração, bronze, silver, gold e orquestrador | Prontos, commitados e rodados com os dados completos: 213 mil acidentes e 24,8 milhões de multas. |
| Execução | O pipeline roda num contêiner Python no compose (`docker compose run --rm pipeline`). |
| Volume das multas | Resolvido: leitura direta dos zips, bronze só com as colunas usadas, descrições numa tabela à parte e carga com `COPY`. A carga das multas leva cerca de 9 minutos. |
| Análises | O [notebook](../notebooks/01_carnaval_nas_rodovias.ipynb) lê apenas a gold. As análises e os notebooks do v1 foram removidos. |
| README | Atualizado com resultados, arquitetura e instruções de execução. |
| Testes | Ainda não existem. |
