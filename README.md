# O Carnaval muda o trânsito nas rodovias federais?

![Python](https://img.shields.io/badge/Python-3.13-blue)
![PostgreSQL](https://img.shields.io/badge/DB-PostgreSQL%2016-336791)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![Pandas](https://img.shields.io/badge/Lib-Pandas-150458)

Todo ano, o Carnaval coloca milhões de pessoas na estrada ao mesmo tempo, e a impressão comum é de que esse é um dos períodos mais perigosos para viajar. Este projeto testa essa impressão com os dados abertos da Polícia Rodoviária Federal (PRF) de 2023 a 2025: são 213 mil acidentes e 24,8 milhões de multas, organizados num pipeline de dados e analisados num notebook.

Esta é a segunda versão do projeto. Na primeira, concluí que os acidentes caíam cerca de 4% durante o Carnaval. Quando reconstruí o pipeline, após 9 meses da minha primeira tentativa, com mais controle sobre cada etapa e passei a comparar o Carnaval com as semanas ao redor dele, e não só com a média do ano, esse resultado não se confirmou.

## O que os dados mostram

Nos seis dias de Carnaval, de sexta-feira à Quarta-feira de Cinzas, as rodovias federais registram cerca de 9% mais acidentes por dia que nas quatro semanas antes e depois. As mortes, porém, ficam praticamente no mesmo nível. Na prática, cada acidente do Carnaval é menos letal: são 7,1 mortes a cada 100 acidentes, contra 7,9 nas semanas vizinhas.

![Variação de acidentes e mortes no Carnaval](docs/img/variacao_acidentes_mortes.png)

O gráfico também mostra por que a comparação importa. Contra o ano inteiro, o Carnaval parece ter 14% menos mortes. Só que o começo do ano já tem menos mortes nas estradas que a média, e quando a comparação é feita com as semanas próximas, essa queda quase desaparece.

O perfil dos acidentes também muda. Álcool, velocidade e sono ao volante passam de 14,1% para 17,0% das causas registradas. A PRF aplica 56% mais multas por dia, e entre as infrações que mais crescem estão ultrapassar pelo acostamento, recusar o teste do bafômetro e levar crianças e passageiros sem cinto.

![Infrações que mais crescem no Carnaval](docs/img/infracoes.png)

A análise completa, com as causas, a fiscalização e as limitações do estudo, está no [notebook](notebooks/01_carnaval_nas_rodovias.ipynb).

## Como o pipeline funciona

A PRF publica os dados em arquivos CSV compactados: um com uma linha por acidente e outro com uma linha por multa. O pipeline baixa esses arquivos, carrega tudo num PostgreSQL rodando no Docker e organiza os dados em três camadas, no padrão conhecido como arquitetura medalhão.

```
Google Drive (PRF) ──► data/raw/*.zip ──► bronze ──► silver ──► gold ──► notebook
```

A camada bronze guarda os dados como vieram da fonte, todos como texto. A silver converte datas e números, padroniza os nomes das colunas e marca quais dias são de Carnaval. A gold reúne as tabelas que respondem às perguntas da análise, com as médias por dia de cada período. O notebook lê apenas a gold.

Algumas escolhas vieram de problemas reais da fonte. A página da PRF já publicou arquivos com os anos trocados, então o pipeline confere o ano dos dados antes de carregar. Cada arquivo tem um hash registrado no banco, e o pipeline só recarrega o que mudou desde a última execução. E cada arquivo entra numa transação própria: se algo falhar no meio, nada fica carregado pela metade.

Os detalhes de cada camada estão em [docs/ARQUITETURA.md](docs/ARQUITETURA.md).

## Desempenho

A primeira carga completa das multas quase encheu o disco do notebook. Cada arquivo mensal levava cerca de dois minutos e meio para entrar no banco, e o conjunto inteiro ia passar de duas horas. Medindo para onde estavam indo o espaço e o tempo, quatro mudanças resolveram o problema:

| Mudança | Resultado |
|---|---|
| Ler os CSVs direto de dentro dos zips, sem extrair | 6 GB a menos no disco (os zips ocupam 0,8 GB) |
| Carregar na bronze só as 12 colunas que a análise usa, das 25 | Tabela de multas bem menor |
| Guardar a descrição de cada infração uma vez só, numa tabela à parte | Cerca de 1,6 GB a menos de texto repetido |
| Trocar o `INSERT` do pandas pelo `COPY` do PostgreSQL | Carga das multas em cerca de 9 minutos |

## Como rodar

É preciso ter Docker e Python 3.13.

```bash
cp .env.example .env              # depois, troque a senha no .env
docker compose up -d postgres
docker compose build pipeline
docker compose run --rm pipeline  # baixa os dados e monta bronze, silver e gold
```

Para abrir o notebook, crie um ambiente virtual e instale as dependências:

```bash
python -m venv .venv
.venv\Scripts\activate            # no Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt -r requirements-analise.txt
```

## Estrutura

```
prf-acidentes-carnaval/
├── config/fontes.yaml          # endereço dos arquivos de cada ano
├── sql/
│   ├── init/01_schemas.sql     # schemas, controle de carga e datas do Carnaval
│   └── transform/              # silver e gold
├── src/
│   ├── extract/download.py     # download, hash e conferência do ano
│   ├── load/carga_bronze.py    # carga na bronze
│   └── flows/pipeline.py       # ordem das etapas
├── notebooks/                  # análise
└── docs/                       # documentação e gráficos
```

## Fonte

[Dados abertos da Polícia Rodoviária Federal](https://www.gov.br/prf/pt-br/acesso-a-informacao/dados-abertos): acidentes agrupados por ocorrência e infrações, de 2023 a 2025.
