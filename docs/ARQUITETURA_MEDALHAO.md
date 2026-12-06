# Arquitetura medalhão: o que é e por que usamos neste projeto

> Este documento explica o conceito. Para ver como ele foi implementado no código, arquivo por arquivo, leia o [ARQUITETURA.md](ARQUITETURA.md).

## 1. A ideia em uma frase

**Os dados passam por camadas, e cada camada tem um nível de qualidade maior que a anterior.** A primeira guarda o dado como ele chegou. A do meio guarda o dado limpo. A última guarda o dado pronto para responder perguntas.

Os nomes das camadas vêm das medalhas olímpicas:

| Camada | Medalha | Em uma palavra | Pergunta que ela responde |
|---|---|---|---|
| **Bronze** | 🥉 | *Bruto* | "O que exatamente a fonte me entregou?" |
| **Silver** | 🥈 | *Confiável* | "Qual é o dado correto, com tipos e regras aplicados?" |
| **Gold** | 🥇 | *Útil* | "Qual é a resposta para a pergunta de negócio?" |

O nome "medalhão" foi popularizado pela Databricks, no contexto de *lakehouses*. A ideia é mais antiga: separar a área onde o dado é recebido, a área onde ele é tratado e a área de onde ele é consumido é uma prática clássica de data warehouse. O medalhão só deu nomes simples e padronizados a essas etapas.

---

## 2. Uma analogia: a cozinha de um restaurante

| Cozinha | Medalhão | Neste projeto |
|---|---|---|
| **Recebimento:** as caixas do fornecedor são guardadas como chegaram, com a nota fiscal. Se algo der errado depois, dá para conferir o que veio. | Bronze | Os CSVs da PRF são gravados sem alteração, com o nome do arquivo de origem em cada linha. |
| **Pré-preparo:** os ingredientes são lavados, descascados, porcionados e etiquetados. Qualquer cozinheiro pode usá-los. | Silver | As datas viram datas e os números viram números. Cada registro ganha a marcação "é Carnaval?". |
| **Prato:** os ingredientes são combinados conforme o pedido do cliente. | Gold | As tabelas com a média diária no Carnaval, a variação % e as causas principais. |

Dois pontos importantes da analogia:

- **Nenhum cozinheiro descasca batata dentro do prato.** Cada etapa tem uma responsabilidade.
- **Se o prato sair errado, ninguém precisa ligar para o fornecedor.** Basta voltar ao pré-preparo, porque a matéria-prima continua guardada.

---

## 3. As camadas em detalhe

### 🥉 Bronze: "guarde tudo, não interprete nada"

**Regras:**
- O dado é guardado **como veio**: com os mesmos nomes de coluna, os mesmos valores e até os mesmos erros.
- Todas as colunas são do tipo **texto**. Converter tipos já seria interpretar o dado, e interpretar é papel da silver.
- Cada linha recebe **metadados de rastreio**: de onde veio e quando entrou.
- A bronze **acumula** dados. Ela não é reconstruída a partir de outra camada, porque ela é a origem de todas as outras.

**Por que guardar o dado "sujo"?** Porque um erro de interpretação descoberto amanhã pode ser corrigido sem baixar a fonte de novo. A fonte pode até ter mudado ou saído do ar.

**Neste projeto:** as tabelas `bronze.acidentes` e `bronze.multas`, com as colunas `_arquivo` e `_ano_fonte`, e a tabela `bronze.controle_ingestao`, que registra quais arquivos já entraram e com qual hash.

### 🥈 Silver: "uma única versão do dado, confiável"

**Regras:**
- **Tipos corretos:** data é `DATE`, número é `NUMERIC` ou `INT`.
- **Padronização:** nomes de coluna limpos, a vírgula decimal virando ponto, formatos de data unificados.
- **Qualidade:** registros inválidos são descartados (sem ID, sem data) e chaves primárias são definidas.
- **Enriquecimento simples:** atributos que dizem algo sobre o próprio registro, como "este acidente foi no Carnaval?".
- **A granularidade não muda.** Uma linha continua sendo um acidente ou uma infração. A silver ainda não agrega nada.

**Por que não agregar já na silver?** Porque a silver é a base compartilhada por todas as análises. Uma pergunta nova, como "acidentes por UF", sai da silver sem tocar nas outras tabelas.

**Neste projeto:** `silver.acidentes`, `silver.multas` e `silver.feriados`.

### 🥇 Gold: "a resposta pronta"

**Regras:**
- A gold é **orientada à pergunta, não à fonte**: cada tabela existe porque alguém precisa dela.
- Aqui ficam as **agregações e as métricas de negócio**, como média diária e variação %.
- A gold pode **cruzar fontes**. Neste projeto, ela junta acidentes e multas no mesmo resumo.
- Quem consome a gold (notebook, dashboard ou relatório) deve precisar só de um `SELECT`, sem regra nenhuma.

**Neste projeto:** `gold.resumo_carnaval` responde a pergunta 1, `gold.causas_carnaval` a pergunta 2 e `gold.infracoes_carnaval` a pergunta 3. As tabelas `gold.acidentes_diario` e `gold.multas_diario` são as séries que servem de base para as outras.

---

## 4. Exemplo: um acidente atravessando as camadas

Este é um registro real do arquivo `datatran2024.csv`.

**No CSV**, com latin-1, separador `;` e vírgula decimal:
```
"571789";"2024-01-01";"segunda-feira";"03:56:00";"ES";"101";"38";...;"Ultrapassagem Indevida";...;"0";"1";...;"-18,48261";"-39,92379";...
```

**Na bronze**, tudo é texto, idêntico à fonte, mais o rastreio:

| id | data_inversa | horario | br | km | causa_acidente | mortos | feridos_graves | latitude | _arquivo | _ano_fonte |
|---|---|---|---|---|---|---|---|---|---|---|
| `'571789'` | `'2024-01-01'` | `'03:56:00'` | `'101'` | `'38'` | `'Ultrapassagem Indevida'` | `'0'` | `'1'` | `'-18,48261'` | `'datatran2024.csv'` | `2024` |

**Na silver**, os tipos estão corretos e há colunas derivadas:

| id (BIGINT) | data (DATE) | ano | eh_carnaval | horario (TIME) | br (INT) | km (NUMERIC) | mortos (INT) | feridos_graves (INT) | latitude (NUMERIC) |
|---|---|---|---|---|---|---|---|---|---|
| 571789 | 2024-01-01 | 2024 | **false** | 03:56:00 | 101 | 38 | 0 | 1 | -18.48261 |

Aqui as datas já podem ser comparadas, as contas já podem ser feitas e a latitude já é um número. A flag `eh_carnaval` é falsa porque 1º de janeiro de 2024 fica fora do período de 9 a 14 de fevereiro de 2024, que está em `silver.feriados`.

**Na gold**, o registro deixa de aparecer sozinho e vira parte de uma contagem:

- Em `gold.acidentes_diario`, ele soma 1 na linha do dia `2024-01-01`.
- Em `gold.resumo_carnaval`, esse dia entra na média do **resto do ano** de 2024.
- Em `gold.causas_carnaval`, ele conta para a causa *Ultrapassagem Indevida*, na coluna "resto".

O mesmo fato existe nas três camadas, cada vez num formato adequado a um uso diferente.

---

## 5. Por que o medalhão foi escolhido para este projeto

A escolha não foi por moda. Cada característica dos dados da PRF e cada problema do v1 tem uma resposta direta na arquitetura.

### 5.1 A fonte é "suja" e engana

Os dados da PRF têm armadilhas reais, todas encontradas neste projeto:

| Armadilha | Onde o medalhão resolve |
|---|---|
| O cabeçalho diz `DD/MM/AAAA`, mas as datas vêm como `AAAA-MM-DD`. | A bronze guarda o texto. A silver trata os dois formatos. Se a PRF mudar o formato no ano que vem, só a silver muda. |
| Os arquivos vêm em latin-1 e com vírgula decimal (`-18,48261`). | O texto original fica na bronze e a conversão acontece na silver. |
| A página da PRF já teve links de anos trocados. | A validação acontece antes da bronze, então um arquivo errado nunca entra. |
| Não há dados de junho de 2024 nas multas. | A gold calcula médias só com os dias que têm dados, e essa regra fica num único lugar. |

Sem camadas, cada uma dessas correções ficaria espalhada pelo código de análise.

### 5.2 O volume de dados exige processar no banco

São **24,8 milhões de linhas de multas**, cerca de 6 GB de CSV. No v1, o pandas carregava esses dados na memória a cada execução. No medalhão:

- o Python só **move** os arquivos para a bronze, em blocos de 100 mil linhas;
- todo o trabalho pesado (tipagem, filtros, agregações) é feito **em SQL, dentro do Postgres**, que foi feito para isso.

### 5.3 Reprocessar sem baixar de novo

Algumas definições deste projeto podem mudar:

- *"O Carnaval vai de sexta a quarta ou de sábado a terça?"*
- *"A janela de comparação deve ter 4 ou 6 semanas?"*
- *"O que conta como acidente grave?"*

Com a bronze preservada, **mudar uma regra é editar um `.sql` e rodar de novo**. Não é preciso baixar 6 GB nem fazer uma nova carga lenta. A silver e a gold são reconstruídas do zero a cada execução, então o resultado sempre reflete as regras atuais.

### 5.4 Uma fonte da verdade para as regras

No v1, as datas do Carnaval estavam escritas **em três lugares no código Python**:
- no `adicionar_colunas`;
- duas vezes no `extrair_dados_multas`, uma em cada ramo do `if`.

Se você corrigisse um e esquecesse os outros, acidentes e multas usariam períodos diferentes, e a comparação entre eles ficaria errada sem ninguém perceber.

No medalhão, essas datas vivem em **`silver.feriados`**, e tudo o que precisa delas consulta essa tabela.

### 5.5 Auditoria: "de onde veio esse número?"

Se a gold mostrar um valor estranho, dá para percorrer o caminho de volta:

```
gold.resumo_carnaval  →  gold.acidentes_diario  →  silver.acidentes  →  bronze.acidentes (_arquivo)  →  CSV original
```

Para um projeto que pretende afirmar algo sobre a atuação da PRF, poder **provar** de onde veio cada número é essencial.

### 5.6 Novas perguntas sem retrabalho

O README faz três perguntas, mas outras vão surgir: por UF, por horário, por tipo de veículo. Todas saem da **silver**, que já está limpa. Uma pergunta nova vira uma tabela nova na gold, sem mexer na extração nem na limpeza.

### Resumo: o v1 comparado com o v2

| Aspecto | v1 (script único em pandas) | v2 (medalhão) |
|---|---|---|
| Onde está o dado bruto | Em lugar nenhum; era transformado na memória e descartado. | Na bronze, preservado e rastreável. |
| Mudar uma regra | Rodar tudo de novo, inclusive a leitura dos 6 GB. | Editar o SQL e reconstruir a silver e a gold. |
| Datas do Carnaval | Em 3 lugares no código. | Em uma tabela. |
| Resultado no banco | Tabelas sobrescritas (`replace`), sem histórico. | Camadas com papéis definidos. |
| Memória | Limitada pelo pandas. | O banco processa o volume. |
| Recarregar um arquivo | Não havia controle. | É pulado se o hash não mudou. |

---

## 6. Os custos, sem esconder

O medalhão também tem desvantagens, e elas aparecem neste projeto:

| Custo | Como aparece aqui | Como lidamos |
|---|---|---|
| **Armazenamento duplicado**: o mesmo dado existe em mais de uma camada. | As multas completas na bronze e na silver devem passar de 12 GB, e o disco tem 11 GB livres. | Deixar a bronze de multas mais enxuta, guardando só as colunas usadas. É um desvio consciente da regra "guarde tudo", feito por limitação de hardware. |
| **Tempo de processamento**: reconstruir a silver a cada execução. | A silver de multas leva cerca de 6 minutos para 4 milhões de linhas. | É aceitável para um pipeline que roda raramente. Se virar problema, dá para passar para uma carga incremental. |
| **Mais arquivos e mais conceitos** do que num script único. | São 3 schemas, 3 arquivos de SQL e um orquestrador. | Esta documentação existe para isso. |

**Quando o medalhão seria exagero?** Numa análise pontual com um CSV pequeno, limpo e que nunca vai mudar. Não é o caso aqui: são várias fontes, um volume grande, dados sujos e regras que ainda estão em discussão.

---

## 7. Regras práticas: em qual camada isso vai?

Quando aparecer uma tarefa nova, use esta tabela para decidir onde ela entra:

| Tarefa | Camada |
|---|---|
| Ler um arquivo novo da PRF | Bronze |
| Registrar de qual arquivo veio cada linha | Bronze |
| Converter texto em data ou número | Silver |
| Descartar registros sem ID | Silver |
| Renomear `"Município"` para `municipio` | Silver |
| Marcar se um registro é do Carnaval | Silver |
| Contar acidentes por dia | Gold |
| Calcular uma variação % | Gold |
| Juntar acidentes e multas numa mesma tabela | Gold |
| Fazer um gráfico | **Nenhuma**: isso é consumo, e lê da gold. |

**Erros comuns:**
- ❌ Converter tipos na bronze. Se a conversão falhar, o dado bruto se perde.
- ❌ Agregar na silver. Isso tira o detalhe de que outras análises vão precisar.
- ❌ Colocar regra de negócio no notebook. A regra fica escondida e não é reaproveitada; o lugar dela é a gold.
- ❌ Uma camada ler duas camadas acima, por exemplo a gold ler direto da bronze. Isso pula a limpeza.

---

## 8. Teste seu entendimento

1. A PRF publica o CSV de 2026 com a data no formato `DD-MM-AAAA`, com hífen. Qual arquivo você altera?
2. Você quer saber quantos acidentes com morte aconteceram em cada UF durante o Carnaval. Em qual camada você cria a tabela, e a partir de qual camada ela lê?
3. Por que `silver.feriados` fica na silver, e não na gold?
4. Se você apagar o schema `gold` inteiro, o que você perde e como recupera?

<details>
<summary>Respostas</summary>

1. **O `01_silver_acidentes.sql`**, acrescentando o novo formato ao `CASE` que converte a data. A bronze não muda, porque continua guardando o texto.
2. **Na gold**, lendo de `silver.acidentes`. Ela já tem `uf`, `mortos` e `eh_carnaval`.
3. Porque é um **dado de referência limpo**, usado para enriquecer registros da silver (a flag `eh_carnaval`). Não é uma resposta de negócio.
4. Você perde só tabelas derivadas. Rodando o `03_gold.sql` de novo, elas voltam, porque a gold é inteiramente reconstruída a partir da silver.

</details>

---

## Glossário

| Termo | Significado |
|---|---|
| **Granularidade** | O que uma linha representa: um acidente, um dia, um ano. |
| **Idempotência** | Rodar uma etapa duas vezes dá o mesmo resultado que rodar uma vez. |
| **Ingestão** | O ato de trazer o dado da fonte para dentro do sistema, ou seja, para a bronze. |
| **Linhagem** (*lineage*) | O caminho que um dado percorreu da fonte até o resultado final. |
| **Schema** | No Postgres, uma "pasta" de tabelas. Aqui há um schema por camada. |
| **ELT** | *Extract, Load, Transform*: carrega o bruto primeiro e transforma dentro do banco. É o que o v2 faz. O v1 fazia ETL, transformando antes de carregar. |
