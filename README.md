# Trabalho final GDBD: Data Lake do meu clube

Disciplina: Gerenciamento de Dados (GDBD)
Professor: Bernardo Botelho Antunes da Costa

Integrantes: Severino Henrique de Araújo Neto (2025000675), Laura Silva Soares de Melo (2025000450), Tiago Roberto Cavalcanti Pimentel (2025000437), Mateus Albuquerque Falcão (2025000741)

Clube: Nottingham Forest FC

## Arquitetura

Usamos a conta AWS do grupo na região us-east-1, com um bucket só
(`s3://gdbd-forest-laura-1213/`) e o database `futebol` no Glue Data Catalog. As três
camadas ficaram em pastas separadas do bucket:

- **raw**: `s3://gdbd-forest-laura-1213/raw/jogos/jogos.csv`. É o CSV dos 380 jogos, gerado
  a partir do JSON do openfootball do mesmo jeito do Lab 01. Tabela
  `futebol.jogos_raw`, criada com DDL no Athena (CREATE EXTERNAL TABLE).
- **clean**: `s3://gdbd-forest-laura-1213/clean/jogos_clean/`. Parquet, sem partição.
  Tabela `futebol.jogos_clean`, criada com CTAS no Athena.
- **curated**: `s3://gdbd-forest-laura-1213/curated/jogos_curated/`. Parquet particionado
  por `year` e `month` (pastas `year=2024/month=12/` etc.). Tabela
  `futebol.jogos_curated`, criada com CTAS no Athena. Tem 38 linhas, uma
  por jogo do Nottingham Forest FC, divididas em 10 partições.

Fluxo: JSON -> CSV no S3 (raw) -> CTAS (clean) -> CTAS (curated) -> consultas no
Athena. Os resultados das consultas do Athena foram salvos em
`s3://gdbd-forest-laura-1213/athena-results/`.

Colunas da curated: `data`, `adversario`, `casa` (true quando o clube é
mandante), `gols_pro`, `gols_contra`, `pontos`, e as partições `year` e `month`.

Todas as consultas estão no `consultas.sql` na ordem em que rodamos. Ele começa
apagando as tabelas (DROP TABLE IF EXISTS), então dá para refazer tudo do zero.

## Decisões

**CTAS em vez de Glue Job.** Os dados são pequenos (380 linhas, menos de 30 KB)
e tudo o que precisávamos fazer cabia em SQL: converter tipos, filtrar, juntar
mandante e visitante e calcular pontos. Um Glue Job ia subir um ambiente Spark
para isso, demora alguns minutos para iniciar e cobra por DPU, além de exigir
um script PySpark. O CTAS rodou em segundos, cobra só pelo dado lido e já
registra a tabela no catálogo. Também evitamos o problema de conta nova com o
Glue bloqueado, que foi comentado em aula. Para um volume grande ou uma
transformação que não dá para fazer em SQL, o Glue Job seria a melhor escolha.

**DDL em vez de Crawler.** Como já sabíamos as 5 colunas do CSV, preferimos
escrever a tabela na mão. Assim o esquema fica no `consultas.sql` e não
dependemos do Crawler adivinhar os tipos.

**Raw só com string.** Deixamos todas as colunas da raw como texto, para ela
guardar o dado do jeito que chegou. A conversão de tipos só acontece na clean.

**Parquet.** Escolhemos Parquet na clean e na curated porque é um formato
colunar e comprimido: o Athena lê só as colunas que a consulta usa. Como o
Athena cobra por dado lido, isso deixa a consulta mais barata e mais rápida.

**Partição por year e month.** As perguntas e a medição filtram por mês, então
particionar por mês permite ao Athena ler só a pasta do período pedido.
Partição por dia geraria muitos arquivos pequenos para pouquíssimos dados, e
partição por clube não faz sentido porque a curated só tem o nosso clube. No
CTAS, `year` e `month` precisam ser as últimas colunas do SELECT.

**Visão do clube.** Na curated, cada linha é um jogo do Nottingham Forest FC do ponto de
vista dele. Como o clube às vezes joga em casa e às vezes fora, fizemos um
UNION ALL das duas situações, invertendo gols pró e contra quando ele é
visitante. Os pontos já ficam calculados na tabela, e as consultas das
perguntas ficaram bem mais simples.

## Comparação CSV x Parquet

Para comparar, usamos a mesma pergunta nas duas tabelas: quantos pontos o
Nottingham Forest FC fez em dezembro de 2024. As duas consultas deram 15 pontos.
Na raw tivemos que filtrar o clube e a data e calcular os pontos a partir do
texto do CSV. Na curated bastou filtrar `year = 2024 AND month = 12` e somar a
coluna `pontos`.

| Tabela | Formato | Particionada? | Data scanned |
|---|---|---|---|
| jogos_raw | CSV | não | 19092 bytes (18,6 KB) |
| jogos_curated | Parquet | sim (`year`, `month`) | 97 bytes (0,09 KB) |

IDs das consultas no Athena: CSV `6c9597ef-ff97-4698-87fd-98d9585d7d27`, Parquet `efdf0f11-3423-4146-8ed5-cd946028fbea`.

A consulta na curated leu cerca de 99,5% menos dados (197 vezes
menos).

A diferença vem principalmente de duas coisas. A primeira é o particionamento:
como a curated está separada em pastas por ano e mês, o Athena só abre a pasta
de dezembro de 2024 e ignora as outras (partition pruning). A raw não tem
partição, então ele precisa ler o CSV inteiro para descobrir quais jogos são de
dezembro. A segunda é a leitura colunar: no CSV cada linha tem todas as colunas
juntas, então o Athena lê tudo. No Parquet as colunas ficam separadas, e ele lê
só a coluna `pontos`. A compressão do Parquet e o fato de a curated ter só os
jogos do nosso clube também reduzem o volume.

Com dados tão pequenos a economia em dinheiro é quase zero, até porque o Athena
cobra no mínimo 10 MB por consulta. Mas a proporção é a mesma em tabelas
grandes, e aí a diferença pesa no custo.

## Limpeza

No final apagamos:

- o bucket `gdbd-forest-laura-1213`, depois de esvaziar as pastas raw, clean, curated e
  athena-results;
- as tabelas `jogos_raw`, `jogos_clean` e `jogos_curated` do Glue Data Catalog;
- o database `futebol`.

Não criamos Glue Job nem Crawler, então não havia nada para apagar nessa parte.
O histórico de consultas do Athena não pode ser apagado, mas some sozinho depois
de 45 dias e não gera custo.
