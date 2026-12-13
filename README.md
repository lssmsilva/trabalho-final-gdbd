# Trabalho final GDBD: Data Lake do Nottingham Forest FC

Disciplina: Gerenciamento de Dados para Big Data (GDBD)
Professor: Bernardo Botelho Antunes da Costa

Integrantes: Severino Henrique de Araújo Neto (2025000675), Laura Silva Soares de Melo (2025000450), Tiago Roberto Cavalcanti Pimentel (2025000437), Mateus Albuquerque Falcão (2025000741)

Clube: Nottingham Forest FC (definido pela matrícula do primeiro integrante, 2025000675)

Observação: o grupo tem 4 integrantes, com autorização do professor. O corretor `trabalho.py validar` aceita 1 a 3 nomes no `entrega.json`, então ele aponta esse único item; todos os outros passaram.

## Arquitetura

Tudo rodou na conta AWS da Laura, na região us-east-1, com um único bucket:
`s3://gdbd-forest-laura-1213/`. O catálogo é um database `futebol` no Glue Data
Catalog, com uma tabela por camada.

| Camada | Caminho no S3 | Formato | Tabela | Quem criou |
|---|---|---|---|---|
| raw | `raw/jogos/jogos.csv` | CSV, 5 colunas, tudo texto | `futebol.jogos_raw` | DDL (`CREATE EXTERNAL TABLE`) no Athena |
| clean | `clean/jogos_clean/` | Parquet (Snappy), sem partição | `futebol.jogos_clean` | CTAS no Athena |
| curated | `curated/jogos_curated/` | Parquet (Snappy), particionado por `year`/`month` | `futebol.jogos_curated` | CTAS no Athena |

O caminho do dado foi: JSON público do openfootball (temporada 2024/25) → CSV
gerado no AWS CloudShell → S3 (raw) → CTAS (clean) → CTAS (curated) → consultas.
Os resultados das consultas ficaram em `athena-results/`, no mesmo bucket.

O CSV foi gerado com um `curl` no JSON do repositório de dados do curso, seguido
de um script Python curto que escreve uma linha por jogo (data, mandante,
visitante, gols do mandante, gols do visitante). Ele ficou com 381 linhas: 380
jogos mais o cabeçalho, e o Athena confirmou 380 linhas na raw.

A curated tem **38 linhas**, uma por jogo do Nottingham Forest FC, espalhadas em
**10 partições** (de `year=2024/month=8` até `year=2025/month=5`). As colunas são
`data`, `adversario`, `casa` (verdadeiro quando o clube joga em casa),
`gols_pro`, `gols_contra`, `pontos` e as partições `year` e `month`.

Todas as consultas, na ordem em que rodamos, estão no `consultas.sql`.

## Decisões

**CTAS em vez de Glue Job.** Não chegamos a tentar o Glue Job. O enunciado avisa
que o Glue pode estar bloqueado em contas novas e aceita CTAS no lugar, e para
o nosso caso o CTAS já era a escolha natural: são 380 linhas (o CSV tem menos de
20 KB) e tudo o que precisávamos fazer cabe em SQL (converter tipos, tirar jogos
sem placar, juntar mandante e visitante, calcular pontos). Um Glue Job subiria um
ambiente Spark e exigiria um script PySpark para isso. O CTAS rodou em poucos
segundos, cobra só pelo dado lido e já registra a tabela no catálogo. Para um
volume grande, ou para uma transformação que o SQL não faz, o Glue Job seria a
melhor escolha.

**DDL em vez de Crawler.** Já sabíamos as 5 colunas do CSV, então escrevemos a
tabela raw na mão. Assim o esquema fica registrado no `consultas.sql` e não
depende de o Crawler adivinhar os tipos.

**Raw toda em texto (`string`).** A raw guarda o dado como ele chegou. Só a clean
converte (`data` para `date`, gols para `integer`), com `TRY_CAST`: se um valor
não converte, vira `NULL` e o jogo sai da clean. Nesta temporada todos os 380
jogos têm placar, então a clean ficou com 380 linhas e nenhuma foi descartada.
Também usamos `skip.header.line.count = 1`, senão a linha de cabeçalho do CSV
entraria como se fosse um jogo.

**Parquet nas camadas clean e curated.** O Parquet guarda os dados por coluna e
comprimidos, então o Athena lê só as colunas que a consulta usa. Como o Athena
cobra por dado lido, isso reduz custo e tempo.

**Partição por `year` e `month`.** A pergunta de medição e a do melhor mês
trabalham com meses. Particionar por mês deixa o Athena abrir só a pasta do mês
pedido. Partição por dia geraria dezenas de arquivinhos para quase nenhum dado,
e partição por clube não faz sentido, porque a curated só tem o nosso clube.
Um detalhe do CTAS que precisamos respeitar: as colunas de partição têm que ser
as últimas do `SELECT`.

**A "visão do clube" na curated.** O dado original é um jogo com mandante e
visitante. O nosso clube ora é um, ora é o outro. Fizemos um `UNION ALL`: uma
parte pega os jogos em que o Forest é mandante, a outra os jogos em que é
visitante, invertendo `gols_pro` e `gols_contra` nessa segunda parte. Os pontos
(vitória 3, empate 1, derrota 0) já ficam calculados na tabela. Com isso as 8
perguntas viraram consultas curtas, e a sequência invicta usa uma função de
janela (`OVER`) somando as derrotas acumuladas para separar os blocos de jogos
sem perder.

## Comparação CSV x Parquet

Usamos a mesma pergunta nas duas tabelas: quantos pontos o Nottingham Forest FC
fez em dezembro de 2024. As duas consultas deram **15 pontos**.

Na raw foi preciso filtrar o clube (como mandante ou visitante), filtrar a data
com `LIKE '2024-12-%'` e calcular os pontos a partir do texto do CSV, convertendo
os gols com `CAST`. Na curated bastou `WHERE year = 2024 AND month = 12` e somar
a coluna `pontos`.

| Tabela | Formato | Particionada? | Data scanned |
|---|---|---|---|
| jogos_raw | CSV | não | 19092 bytes (18,6 KB) |
| jogos_curated | Parquet | sim (`year`, `month`) | 97 bytes (0,09 KB) |

IDs das consultas no Athena: CSV `6c9597ef-ff97-4698-87fd-98d9585d7d27`, Parquet `efdf0f11-3423-4146-8ed5-cd946028fbea`.

A consulta na curated leu cerca de **99,5% menos dados** (uns **197 vezes** menos).
Os bytes exatos vieram do `aws athena get-query-execution`
(`Statistics.DataScannedInBytes`), porque o console só mostra em KB.

Por que a diferença é tão grande:

1. **Partition pruning.** A curated está separada em pastas por ano e mês. Como a
   consulta pede dezembro de 2024, o Athena abre só `year=2024/month=12/` e nem
   encosta nas outras 9 pastas. A raw não tem partição, então ele lê o arquivo
   inteiro para descobrir quais jogos são de dezembro.
2. **Leitura colunar.** No CSV cada linha traz as 5 colunas juntas, e o Athena
   lê tudo. No Parquet as colunas ficam separadas e a consulta só precisou da
   coluna `pontos`.
3. **Compressão e recorte.** O Parquet com Snappy ocupa menos espaço, e a
   curated só tem os jogos do nosso clube (38 de 380).

Com dados tão pequenos o ganho em dinheiro é praticamente zero, porque o Athena
cobra no mínimo 10 MB por consulta. A proporção, porém, é a mesma em tabelas
grandes, e aí a diferença vira custo de verdade.

## Limpeza

No final apagamos tudo o que criamos:

- as tabelas `jogos_raw`, `jogos_clean` e `jogos_curated` e o database
  `futebol`, com um único `DROP DATABASE futebol CASCADE;` no Athena;
- o conteúdo do bucket `gdbd-forest-laura-1213` (47 objetos, 44,3 KB, incluindo
  as pastas raw, clean, curated e os resultados em athena-results), esvaziado
  pelo console do S3;
- o próprio bucket `gdbd-forest-laura-1213`.

Não criamos Glue Job nem Crawler, então não havia nada para apagar nessa parte.
O histórico de consultas do Athena não pode ser apagado, mas some sozinho depois
de 45 dias e não gera custo. Depois da limpeza, a lista de buckets do S3 ficou
vazia.
