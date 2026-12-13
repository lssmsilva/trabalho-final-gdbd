-- Trabalho final GDBD - Data Lake do meu clube
-- Clube: Nottingham Forest FC
-- Consultas e DDLs na ordem em que rodamos no Athena (us-east-1, workgroup primary).
-- Usamos DDL + CTAS no Athena em vez de Glue Job/Crawler (explicado no README).


-- ---------------------------------------------------------------
-- 0) Database e limpeza das tabelas (para poder rodar de novo)
-- ---------------------------------------------------------------

CREATE DATABASE IF NOT EXISTS futebol;

-- Apaga as tabelas antigas para poder recriar tudo do zero.
DROP TABLE IF EXISTS futebol.jogos_curated;
DROP TABLE IF EXISTS futebol.jogos_clean;
DROP TABLE IF EXISTS futebol.jogos_raw;


-- ---------------------------------------------------------------
-- 1) RAW: CSV dos 380 jogos
-- ---------------------------------------------------------------
-- Todas as colunas como string, o dado fica do jeito que veio.
-- skip.header.line.count pula a linha de cabeçalho do CSV.

CREATE EXTERNAL TABLE futebol.jogos_raw (
  data            string,
  mandante        string,
  visitante       string,
  gols_mandante   string,
  gols_visitante  string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION 's3://gdbd-forest-laura-1213/raw/jogos/'
TBLPROPERTIES ('skip.header.line.count' = '1', 'classification' = 'csv');

-- conferindo: tem que dar 380
SELECT count(*) AS linhas_raw FROM futebol.jogos_raw;


-- ---------------------------------------------------------------
-- 2) CLEAN: tipos certos e sem jogos sem placar (Parquet)
-- ---------------------------------------------------------------
-- data -> date, gols -> integer. TRY_CAST devolve NULL se o valor não
-- converter, e o WHERE tira essas linhas (jogos sem placar).
-- trim tira espaços sobrando e o DISTINCT evita linha repetida.

CREATE TABLE futebol.jogos_clean
WITH (
  format            = 'PARQUET',
  write_compression = 'SNAPPY',
  external_location = 's3://gdbd-forest-laura-1213/clean/jogos_clean/'
) AS
SELECT DISTINCT
  TRY_CAST(trim(data) AS date)              AS data,
  trim(mandante)                            AS mandante,
  trim(visitante)                           AS visitante,
  TRY_CAST(trim(gols_mandante)  AS integer) AS gols_mandante,
  TRY_CAST(trim(gols_visitante) AS integer) AS gols_visitante
FROM futebol.jogos_raw
WHERE TRY_CAST(trim(data) AS date) IS NOT NULL
  AND TRY_CAST(trim(gols_mandante)  AS integer) IS NOT NULL
  AND TRY_CAST(trim(gols_visitante) AS integer) IS NOT NULL;

-- conferindo quantas linhas ficaram depois da limpeza
SELECT
  (SELECT count(*) FROM futebol.jogos_raw)   AS linhas_raw,
  (SELECT count(*) FROM futebol.jogos_clean) AS linhas_clean;


-- ---------------------------------------------------------------
-- 3) CURATED: jogos do clube, Parquet particionado por year e month
-- ---------------------------------------------------------------
-- Uma linha por jogo do Nottingham Forest FC. Primeira parte do UNION ALL = jogos em
-- casa, segunda = jogos fora (aí gols_pro e gols_contra ficam invertidos).
-- No CTAS as colunas de partição têm que vir por último no SELECT.

CREATE TABLE futebol.jogos_curated
WITH (
  format            = 'PARQUET',
  write_compression = 'SNAPPY',
  partitioned_by    = ARRAY['year', 'month'],
  external_location = 's3://gdbd-forest-laura-1213/curated/jogos_curated/'
) AS
SELECT
  data,
  adversario,
  casa,
  gols_pro,
  gols_contra,
  CASE
    WHEN gols_pro > gols_contra THEN 3
    WHEN gols_pro = gols_contra THEN 1
    ELSE 0
  END              AS pontos,
  year(data)       AS year,
  month(data)      AS month
FROM (
  SELECT data, visitante AS adversario, true  AS casa,
         gols_mandante  AS gols_pro, gols_visitante AS gols_contra
  FROM futebol.jogos_clean
  WHERE mandante = 'Nottingham Forest FC'
  UNION ALL
  SELECT data, mandante  AS adversario, false AS casa,
         gols_visitante AS gols_pro, gols_mandante  AS gols_contra
  FROM futebol.jogos_clean
  WHERE visitante = 'Nottingham Forest FC'
) AS visao_clube;

-- conferindo as partições criadas (uma por mês)
SHOW PARTITIONS futebol.jogos_curated;


-- ---------------------------------------------------------------
-- 4) Respostas (todas na curated)
-- ---------------------------------------------------------------

-- jogos
SELECT count(*) AS jogos
FROM futebol.jogos_curated;

-- pontos (vitória 3, empate 1, derrota 0)
SELECT sum(pontos) AS pontos
FROM futebol.jogos_curated;

-- saldo_gols
SELECT sum(gols_pro) - sum(gols_contra) AS saldo_gols
FROM futebol.jogos_curated;

-- pontos_casa
SELECT coalesce(sum(pontos), 0) AS pontos_casa
FROM futebol.jogos_curated
WHERE casa;

-- pontos_fora
SELECT coalesce(sum(pontos), 0) AS pontos_fora
FROM futebol.jogos_curated
WHERE NOT casa;

-- maior_vitoria_saldo (0 se não tiver vitória)
SELECT coalesce(max(gols_pro - gols_contra), 0) AS maior_vitoria_saldo
FROM futebol.jogos_curated
WHERE gols_pro > gols_contra;

-- melhor_mes (se empatar, fica o mês mais antigo)
SELECT format('%04d-%02d', year, month) AS melhor_mes
FROM futebol.jogos_curated
GROUP BY year, month
ORDER BY sum(pontos) DESC, year ASC, month ASC
LIMIT 1;

-- maior_sequencia_invicta
-- Ideia: em ordem de data, contamos as derrotas acumuladas com uma função de
-- janela (OVER). Esse contador só muda quando o time perde, então os jogos
-- entre uma derrota e outra ficam com o mesmo número (mesmo "bloco").
-- Depois contamos quantos jogos sem derrota tem cada bloco e pegamos o maior.
WITH jogos_ordenados AS (
  SELECT
    data,
    pontos,
    sum(CASE WHEN pontos = 0 THEN 1 ELSE 0 END) OVER (
      ORDER BY data
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS bloco
  FROM futebol.jogos_curated
),
sequencias AS (
  SELECT bloco, count(*) AS jogos_sem_perder
  FROM jogos_ordenados
  WHERE pontos > 0
  GROUP BY bloco
)
SELECT coalesce(max(jogos_sem_perder), 0) AS maior_sequencia_invicta
FROM sequencias;


-- ---------------------------------------------------------------
-- 5) Medição: mesma pergunta no CSV e no Parquet
--    "pontos do clube em dezembro de 2024"
-- ---------------------------------------------------------------

-- CSV (raw): lê o arquivo inteiro e calcula os pontos na hora
SELECT sum(
  CASE
    WHEN mandante = 'Nottingham Forest FC' AND CAST(gols_mandante AS integer) >  CAST(gols_visitante AS integer) THEN 3
    WHEN visitante = 'Nottingham Forest FC' AND CAST(gols_visitante AS integer) > CAST(gols_mandante AS integer) THEN 3
    WHEN CAST(gols_mandante AS integer) = CAST(gols_visitante AS integer) THEN 1
    ELSE 0
  END
) AS pontos_dez_2024
FROM futebol.jogos_raw
WHERE (mandante = 'Nottingham Forest FC' OR visitante = 'Nottingham Forest FC')
  AND data LIKE '2024-12-%'
  AND gols_mandante <> '' AND gols_visitante <> '';

-- Parquet (curated): filtra pela partição, só lê dezembro de 2024
SELECT sum(pontos) AS pontos_dez_2024
FROM futebol.jogos_curated
WHERE year = 2024 AND month = 12;
