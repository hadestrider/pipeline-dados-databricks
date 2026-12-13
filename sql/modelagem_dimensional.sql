-- ============================================================================
-- Modelagem dimensional (star schema) — camada Gold
-- ----------------------------------------------------------------------------
-- Grão da fato: um item de venda (id_venda).
-- Dimensões: tempo, produto, cliente e loja.
-- Dialeto: Spark SQL / Databricks SQL (Delta Lake + Unity Catalog).
-- Todos os nomes e valores são de exemplo; nenhum dado real é utilizado.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS catalogo_exemplo.gold;

-- ----------------------------------------------------------------------------
-- Dimensão tempo: uma linha por dia, gerada por calendário.
-- A chave substituta (sk_tempo) no formato AAAAMMDD facilita filtros e joins.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS catalogo_exemplo.gold.dim_tempo (
    sk_tempo       INT     NOT NULL COMMENT 'Chave substituta AAAAMMDD',
    data           DATE    NOT NULL COMMENT 'Data do calendário',
    ano            INT     COMMENT 'Ano (ex.: 2026)',
    trimestre      INT     COMMENT 'Trimestre de 1 a 4',
    mes            INT     COMMENT 'Mês de 1 a 12',
    nome_mes       STRING  COMMENT 'Nome do mês para exibição',
    dia            INT     COMMENT 'Dia do mês',
    dia_semana     STRING  COMMENT 'Nome do dia da semana',
    fim_de_semana  BOOLEAN COMMENT 'TRUE para sábado e domingo'
)
USING DELTA
COMMENT 'Dimensão tempo do star schema de vendas (exemplo)';

-- ----------------------------------------------------------------------------
-- Dimensão produto
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS catalogo_exemplo.gold.dim_produto (
    id_produto  STRING NOT NULL COMMENT 'Chave natural do produto',
    nome        STRING COMMENT 'Nome do produto',
    categoria   STRING COMMENT 'Categoria comercial',
    subcategoria STRING COMMENT 'Subcategoria comercial',
    marca       STRING COMMENT 'Marca do produto'
)
USING DELTA
COMMENT 'Dimensão produto (exemplo)';

-- ----------------------------------------------------------------------------
-- Dimensão cliente (sem dados pessoais: apenas atributos analíticos)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS catalogo_exemplo.gold.dim_cliente (
    id_cliente STRING NOT NULL COMMENT 'Chave natural do cliente',
    segmento   STRING COMMENT 'Segmento comercial (ex.: varejo, atacado)',
    cidade     STRING COMMENT 'Cidade (agregado analítico)',
    uf         STRING COMMENT 'Unidade federativa'
)
USING DELTA
COMMENT 'Dimensão cliente (exemplo, sem dados pessoais)';

-- ----------------------------------------------------------------------------
-- Dimensão loja / região
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS catalogo_exemplo.gold.dim_loja (
    id_loja STRING NOT NULL COMMENT 'Chave natural da loja',
    nome    STRING COMMENT 'Nome da loja',
    cidade  STRING COMMENT 'Cidade da loja',
    uf      STRING COMMENT 'Unidade federativa',
    regiao  STRING COMMENT 'Região (ex.: Sudeste, Sul)'
)
USING DELTA
COMMENT 'Dimensão loja/região (exemplo)';

-- ----------------------------------------------------------------------------
-- Fato vendas: medidas numéricas + chaves para as dimensões.
-- Medidas aditivas: quantidade, valor_liquido.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS catalogo_exemplo.gold.fato_vendas (
    id_venda            STRING        NOT NULL COMMENT 'Identificador do item de venda',
    sk_tempo            INT           NOT NULL COMMENT 'FK para dim_tempo',
    id_produto          STRING        COMMENT 'FK para dim_produto',
    id_cliente          STRING        COMMENT 'FK para dim_cliente',
    id_loja             STRING        COMMENT 'FK para dim_loja',
    canal               STRING        COMMENT 'loja_fisica | ecommerce | marketplace',
    status              STRING        COMMENT 'concluida | cancelada | devolvida',
    quantidade          INT           COMMENT 'Quantidade vendida (> 0)',
    valor_unitario      DECIMAL(18,2) COMMENT 'Preço unitário bruto',
    percentual_desconto DECIMAL(5,2)  COMMENT 'Desconto de 0 a 100 (%)',
    valor_liquido       DECIMAL(18,2) COMMENT 'quantidade * valor_unitario * (1 - desconto)'
)
USING DELTA
PARTITIONED BY (sk_tempo)  -- em tabelas grandes, avalie liquid clustering
COMMENT 'Fato de vendas, grão = item de venda (exemplo)';

-- ----------------------------------------------------------------------------
-- Exemplo de consulta analítica: receita líquida por mês e região
-- (apenas vendas concluídas)
-- ----------------------------------------------------------------------------
-- SELECT
--     t.ano,
--     t.mes,
--     l.regiao,
--     SUM(f.quantidade)    AS itens_vendidos,
--     SUM(f.valor_liquido) AS receita_liquida
-- FROM catalogo_exemplo.gold.fato_vendas f
-- JOIN catalogo_exemplo.gold.dim_tempo t ON t.sk_tempo = f.sk_tempo
-- JOIN catalogo_exemplo.gold.dim_loja  l ON l.id_loja  = f.id_loja
-- WHERE f.status = 'concluida'
-- GROUP BY t.ano, t.mes, l.regiao
-- ORDER BY t.ano, t.mes, l.regiao;
