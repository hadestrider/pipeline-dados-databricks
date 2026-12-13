"""Testes de qualidade de dados em Python puro (sem dependências).

Rodável de duas formas:
    python3 tests/test_qualidade_dados.py   # executa e imprime o resultado
    pytest tests/test_qualidade_dados.py    # se o pytest estiver instalado

As regras espelham as aplicadas na camada Silver
(notebooks/02_silver_tratamento.py), usando apenas dados de exemplo.
"""

# ---------------------------------------------------------------------------
# Dados de exemplo (fictícios)
# ---------------------------------------------------------------------------
VENDAS_EXEMPLO = [
    {"id_venda": "V001", "data_venda": "2026-01-05", "id_cliente": "C01",
     "id_produto": "P01", "id_loja": "L01", "quantidade": 2,
     "valor_unitario": 100.00, "percentual_desconto": 10,
     "status": "concluida", "canal": "ecommerce"},
    {"id_venda": "V002", "data_venda": "2026-01-06", "id_cliente": "C02",
     "id_produto": "P02", "id_loja": "L02", "quantidade": 1,
     "valor_unitario": 250.00, "percentual_desconto": 0,
     "status": "concluida", "canal": "loja_fisica"},
    {"id_venda": "V003", "data_venda": "2026-01-07", "id_cliente": "C03",
     "id_produto": "P03", "id_loja": "L01", "quantidade": 3,
     "valor_unitario": 50.00, "percentual_desconto": 5,
     "status": "cancelada", "canal": "marketplace"},
]

STATUS_VALIDOS = {"concluida", "cancelada", "devolvida"}
CANAIS_VALIDOS = {"loja_fisica", "ecommerce", "marketplace"}


def valor_liquido(venda: dict) -> float:
    """Mesma fórmula da Silver: quantidade * preço * (1 - desconto)."""
    desconto = venda.get("percentual_desconto") or 0
    return round(venda["quantidade"] * venda["valor_unitario"]
                 * (1 - desconto / 100), 2)


# ---------------------------------------------------------------------------
# Testes
# ---------------------------------------------------------------------------
def test_sem_chave_nula_ou_vazia():
    """Toda venda precisa de id_venda preenchido."""
    for venda in VENDAS_EXEMPLO:
        assert venda["id_venda"], "id_venda nulo/vazio encontrado"


def test_sem_duplicados():
    """Uma linha por id_venda após a deduplicação da Silver."""
    ids = [v["id_venda"] for v in VENDAS_EXEMPLO]
    assert len(ids) == len(set(ids)), "id_venda duplicado encontrado"


def test_dominios_validos():
    """Status e canal restritos aos domínios conhecidos."""
    for venda in VENDAS_EXEMPLO:
        assert venda["status"] in STATUS_VALIDOS, venda
        assert venda["canal"] in CANAIS_VALIDOS, venda


def test_faixas_plausiveis():
    """Quantidade positiva, valor não negativo, desconto entre 0 e 100."""
    for venda in VENDAS_EXEMPLO:
        assert venda["quantidade"] > 0, venda
        assert venda["valor_unitario"] >= 0, venda
        assert 0 <= (venda["percentual_desconto"] or 0) <= 100, venda


def test_campos_obrigatorios_preenchidos():
    """Chaves de dimensão e data não podem ser nulas."""
    for venda in VENDAS_EXEMPLO:
        for campo in ("data_venda", "id_cliente", "id_produto", "id_loja"):
            assert venda[campo], f"{campo} vazio em {venda['id_venda']}"


def test_valor_liquido_calculado():
    """Confere a fórmula do valor líquido em casos conhecidos."""
    assert valor_liquido(VENDAS_EXEMPLO[0]) == 180.00   # 2 × 100 × 0,90
    assert valor_liquido(VENDAS_EXEMPLO[1]) == 250.00   # sem desconto
    assert valor_liquido(VENDAS_EXEMPLO[2]) == 142.50   # 3 × 50,00 × 0,95


def test_regra_rejeita_registro_invalido():
    """Um registro fora do domínio deve ser detectado pela regra."""
    invalida = dict(VENDAS_EXEMPLO[0], status="desconhecido")
    assert invalida["status"] not in STATUS_VALIDOS


if __name__ == "__main__":
    testes = [
        test_sem_chave_nula_ou_vazia,
        test_sem_duplicados,
        test_dominios_validos,
        test_faixas_plausiveis,
        test_campos_obrigatorios_preenchidos,
        test_valor_liquido_calculado,
        test_regra_rejeita_registro_invalido,
    ]
    for teste in testes:
        teste()
        print(f"OK  {teste.__name__}")
    print(f"\n{len(testes)} testes de qualidade passaram.")
