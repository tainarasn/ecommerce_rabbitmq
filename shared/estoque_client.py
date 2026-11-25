"""Cliente GraphQL do MS Estoque: usado pelo MS Principal (Gateway) e pelo MS Promoções."""

import requests

from shared.config import ESTOQUE_URL

# A consulta pede só os campos de que o cliente precisa; as variáveis vão separadas da query.
QUERY_PRODUTOS = """
query Produtos($categoria: String, $todos: Boolean!) {
  produtos(categoria: $categoria, todos: $todos) {
    id
    nome
    categoria
    preco
    quantidade
  }
}
"""


class EstoqueIndisponivel(Exception):
    """O MS Estoque não respondeu ou devolveu erro na consulta GraphQL."""


# Envia a operação GraphQL para o endpoint /graphql do Estoque (POST com {"query", "variables"}).
def executar(query: str, variables: dict) -> dict:
    try:
        resposta = requests.post(f"{ESTOQUE_URL}/graphql", json={"query": query, "variables": variables}, timeout=3)
        corpo = resposta.json()
    except (requests.RequestException, ValueError) as erro:
        raise EstoqueIndisponivel(f"MS Estoque indisponivel: {erro}") from erro
    # Em GraphQL, erros vêm no campo "errors" da resposta (o HTTP costuma ser 200 mesmo assim).
    if corpo.get("errors"):
        raise EstoqueIndisponivel(corpo["errors"][0]["message"])
    return corpo["data"]


# Lista os produtos do estoque. todos=True inclui os esgotados.
def consultar_produtos(categoria: str | None = None, todos: bool = False) -> list[dict]:
    return executar(QUERY_PRODUTOS, {"categoria": categoria, "todos": todos})["produtos"]
