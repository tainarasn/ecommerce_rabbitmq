"""Teste ponta a ponta pelo endpoint GraphQL do Gateway: abre as Subscriptions (WebSocket,
graphql-transport-ws), cria pedidos por Mutation, simula o clique no Mock de Pagamento e
confere as notificações de pedidos e o filtro das promoções por categoria inscrita."""

import json
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import requests
from websockets.sync.client import connect

from shared.config import ESTOQUE_URL, GATEWAY_URL, PROMOCAO_INTERVALO

CLIENTE = f"teste-{int(time.time())}"
EMAIL_INSCRITO = f"inscrito-{int(time.time())}@example.com"
EMAIL_NAO_INSCRITO = f"outro-{int(time.time())}@example.com"

CAMPOS_PEDIDO = "id status podeCancelar podePagar pagamentoUrl"

# Mensagens recebidas por cada Subscription (id da subscription -> lista de payloads).
recebidos: dict[str, list[dict]] = {"pedidos": [], "promo_inscrito": [], "promo_outro": []}


def graphql(query: str, variables: dict | None = None, url: str = f"{GATEWAY_URL}/graphql") -> dict:
    corpo = requests.post(url, json={"query": query, "variables": variables or {}}, timeout=10).json()
    if corpo.get("errors"):
        raise RuntimeError(corpo["errors"][0]["message"])
    return corpo["data"]


# Mantém um WebSocket com três Subscriptions abertas e guarda tudo o que chegar.
def ouvir_subscriptions(pronto: threading.Event):
    url = GATEWAY_URL.replace("http", "ws", 1) + "/graphql"
    with connect(url, subprotocols=["graphql-transport-ws"]) as ws:
        ws.send(json.dumps({"type": "connection_init"}))
        assert json.loads(ws.recv())["type"] == "connection_ack"
        assinaturas = {
            "pedidos": ("subscription($c: String!) { pedidoAtualizado(clienteId: $c) { id status } }", {"c": CLIENTE}),
            "promo_inscrito": ("subscription($e: String!) { novaPromocao(email: $e) { produtoNome categoria descontoPercentual } }", {"e": EMAIL_INSCRITO}),
            "promo_outro": ("subscription($e: String!) { novaPromocao(email: $e) { produtoNome categoria } }", {"e": EMAIL_NAO_INSCRITO}),
        }
        for sid, (query, variables) in assinaturas.items():
            ws.send(json.dumps({"id": sid, "type": "subscribe", "payload": {"query": query, "variables": variables}}))
        pronto.set()
        for mensagem in ws:
            msg = json.loads(mensagem)
            if msg["type"] == "ping":
                ws.send(json.dumps({"type": "pong"}))
            elif msg["type"] == "next":
                dados = next(iter(msg["payload"]["data"].values()))
                recebidos[msg["id"]].append(dados)
                print(f"   [Subscription {msg['id']}] {dados}")


def esperar_status(pedido_id: int, status: str, limite: float = 15) -> dict:
    fim = time.time() + limite
    while time.time() < fim:
        pedido = graphql(f"query($id: Int!) {{ pedido(id: $id) {{ {CAMPOS_PEDIDO} }} }}", {"id": pedido_id})["pedido"]
        if pedido["status"] == status:
            return pedido
        time.sleep(0.3)
    raise AssertionError(f"pedido {pedido_id} nao chegou em '{status}' (atual: {pedido['status']})")


def criar_pedido(produto_id: int, quantidade: int) -> dict:
    pedido = graphql(
        f"mutation($c: String!, $i: [ItemPedidoInput!]!) {{ criarPedido(clienteId: $c, itens: $i) {{ {CAMPOS_PEDIDO} }} }}",
        {"c": CLIENTE, "i": [{"produtoId": produto_id, "quantidade": quantidade}]},
    )["criarPedido"]
    print(f" mutation criarPedido -> pedido #{pedido['id']} ({pedido['status']})")
    return pedido


# Simula o clique no botão do Mock (que dispara o Webhook para o MS Pagamento).
def pagar(pedido: dict, decisao: str) -> None:
    checkout = pedido["pagamentoUrl"]
    base, cobranca_id = checkout.rsplit("/checkout/", 1)
    resp = requests.post(f"{base}/checkout/{cobranca_id}/{decisao}")
    print(f" Mock: clique em '{decisao}' -> HTTP {resp.status_code}")


def estoque_atual() -> dict[int, int]:
    produtos = graphql("{ produtos(todos: true) { id quantidade } }", url=f"{ESTOQUE_URL}/graphql")["produtos"]
    return {p["id"]: p["quantidade"] for p in produtos}


def main():
    pronto = threading.Event()
    threading.Thread(target=ouvir_subscriptions, args=(pronto,), daemon=True).start()
    assert pronto.wait(5), "nao conectou no WebSocket das Subscriptions"
    time.sleep(0.5)

    produtos = graphql("{ produtos { id nome quantidade } }")["produtos"]
    print(f" query produtos (Gateway -> Estoque via GraphQL) -> {len(produtos)} produtos")
    estoque_antes = estoque_atual()

    print("\n== Pedido 1: pagamento aprovado ==")
    p1 = criar_pedido(2, 1)
    p1 = esperar_status(p1["id"], "Aguardando pagamento")
    pagar(p1, "aprovar")
    esperar_status(p1["id"], "Enviado")

    print("\n== Pedido 2: pagamento recusado (estoque deve ser devolvido) ==")
    p2 = criar_pedido(3, 2)
    p2 = esperar_status(p2["id"], "Aguardando pagamento")
    pagar(p2, "recusar")
    esperar_status(p2["id"], "Pagamento recusado")

    print("\n== Pedido 3: estoque indisponivel ==")
    p3 = criar_pedido(1, 9999)
    esperar_status(p3["id"], "Estoque indisponível")

    print("\n== Pedido 4: cancelado pelo cliente antes de pagar ==")
    p4 = criar_pedido(4, 1)
    p4 = esperar_status(p4["id"], "Aguardando pagamento")
    cancelado = graphql("mutation($id: Int!) { cancelarPedido(id: $id) { status podeCancelar } }", {"id": p4["id"]})["cancelarPedido"]
    print(f" mutation cancelarPedido -> {cancelado}")
    pagar(p4, "aprovar")  # o webhook deve ser rejeitado (409)
    time.sleep(1)
    assert esperar_status(p4["id"], "Cancelado")

    print("\n== Erro de validacao vem no campo 'errors' ==")
    try:
        criar_pedido(999, 1)
        raise AssertionError("deveria ter falhado")
    except RuntimeError as erro:
        print(f" criarPedido com produto inexistente -> erro: {erro}")

    print("\n== Promocoes via Subscription (filtradas por categoria inscrita) ==")
    r = graphql("mutation($e: String!) { registrarInteresse(email: $e, categorias: [A, C]) { categorias status } }", {"e": EMAIL_INSCRITO})
    print(f" mutation registrarInteresse -> {r['registrarInteresse']}")
    limite = time.time() + PROMOCAO_INTERVALO * 2 + 10
    while not recebidos["promo_inscrito"] and time.time() < limite:
        time.sleep(0.5)
    assert recebidos["promo_inscrito"], "nenhuma promocao recebida pelo e-mail inscrito"
    assert all(p["categoria"] in ("A", "C") for p in recebidos["promo_inscrito"]), "recebeu promocao de categoria nao inscrita"
    assert not recebidos["promo_outro"], "e-mail nao inscrito recebeu promocao"

    r = graphql("mutation($e: String!) { cancelarInteresse(email: $e, categorias: [C]) { categorias status } }", {"e": EMAIL_INSCRITO})
    print(f" mutation cancelarInteresse [C] -> {r['cancelarInteresse']}")
    r = graphql("mutation($e: String!) { cancelarInteresse(email: $e) { categorias status } }", {"e": EMAIL_INSCRITO})
    print(f" mutation cancelarInteresse (todas) -> {r['cancelarInteresse']}")

    time.sleep(1)
    depois = estoque_atual()
    assert depois[2] == estoque_antes[2] - 1, "pedido aprovado deveria baixar 1 unidade"
    assert depois[3] == estoque_antes[3], "pedido recusado deveria devolver o estoque"
    assert depois[4] == estoque_antes[4], "pedido cancelado deveria devolver o estoque"

    print(f"\n Notificacoes de pedidos pela Subscription: {len(recebidos['pedidos'])}")
    assert len(recebidos["pedidos"]) >= 11
    print(f" Promocoes recebidas: inscrito={len(recebidos['promo_inscrito'])}, nao inscrito={len(recebidos['promo_outro'])}")
    print(" OK: fluxo completo funcionando.")


if __name__ == "__main__":
    main()
