"""MS Principal / API Gateway: expõe um único endpoint GraphQL (/graphql) para o frontend, com
Queries, Mutations e Subscriptions (transporte WebSocket, protocolo graphql-transport-ws).
Traduz as ações do usuário em eventos assinados no RabbitMQ e entrega em tempo real, pelas
Subscriptions, as mudanças de estado dos pedidos e as promoções geradas."""

import asyncio
import re
import sys
import threading
from contextlib import asynccontextmanager
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import AsyncGenerator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import strawberry
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from strawberry.fastapi import GraphQLRouter
from strawberry.subscriptions import GRAPHQL_TRANSPORT_WS_PROTOCOL

from shared.config import GATEWAY_PORT, GATEWAY_URL
from shared.estoque_client import EstoqueIndisponivel, consultar_produtos
from shared.rabbit import ECOMMERCE_EXCHANGE, publish_once, publish_signed_event, start_consumer

SERVICE = "principal"
KEYS_DIR = Path(__file__).resolve().parent / "keys"
PRIVATE_KEY = KEYS_DIR / f"{SERVICE}_private.pem"

# Próximo número de pedido, gravado em arquivo: os pedidos ficam em memória, mas o número não
# pode se repetir depois de reiniciar, porque o MS Estoque guarda as reservas por pedido_id.
SEQUENCIA_PATH = Path(__file__).resolve().parent / "proximo_pedido.txt"

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Status em que o cliente ainda pode cancelar o pedido (antes do pagamento ser aprovado).
STATUS_CANCELAVEIS = {"Pedido criado", "Estoque confirmado", "Aguardando pagamento"}

# Estado em memória dos pedidos (acessado pela thread do RabbitMQ e pelo event loop).
pedidos: dict[int, dict] = {}
lock = threading.Lock()


def ler_proximo_id() -> int:
    try:
        return int(SEQUENCIA_PATH.read_text())
    except (FileNotFoundError, ValueError):
        return 1


proximo_id = ler_proximo_id()

# Subscriptions abertas. Cada conexão tem sua asyncio.Queue; as filas só são usadas no event loop.
assinantes_pedidos: dict[str, set[asyncio.Queue]] = {}     # cliente_id -> filas
assinantes_promocoes: dict[str, set[asyncio.Queue]] = {}   # e-mail -> filas

# Event loop do servidor; a thread do RabbitMQ usa para agendar entregas nas Subscriptions.
loop: asyncio.AbstractEventLoop | None = None


# ---------------------------------------------------------------- Tipos GraphQL (schema)


@strawberry.enum(description="Categorias de produtos")
class Categoria(Enum):
    A = "A"
    B = "B"
    C = "C"


@strawberry.type(description="Produto disponível, consultado no MS Estoque via GraphQL")
class Produto:
    id: int
    nome: str
    categoria: str
    preco: float
    quantidade: int


@strawberry.type
class ItemPedido:
    produto_id: int
    nome: str
    preco: float
    quantidade: int


@strawberry.type(description="Uma mudança de estado no histórico do pedido")
class EventoPedido:
    status: str
    detalhe: str
    em: str


@strawberry.type
class Pedido:
    id: int
    cliente_id: str
    itens: list[ItemPedido]
    total: float
    status: str
    detalhe: str
    pagamento_url: str | None
    nota_fiscal: str | None
    criado_em: str
    historico: list[EventoPedido]
    pode_cancelar: bool = strawberry.field(description="True enquanto o pedido ainda pode ser cancelado")
    pode_pagar: bool = strawberry.field(description="True quando há link de pagamento pendente")


@strawberry.type(description="Promoção gerada pelo MS Promoções")
class Promocao:
    promocao_id: str
    produto_id: int
    produto_nome: str
    categoria: str
    desconto_percentual: int
    preco_original: float
    preco_promocional: float
    gerada_em: str


@strawberry.type(description="Resultado de uma inscrição ou cancelamento de interesse")
class Interesse:
    email: str
    categorias: list[Categoria]
    status: str


@strawberry.input
class ItemPedidoInput:
    produto_id: int
    quantidade: int


# Converte o dicionário interno do pedido no tipo GraphQL (chamar com o lock adquirido).
def para_pedido(p: dict) -> Pedido:
    return Pedido(
        id=p["id"],
        cliente_id=p["cliente_id"],
        itens=[ItemPedido(**i) for i in p["itens"]],
        total=p["total"],
        status=p["status"],
        detalhe=p["detalhe"],
        pagamento_url=p["pagamento_url"],
        nota_fiscal=p["nota_fiscal"],
        criado_em=p["criado_em"],
        historico=[EventoPedido(**h) for h in p["historico"]],
        pode_cancelar=p["status"] in STATUS_CANCELAVEIS,
        pode_pagar=p["status"] == "Aguardando pagamento" and bool(p["pagamento_url"]),
    )


# ---------------------------------------------------------------- Entrega nas Subscriptions


# Roda no event loop: coloca o valor na fila de cada Subscription aberta daquela chave.
def _entregar(assinantes: dict[str, set[asyncio.Queue]], chave: str, valor) -> None:
    for fila in list(assinantes.get(chave, ())):
        fila.put_nowait(valor)


# Pode ser chamada de qualquer thread (inclusive a do RabbitMQ): agenda a entrega no event loop.
def notificar(assinantes: dict[str, set[asyncio.Queue]], chave: str, valor) -> None:
    if loop is not None:
        loop.call_soon_threadsafe(_entregar, assinantes, chave, valor)


# Mantém uma Subscription aberta: registra a fila, devolve cada valor que chegar e remove ao fechar.
async def escutar(assinantes: dict[str, set[asyncio.Queue]], chave: str, descricao: str) -> AsyncGenerator:
    fila: asyncio.Queue = asyncio.Queue()
    assinantes.setdefault(chave, set()).add(fila)
    print(f" [WS] Subscription {descricao} aberta para {chave}")
    try:
        while True:
            yield await fila.get()
    finally:
        assinantes[chave].discard(fila)
        print(f" [WS] Subscription {descricao} encerrada para {chave}")


# ---------------------------------------------------------------- Estado dos pedidos


# Atualiza o status, registra no histórico e notifica o dono do pedido pela Subscription.
def atualizar_status(pedido_id: int, status: str, detalhe: str, **extras) -> None:
    with lock:
        pedido = pedidos.get(pedido_id)
        if pedido is None:
            return
        pedido.update(extras)
        pedido["status"] = status
        pedido["detalhe"] = detalhe
        pedido["historico"].append({"status": status, "detalhe": detalhe, "em": datetime.now().isoformat(timespec="seconds")})
        atualizado = para_pedido(pedido)
        cliente_id = pedido["cliente_id"]
    notificar(assinantes_pedidos, cliente_id, atualizado)


# ---------------------------------------------------------------- RabbitMQ (consumidor)


# Trata os eventos de Estoque, Pagamento, Entrega e Promoções.
def handle_event(ch, method, properties, data):
    routing_key = method.routing_key

    if routing_key == "promocao.gerada":
        # Filtra a entrega: só recebe quem está inscrito na categoria (lista vinda do MS Promoções).
        promocao = Promocao(**{k: v for k, v in data.items() if k not in ("destinatarios", "origin")})
        destinatarios = data.get("destinatarios", [])
        print(f" [>] promocao.gerada: {promocao.produto_nome} (cat. {promocao.categoria}) -> {destinatarios}")
        for email in destinatarios:
            notificar(assinantes_promocoes, email, promocao)
        return

    pedido_id = data.get("pedido_id")
    with lock:
        pedido = pedidos.get(pedido_id)
        status_atual = pedido["status"] if pedido else None
    if pedido is None:
        print(f" [>] Evento {routing_key} de pedido desconhecido ({pedido_id}). Ignorando.")
        return
    if status_atual == "Cancelado":
        print(f" [>] Evento {routing_key} do pedido {pedido_id} ignorado: pedido ja cancelado.")
        return

    print(f" [>] Pedido {pedido_id}: {routing_key}")

    if routing_key == "pedido.estoque_ok":
        atualizar_status(pedido_id, "Estoque confirmado", "Produtos reservados no estoque", total=data.get("valor_total"))

    elif routing_key == "estoque.indisponivel":
        atualizar_status(pedido_id, "Estoque indisponível", "Algum produto não tem quantidade suficiente")
        publicar_exclusao(ch, pedido_id, "Estoque indisponivel")

    elif routing_key == "pagamento.link_gerado":
        atualizar_status(
            pedido_id,
            "Aguardando pagamento",
            "Cobrança criada no provedor de pagamento",
            pagamento_url=data.get("checkout_url"),
        )

    elif routing_key == "pagamento.aprovado":
        atualizar_status(pedido_id, "Pagamento aprovado", "Emitindo nota fiscal e preparando envio")

    elif routing_key == "pagamento.recusado":
        atualizar_status(pedido_id, "Pagamento recusado", data.get("motivo", "Pagamento recusado pelo provedor"))
        publicar_exclusao(ch, pedido_id, "Pagamento recusado")

    elif routing_key == "pedido.enviado":
        nota = data.get("nota_fiscal", "")
        atualizar_status(pedido_id, "Enviado", f"Nota fiscal {nota}", nota_fiscal=nota)


# Publica pedido.excluido para o Estoque devolver a reserva (e o Pagamento cancelar a cobrança).
def publicar_exclusao(channel, pedido_id: int, motivo: str) -> None:
    publish_signed_event(
        channel,
        ECOMMERCE_EXCHANGE,
        "pedido.excluido",
        {"pedido_id": pedido_id, "motivo": motivo},
        SERVICE,
        PRIVATE_KEY,
    )


def iniciar_consumidor():
    bindings = [
        (ECOMMERCE_EXCHANGE, "pedido.estoque_ok"),
        (ECOMMERCE_EXCHANGE, "estoque.indisponivel"),
        (ECOMMERCE_EXCHANGE, "pagamento.link_gerado"),
        (ECOMMERCE_EXCHANGE, "pagamento.aprovado"),
        (ECOMMERCE_EXCHANGE, "pagamento.recusado"),
        (ECOMMERCE_EXCHANGE, "pedido.enviado"),
        (ECOMMERCE_EXCHANGE, "promocao.gerada"),
    ]
    start_consumer("API Gateway (consumer)", "principal_queue", bindings, KEYS_DIR, handle_event)


# ---------------------------------------------------------------- Validações


def validar_email(email: str) -> str:
    email = email.strip().lower()
    if not EMAIL_RE.match(email):
        raise ValueError("e-mail invalido")
    return email


# ---------------------------------------------------------------- Resolvers: Query


@strawberry.type
class Query:
    # query { produtos(categoria: "A") { id nome preco quantidade } }
    @strawberry.field(description="Produtos disponíveis em estoque (consulta o MS Estoque via GraphQL)")
    async def produtos(self, categoria: str | None = None) -> list[Produto]:
        try:
            lista = await asyncio.to_thread(consultar_produtos, categoria)
        except EstoqueIndisponivel as erro:
            raise Exception(str(erro)) from erro
        return [Produto(**p) for p in lista]

    @strawberry.field(description="Pedidos de um cliente")
    def pedidos(self, cliente_id: str) -> list[Pedido]:
        with lock:
            return [para_pedido(p) for p in pedidos.values() if p["cliente_id"] == cliente_id]

    @strawberry.field(description="Um pedido pelo id, ou null se não existir")
    def pedido(self, id: int) -> Pedido | None:
        with lock:
            return para_pedido(pedidos[id]) if id in pedidos else None


# ---------------------------------------------------------------- Resolvers: Mutation


@strawberry.type
class Mutation:
    # mutation { criarPedido(clienteId: "abc", itens: [{produtoId: 1, quantidade: 2}]) { id status } }
    @strawberry.mutation(description="Cria o pedido e publica pedido.criado no RabbitMQ")
    async def criar_pedido(self, cliente_id: str, itens: list[ItemPedidoInput]) -> Pedido:
        global proximo_id

        cliente_id = cliente_id.strip()
        if not cliente_id:
            raise ValueError("clienteId e obrigatorio")
        if not itens:
            raise ValueError("itens deve ter ao menos um produto")
        if any(i.quantidade <= 0 for i in itens):
            raise ValueError("quantidade deve ser maior que zero")

        # Consulta o catálogo no MS Estoque (GraphQL) para validar os produtos e completar nome/preço.
        try:
            catalogo = {p["id"]: p for p in await asyncio.to_thread(consultar_produtos, None, True)}
        except EstoqueIndisponivel as erro:
            raise Exception(str(erro)) from erro

        itens_pedido = []
        for item in itens:
            produto = catalogo.get(item.produto_id)
            if produto is None:
                raise ValueError(f"produto {item.produto_id} nao existe")
            itens_pedido.append(
                {"produto_id": produto["id"], "nome": produto["nome"], "preco": produto["preco"], "quantidade": item.quantidade}
            )

        agora = datetime.now().isoformat(timespec="seconds")
        with lock:
            pedido_id = proximo_id
            proximo_id += 1
            SEQUENCIA_PATH.write_text(str(proximo_id))
            pedidos[pedido_id] = {
                "id": pedido_id,
                "cliente_id": cliente_id,
                "itens": itens_pedido,
                "total": round(sum(i["preco"] * i["quantidade"] for i in itens_pedido), 2),
                "status": "Pedido criado",
                "detalhe": "Aguardando confirmação do estoque",
                "pagamento_url": None,
                "nota_fiscal": None,
                "criado_em": agora,
                "historico": [{"status": "Pedido criado", "detalhe": "Aguardando confirmação do estoque", "em": agora}],
            }
            criado = para_pedido(pedidos[pedido_id])

        await asyncio.to_thread(
            publish_once,
            "pedido.criado",
            {
                "pedido_id": pedido_id,
                "cliente_id": cliente_id,
                "itens": [{"produto_id": i["produto_id"], "quantidade": i["quantidade"]} for i in itens_pedido],
            },
            SERVICE,
            PRIVATE_KEY,
        )
        print(f" [<] Pedido {pedido_id} criado pelo cliente {cliente_id}: publicado pedido.criado")
        return criado

    @strawberry.mutation(description="Cancela o pedido e publica pedido.excluido")
    async def cancelar_pedido(self, id: int) -> Pedido:
        with lock:
            pedido = pedidos.get(id)
            if pedido is None:
                raise ValueError("Pedido nao encontrado")
            status = pedido["status"]
            # Idempotente: cancelar de novo um pedido já cancelado não muda nada.
            if status == "Cancelado":
                return para_pedido(pedido)
        if status not in STATUS_CANCELAVEIS:
            raise ValueError(f"Pedido no status '{status}' nao pode ser cancelado")

        await asyncio.to_thread(publish_once, "pedido.excluido", {"pedido_id": id, "motivo": "Cancelado pelo cliente"}, SERVICE, PRIVATE_KEY)
        atualizar_status(id, "Cancelado", "Cancelado pelo cliente")
        print(f" [<] Pedido {id} cancelado pelo cliente: publicado pedido.excluido")
        with lock:
            return para_pedido(pedidos[id])

    # mutation { registrarInteresse(email: "a@b.com", categorias: [A, B]) { status } }
    @strawberry.mutation(description="Registra interesse em promoções e publica interesse.promocao")
    async def registrar_interesse(self, email: str, categorias: list[Categoria]) -> Interesse:
        email = validar_email(email)
        if not categorias:
            raise ValueError("escolha ao menos uma categoria")
        valores = [c.value for c in categorias]
        await asyncio.to_thread(publish_once, "interesse.promocao", {"acao": "inscrever", "email": email, "categorias": valores}, SERVICE, PRIVATE_KEY)
        print(f" [<] Interesse registrado: {email} -> {valores}")
        return Interesse(email=email, categorias=categorias, status="inscricao enviada")

    # Sem categorias (ou lista vazia) cancela o interesse em todas.
    @strawberry.mutation(description="Cancela o interesse em promoções (todas as categorias se nenhuma for informada)")
    async def cancelar_interesse(self, email: str, categorias: list[Categoria] | None = None) -> Interesse:
        email = validar_email(email)
        valores = [c.value for c in categorias or []]
        await asyncio.to_thread(publish_once, "interesse.promocao", {"acao": "cancelar", "email": email, "categorias": valores}, SERVICE, PRIVATE_KEY)
        print(f" [<] Interesse cancelado: {email} -> {valores or 'todas'}")
        return Interesse(email=email, categorias=categorias or list(Categoria), status="cancelamento enviado")


# ---------------------------------------------------------------- Resolvers: Subscription


@strawberry.type
class Subscription:
    # subscription { pedidoAtualizado(clienteId: "abc") { id status detalhe } }
    @strawberry.subscription(description="Cada mudança de estado dos pedidos do cliente, em tempo real")
    async def pedido_atualizado(self, cliente_id: str) -> AsyncGenerator[Pedido, None]:
        async for pedido in escutar(assinantes_pedidos, cliente_id, "pedidoAtualizado"):
            yield pedido

    # subscription { novaPromocao(email: "a@b.com") { produtoNome precoPromocional } }
    @strawberry.subscription(description="Promoções geradas nas categorias em que o e-mail está inscrito")
    async def nova_promocao(self, email: str) -> AsyncGenerator[Promocao, None]:
        async for promocao in escutar(assinantes_promocoes, validar_email(email), "novaPromocao"):
            yield promocao


# Erros de validação (ex.: produto inexistente) vão para o cliente no campo "errors";
# no log do Gateway basta uma linha, sem o traceback completo.
class SchemaGateway(strawberry.Schema):
    def process_errors(self, errors, execution_context=None) -> None:
        for erro in errors:
            print(f" [GraphQL] erro devolvido ao cliente: {erro.message}")


schema = SchemaGateway(query=Query, mutation=Mutation, subscription=Subscription)


# ---------------------------------------------------------------- Servidor


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global loop
    loop = asyncio.get_running_loop()
    threading.Thread(target=iniciar_consumidor, daemon=True).start()
    yield


app = FastAPI(title="API Gateway GraphQL", lifespan=lifespan)

# O frontend roda em outra origem (porta 8080). O navegador exige CORS no POST /graphql, e o
# Strawberry recusa WebSocket de outra origem (proteção contra cross-site WebSocket hijacking),
# então as duas regras liberam só a origem do frontend.
ORIGENS_FRONTEND = ["http://localhost:8080", "http://127.0.0.1:8080"]

app.add_middleware(CORSMiddleware, allow_origins=ORIGENS_FRONTEND, allow_methods=["*"], allow_headers=["*"])

# Endpoint único: POST /graphql (Query e Mutation) e WebSocket /graphql (Subscription).
# No navegador, GET /graphql abre o GraphiQL para testar as operações.
app.include_router(
    GraphQLRouter(schema, subscription_protocols=[GRAPHQL_TRANSPORT_WS_PROTOCOL], allowed_origins=ORIGENS_FRONTEND),
    prefix="/graphql",
)


def main():
    print(f" [*] API Gateway GraphQL em {GATEWAY_URL}/graphql")
    uvicorn.run(app, host="localhost", port=GATEWAY_PORT, log_level="warning")


if __name__ == "__main__":
    main()
