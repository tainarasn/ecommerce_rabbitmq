"""Microsserviço de promoções: consome interesse.promocao para manter os inscritos (SQLite),
gera promoções periodicamente e publica promocao.gerada no RabbitMQ. O MS Principal consome
esse evento e entrega a promoção aos interessados via GraphQL Subscription."""

import random
import sqlite3
import sys
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from shared.catalog import PRODUTOS
from shared.config import PROMOCAO_INTERVALO
from shared.estoque_client import EstoqueIndisponivel, consultar_produtos
from shared.rabbit import ECOMMERCE_EXCHANGE, publish_once, start_consumer

SERVICE = "promocoes"
KEYS_DIR = Path(__file__).resolve().parent / "keys"
PRIVATE_KEY = KEYS_DIR / f"{SERVICE}_private.pem"
DB_PATH = Path(__file__).resolve().parent / "promocoes.db"

DESCONTOS = [10, 15, 20, 25, 30]


def conectar() -> sqlite3.Connection:
    return sqlite3.connect(DB_PATH)


def inicializar_banco() -> None:
    with conectar() as conn:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS interesses (
                email TEXT NOT NULL,
                categoria TEXT NOT NULL,
                PRIMARY KEY (email, categoria)
            )"""
        )


# ---------------------------------------------------------------- RabbitMQ (consumo)


# interesse.promocao: {"acao": "inscrever"|"cancelar", "email": "...", "categorias": [...]}
def handle_event(ch, method, properties, data):
    acao = data.get("acao")
    email = data.get("email")
    categorias = data.get("categorias") or []

    with conectar() as conn:
        if acao == "inscrever":
            conn.executemany("INSERT OR IGNORE INTO interesses (email, categoria) VALUES (?, ?)", [(email, c) for c in categorias])
            print(f" [x] {email} inscrito nas categorias {categorias}")
        elif acao == "cancelar":
            if categorias:
                conn.executemany("DELETE FROM interesses WHERE email = ? AND categoria = ?", [(email, c) for c in categorias])
            else:
                conn.execute("DELETE FROM interesses WHERE email = ?", (email,))
            print(f" [x] {email} cancelou interesse em {categorias or 'todas as categorias'}")


def iniciar_consumidor():
    bindings = [(ECOMMERCE_EXCHANGE, "interesse.promocao")]
    start_consumer("Microsservico Promocoes", "promocoes_queue", bindings, KEYS_DIR, handle_event)


# ---------------------------------------------------------------- Geração de promoções


# Busca os produtos disponíveis no MS Estoque (GraphQL); se estiver fora do ar, usa o catálogo base.
def produtos_disponiveis() -> list[dict]:
    try:
        return consultar_produtos()
    except EstoqueIndisponivel:
        return [{"id": pid, **info} for pid, info in PRODUTOS.items()]


def interessados(categoria: str) -> list[str]:
    with conectar() as conn:
        return [r[0] for r in conn.execute("SELECT email FROM interesses WHERE categoria = ?", (categoria,))]


# Sorteia uma categoria que tenha inscritos, cria a promoção e publica promocao.gerada
# com a lista de e-mails interessados (o Gateway usa essa lista para filtrar a entrega).
def gerar_e_publicar() -> None:
    with conectar() as conn:
        com_inscritos = [r[0] for r in conn.execute("SELECT DISTINCT categoria FROM interesses")]
    if not com_inscritos:
        print(" [x] Nenhum consumidor inscrito ainda. Promocao nao gerada.")
        return

    categoria = random.choice(com_inscritos)
    produtos = [p for p in produtos_disponiveis() if p["categoria"] == categoria]
    if not produtos:
        print(f" [x] Nenhum produto disponivel na categoria {categoria}.")
        return

    produto = random.choice(produtos)
    desconto = random.choice(DESCONTOS)
    destinatarios = interessados(categoria)
    promocao = {
        "promocao_id": uuid.uuid4().hex[:8],
        "produto_id": produto["id"],
        "produto_nome": produto["nome"],
        "categoria": categoria,
        "desconto_percentual": desconto,
        "preco_original": produto["preco"],
        "preco_promocional": round(produto["preco"] * (1 - desconto / 100), 2),
        "gerada_em": datetime.now().isoformat(timespec="seconds"),
        "destinatarios": destinatarios,
    }

    publish_once("promocao.gerada", promocao, SERVICE, PRIVATE_KEY)
    print(
        f" [x] promocao.gerada: {produto['nome']} (cat. {categoria}) {desconto}% OFF "
        f"-> {len(destinatarios)} inscrito(s)"
    )


def main():
    inicializar_banco()
    threading.Thread(target=iniciar_consumidor, daemon=True).start()
    print(f" [*] Gerando promocoes a cada {PROMOCAO_INTERVALO}s e publicando promocao.gerada no RabbitMQ")
    try:
        while True:
            time.sleep(PROMOCAO_INTERVALO)
            gerar_e_publicar()
    except KeyboardInterrupt:
        print("\n [*] Microsservico Promocoes encerrado.")


if __name__ == "__main__":
    main()
