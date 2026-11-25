# Trabalho 5 - E-commerce com Microsserviços, RabbitMQ e GraphQL

Estudantes: Tainara Novaes e João Pedro Castilho

Evolução do Trab2: a comunicação **síncrona e em tempo real** passa a ser feita com **GraphQL**.
- O frontend conversa com o API Gateway por um **único endpoint `/graphql`**, usando **Queries**, **Mutations** e **Subscriptions** (pedidos e promoções em tempo real, por WebSocket).
- O Gateway consulta o MS Estoque também por **GraphQL**.
- O MS Promoções não envia mais e-mail: ele publica `promocao.gerada` no RabbitMQ, e o Gateway entrega a promoção pela Subscription a quem está inscrito na categoria.

Continuam iguais o **RabbitMQ** (com assinatura digital RSA em todas as mensagens) e a comunicação **REST/Webhook** com o Mock de Pagamento.

## Arquitetura

```
 Frontend (HTML/JS, :8080)
   │ POST /graphql (Query, Mutation)     ▲ WebSocket /graphql (Subscription)
   ▼                                     │ pedidoAtualizado, novaPromocao
 MS Principal / API Gateway GraphQL (:5000) ──GraphQL──► MS Estoque (:5001, /graphql, SQLite)
   │  publica / consome eventos assinados
   ▼
 RabbitMQ  (exchange Direct "eCommerce")
   ├── MS Estoque     ── reserva/devolve estoque
   ├── MS Pagamento (:5002) ──REST──► Mock de Pagamento (:5003)
   │        ▲                              │ usuário clica Aprovar/Recusar
   │        └────────── Webhook (POST) ────┘
   ├── MS Entrega     ── nota fiscal + envio
   └── MS Promoções   ── inscritos (SQLite) ── publica promocao.gerada
```

| Processo | Pasta | Porta | Comunicação |
| --- | --- | --- | --- |
| Frontend | `frontend/` | 8080 | GraphQL (HTTP + WebSocket) com o Gateway |
| MS Principal (API Gateway) | `principal/` | 5000 | **GraphQL** (FastAPI + Strawberry), cliente GraphQL do Estoque, RabbitMQ |
| MS Estoque | `estoque/` | 5001 | **GraphQL** (Query `produtos`), RabbitMQ, SQLite |
| MS Pagamento | `pagamento/` | 5002 | Webhook (REST), RabbitMQ, chama o Mock |
| MS Entrega | `entrega/` | — | RabbitMQ |
| MS Promoções | `promocoes/` | — | RabbitMQ, SQLite, cliente GraphQL do Estoque |
| Mock de Pagamento | `mock_pagamento/` | 5003 | Só HTTP/REST (sistema externo, sem RabbitMQ) |

## Pré-requisitos

- Python 3.10+
- RabbitMQ rodando em `localhost:5672`

## Instalação

```powershell
pip install -r requirements.txt
python scripts/generate_keys.py
```

O `.env` é opcional. Ele só serve para mudar `PROMOCAO_INTERVALO`, o intervalo em segundos entre promoções (padrão: 30).

## Execução

Tudo de uma vez (abre uma janela por processo; se algo já estiver rodando, avisa e não sobe nada):

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_all.ps1
```

Ou manualmente, um terminal para cada:

```powershell
python estoque/main.py
python pagamento/main.py
python entrega/main.py
python promocoes/main.py
python mock_pagamento/main.py
python principal/main.py
python -m http.server 8080 --directory frontend   # só serve os arquivos estáticos
```

Depois abra **http://localhost:8080**.

**GraphiQL:** abrindo **http://localhost:5000/graphql** (Gateway) ou **http://localhost:5001/graphql** (Estoque) no navegador, aparece uma IDE para escrever e rodar Queries, Mutations e Subscriptions, com o schema documentado. É útil para mostrar na defesa.

Teste automático do fluxo completo (com tudo rodando):

```powershell
python scripts/test_flow.py
```

Para voltar ao estado inicial, pare tudo e apague `estoque/estoque.db`, `promocoes/promocoes.db` e `principal/proximo_pedido.txt` (os três juntos).

## API GraphQL do Gateway (`http://localhost:5000/graphql`)

### Queries
| Operação | O que faz |
| --- | --- |
| `produtos(categoria: String)` | Produtos disponíveis em estoque (o Gateway consulta o MS Estoque via GraphQL) |
| `pedidos(clienteId: String!)` | Pedidos do cliente |
| `pedido(id: Int!)` | Um pedido, ou `null` |

### Mutations
| Operação | O que faz | Evento publicado |
| --- | --- | --- |
| `criarPedido(clienteId, itens: [{produtoId, quantidade}])` | Cria o pedido | `pedido.criado` |
| `cancelarPedido(id)` | Cancela o pedido (antes de pagar) | `pedido.excluido` |
| `registrarInteresse(email, categorias: [A, B])` | Inscreve em promoções por categoria | `interesse.promocao` (acao `inscrever`) |
| `cancelarInteresse(email, categorias)` | Cancela as categorias informadas (ou todas, sem `categorias`) | `interesse.promocao` (acao `cancelar`) |

### Subscriptions (WebSocket, protocolo `graphql-transport-ws`)
| Operação | O que entrega |
| --- | --- |
| `pedidoAtualizado(clienteId)` | Cada mudança de estado dos pedidos do cliente: Estoque confirmado, Aguardando pagamento (com o link), Pagamento aprovado/recusado, Enviado, Estoque indisponível, Cancelado |
| `novaPromocao(email)` | Promoções geradas **só nas categorias em que o e-mail está inscrito** |

Exemplos para colar no GraphiQL:

```graphql
query {
  produtos(categoria: "A") { id nome preco quantidade }
}

mutation {
  criarPedido(clienteId: "demo", itens: [{produtoId: 2, quantidade: 1}]) {
    id status total
  }
}

subscription {
  pedidoAtualizado(clienteId: "demo") { id status detalhe pagamentoUrl }
}
```

### MS Estoque (`http://localhost:5001/graphql`)
`produtos(categoria: String, todos: Boolean = false)` e `produto(id: Int!)`. O Gateway e o MS Promoções consomem essa Query pelo cliente em `shared/estoque_client.py`.

### Continuam REST
- MS Pagamento (`:5002`): `POST /webhook/pagamento` com `{"cobranca_id", "pedido_id", "status": "APROVADO"|"RECUSADO"}`.
- Mock de Pagamento (`:5003`): `POST /cobrancas` (201 + `checkout_url`), `GET /cobrancas/{id}`, `GET /checkout/{id}` (página com os botões).

## Fluxo de um pedido

1. Ao abrir a loja, o frontend abre o WebSocket e assina `pedidoAtualizado(clienteId)`.
2. Frontend → Mutation `criarPedido` → o Gateway valida o pedido (consultando o Estoque via GraphQL) e publica `pedido.criado`.
3. **Estoque** reserva os itens no SQLite → `pedido.estoque_ok` (com `valor_total`) ou `estoque.indisponivel`.
4. **Pagamento** consome `pedido.estoque_ok`, chama `POST /cobrancas` no Mock passando a sua `webhook_url`, recebe a `checkout_url` e publica `pagamento.link_gerado`.
5. O Gateway entrega o pedido pela Subscription com `pagamentoUrl` e `podePagar: true`. O frontend leva para o checkout a aba aberta no "Finalizar pedido" (o botão "Pagar" também fica disponível).
6. No Mock, o usuário clica em **Pagamento Aprovado/Recusado** → o Mock faz `POST /webhook/pagamento` → `pagamento.aprovado` ou `pagamento.recusado`.
7. **Entrega** consome `pagamento.aprovado`, simula nota fiscal + despacho → `pedido.enviado`.
8. Estoque indisponível, pagamento recusado ou `cancelarPedido` → Gateway publica `pedido.excluido` → Estoque devolve a reserva e Pagamento cancela a cobrança.

## Fluxo de uma promoção

1. Frontend → Mutation `registrarInteresse(email, categorias)` → Gateway publica `interesse.promocao`, e o frontend assina `novaPromocao(email)`.
2. **MS Promoções** consome `interesse.promocao` e grava a inscrição no SQLite.
3. A cada `PROMOCAO_INTERVALO` segundos, o MS Promoções sorteia uma categoria com inscritos, escolhe um produto disponível (consultando o Estoque via GraphQL) e publica **`promocao.gerada`** com a promoção e a lista de e-mails inscritos naquela categoria (`destinatarios`).
4. O Gateway consome `promocao.gerada` e entrega a promoção **só** nas Subscriptions `novaPromocao` desses e-mails. Quem não está inscrito na categoria não recebe.

## Eventos no RabbitMQ (exchange `eCommerce`, Direct)

| Routing key | Publicado por | Consumido por |
| --- | --- | --- |
| `pedido.criado` | Principal | Estoque |
| `pedido.excluido` | Principal | Estoque, Pagamento |
| `interesse.promocao` | Principal | Promoções |
| `pedido.estoque_ok` | Estoque | Pagamento, Principal |
| `estoque.indisponivel` | Estoque | Principal |
| `pagamento.link_gerado` | Pagamento | Principal |
| `pagamento.aprovado` | Pagamento | Entrega, Principal |
| `pagamento.recusado` | Pagamento | Principal |
| `pedido.enviado` | Entrega | Principal |
| **`promocao.gerada`** (novo) | Promoções | Principal |

Toda mensagem vai no envelope `{"data": {...,"origin": "<serviço>"}, "Signature": "<RSA-SHA256 base64>"}`. Quem consome verifica a assinatura com a chave pública do serviço de origem (`shared/events.py`) e descarta a mensagem se ela for inválida.

## O que mudou do Trab2 para o Trab5

| Antes (Trab2) | Agora (Trab5) |
| --- | --- |
| Vários endpoints REST no Gateway (`GET /produtos`, `POST /pedidos`, `DELETE /interesses/...`) | **Um único endpoint `/graphql`** com Queries e Mutations |
| SSE avulso em `GET /eventos` (só pedidos) | **GraphQL Subscriptions** via WebSocket: `pedidoAtualizado` e `novaPromocao` |
| Gateway em Flask | Gateway em **FastAPI + Strawberry** (assíncrono, para manter várias conexões WebSocket abertas) |
| Gateway → Estoque por REST (`GET /produtos`) | Gateway → Estoque por **GraphQL** (Query `produtos`) |
| Promoções enviava e-mail pela API Resend | Promoções publica **`promocao.gerada`** no RabbitMQ; o Gateway entrega pela Subscription |
| Botões guiados por `_links` (HATEOAS) | Botões guiados pelos campos `podeCancelar` / `podePagar`, calculados no servidor |
| Status HTTP indicavam o resultado (201, 404, 409...) | Em GraphQL a resposta costuma ser HTTP 200; os erros vêm no campo **`errors`** |

**Duas correções de robustez feitas neste trabalho** (os problemas já existiam no Trab2):
- **Reconexão com o RabbitMQ** (`shared/rabbit.py`, `start_consumer`): se a conexão cair (broker reiniciado, rede, hibernação), o consumidor reconecta em 3 s. Antes, a thread morria em silêncio e o serviço parava de processar eventos. As mensagens publicadas nesse meio-tempo esperam na fila durável.
- **Número do pedido persistido** (`principal/proximo_pedido.txt`): antes, ao reiniciar o Gateway, os pedidos voltavam a começar do #1 e colidiam com reservas antigas guardadas no Estoque, que então não dava baixa no produto.

## Roteiro para a defesa (conceitos da aula)

**GraphQL x REST**
- **Endpoint único** (`/graphql`) em vez de um endpoint por recurso. A operação vai no corpo do POST: `{"query": "...", "variables": {...}}`.
- **O cliente define os campos** da resposta. O frontend pede só o que vai mostrar, e o `test_flow.py` pede menos campos ainda, para o mesmo tipo `Pedido`. Isso evita *over-fetching* (receber dados demais).
- Uma consulta pode trazer dados aninhados (`pedido { itens { nome } historico { status } }`) numa única requisição, evitando *under-fetching* (precisar de várias requisições).
- **Schema** fortemente tipado (SDL) como contrato entre cliente e servidor. Ex.: `categorias: [Categoria!]!` é um *enum*: se o cliente mandar `"D"`, o GraphQL recusa antes de chegar ao código.
- **Resolvers** são as funções que buscam cada campo: `Query.produtos` chama o Estoque, `Mutation.criarPedido` publica no RabbitMQ, e `Subscription.pedidoAtualizado` espera numa fila.

**Query, Mutation e Subscription**
- **Query** = leitura (equivale ao GET). **Mutation** = escrita (POST/PUT/DELETE) e pode devolver o dado alterado na hora: `criarPedido` já devolve o pedido criado.
- **Subscription** mantém a conexão aberta e o servidor envia dados quando acontece um evento. O cliente não precisa fazer polling.

**Como a Subscription funciona por dentro**
- **Transporte WebSocket**, protocolo `graphql-transport-ws`. O frontend implementa o protocolo na classe `ClienteSubscriptions` (`frontend/app.js`): `connection_init` → `connection_ack` → `subscribe` (com a query) → várias mensagens `next` → `complete`.
- No Gateway, cada Subscription aberta tem uma `asyncio.Queue`. A thread do RabbitMQ não pode mexer no event loop direto, então usa `loop.call_soon_threadsafe` para colocar o dado na fila, e o resolver (um *async generator*) faz `yield` para o cliente.
- O Strawberry só aceita WebSocket da origem do frontend (`allowed_origins`). Isso é proteção contra *cross-site WebSocket hijacking*: o CORS não vale para WebSocket.

**Filtro das promoções**
- O MS Promoções é quem sabe quem está inscrito em cada categoria, por isso manda em `promocao.gerada` a lista `destinatarios`. O Gateway só repassa para as Subscriptions `novaPromocao` desses e-mails.

**Mensageria e segurança (Trab1/Trab2, sem mudança)**
- O Gateway não chama Estoque, Pagamento ou Entrega no fluxo do pedido: só publica e consome eventos assinados com RSA.
- A única chamada síncrona interna é a consulta de produtos ao Estoque, agora em GraphQL.

## Estrutura do projeto

```
├── frontend/          # index.html, style.css, app.js (cliente GraphQL + Subscriptions)
├── principal/         # API Gateway GraphQL (FastAPI + Strawberry) + RabbitMQ
├── estoque/           # GraphQL (Flask + Strawberry) + SQLite + RabbitMQ
├── pagamento/         # Webhook + RabbitMQ + cliente do Mock
├── entrega/           # RabbitMQ
├── promocoes/         # RabbitMQ + SQLite, publica promocao.gerada
├── mock_pagamento/    # Provedor de pagamento simulado (externo, REST)
├── shared/            # crypto, events, rabbit, config, catalog, estoque_client (GraphQL)
├── scripts/           # generate_keys.py, start_all.ps1, test_flow.py
└── requirements.txt
```
