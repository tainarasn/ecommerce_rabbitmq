// Frontend da loja: conversa com o API Gateway por um único endpoint GraphQL (/graphql).
// - Queries e Mutations: POST /graphql com {query, variables} (fetch).
// - Subscriptions: WebSocket em /graphql com o protocolo graphql-transport-ws.

const API = "http://localhost:5000";
const GRAPHQL_HTTP = `${API}/graphql`;
const GRAPHQL_WS = API.replace(/^http/, "ws") + "/graphql";

// Identificador do cliente, guardado no navegador para reencontrar os pedidos após recarregar.
const clienteId = obterClienteId();

const estado = {
  produtos: [],
  catalogo: new Map(), // produto_id -> produto (cache para o carrinho, mesmo com filtro ativo)
  categoria: "",
  carrinho: new Map(), // produto_id -> quantidade
  pedidos: new Map(),  // pedido_id -> pedido
  abasPagamento: new Map(), // pedido_id -> aba aberta aguardando a URL do checkout
  promocoes: [],       // promoções recebidas pela Subscription
  emailPromocoes: lerLocal("email_promocoes"),
  pararPromocoes: null, // função que encerra a Subscription de promoções atual
};

const STATUS_CLASSE = {
  "Pedido criado": "neutro",
  "Estoque confirmado": "info",
  "Aguardando pagamento": "alerta",
  "Pagamento aprovado": "ok",
  "Enviado": "ok",
  "Estoque indisponível": "erro",
  "Pagamento recusado": "erro",
  "Cancelado": "erro",
};

// ------------------------------------------------------------------ operações GraphQL

// Campos do pedido pedidos em todas as operações (o cliente escolhe o que quer receber).
const CAMPOS_PEDIDO = `
  id status detalhe total pagamentoUrl notaFiscal podeCancelar podePagar
  itens { produtoId nome quantidade }
  historico { status detalhe em }
`;

const Q_PRODUTOS = `query Produtos($categoria: String) {
  produtos(categoria: $categoria) { id nome categoria preco quantidade }
}`;

const Q_PEDIDOS = `query Pedidos($clienteId: String!) {
  pedidos(clienteId: $clienteId) { ${CAMPOS_PEDIDO} }
}`;

const M_CRIAR_PEDIDO = `mutation CriarPedido($clienteId: String!, $itens: [ItemPedidoInput!]!) {
  criarPedido(clienteId: $clienteId, itens: $itens) { ${CAMPOS_PEDIDO} }
}`;

const M_CANCELAR_PEDIDO = `mutation CancelarPedido($id: Int!) {
  cancelarPedido(id: $id) { id status }
}`;

const M_REGISTRAR_INTERESSE = `mutation RegistrarInteresse($email: String!, $categorias: [Categoria!]!) {
  registrarInteresse(email: $email, categorias: $categorias) { email categorias status }
}`;

const M_CANCELAR_INTERESSE = `mutation CancelarInteresse($email: String!, $categorias: [Categoria!]) {
  cancelarInteresse(email: $email, categorias: $categorias) { email categorias status }
}`;

const S_PEDIDO_ATUALIZADO = `subscription PedidoAtualizado($clienteId: String!) {
  pedidoAtualizado(clienteId: $clienteId) { ${CAMPOS_PEDIDO} }
}`;

const S_NOVA_PROMOCAO = `subscription NovaPromocao($email: String!) {
  novaPromocao(email: $email) {
    promocaoId produtoNome categoria descontoPercentual precoOriginal precoPromocional geradaEm
  }
}`;

// Executa uma Query ou Mutation: sempre POST no mesmo endpoint. Erros vêm no campo "errors".
async function graphql(query, variables = {}) {
  const resposta = await fetch(GRAPHQL_HTTP, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query, variables }),
  });
  const corpo = await resposta.json();
  if (corpo.errors?.length) throw new Error(corpo.errors[0].message);
  return corpo.data;
}

// Cliente mínimo do protocolo graphql-transport-ws (usado pelas Subscriptions).
// Mensagens: connection_init -> connection_ack; subscribe -> next... ; complete; ping/pong.
class ClienteSubscriptions {
  constructor(url, aoMudarConexao) {
    this.url = url;
    this.aoMudarConexao = aoMudarConexao;
    this.assinaturas = new Map(); // id -> {query, variables, aoReceber}
    this.proximoId = 1;
    this.pronto = false;
    this.conectar();
  }

  conectar() {
    this.ws = new WebSocket(this.url, "graphql-transport-ws");
    this.ws.onopen = () => this.enviar({ type: "connection_init" });
    this.ws.onmessage = (evento) => {
      const msg = JSON.parse(evento.data);
      if (msg.type === "connection_ack") {
        this.pronto = true;
        this.aoMudarConexao(true);
        // (Re)envia todas as assinaturas ativas, inclusive depois de uma reconexão.
        for (const [id, a] of this.assinaturas) this.enviarSubscribe(id, a);
      } else if (msg.type === "next") {
        const a = this.assinaturas.get(msg.id);
        if (!a) return;
        if (msg.payload.errors?.length) return toast(msg.payload.errors[0].message, "erro");
        a.aoReceber(msg.payload.data);
      } else if (msg.type === "error") {
        toast(`Subscription recusada: ${msg.payload?.[0]?.message || "erro"}`, "erro");
      } else if (msg.type === "ping") {
        this.enviar({ type: "pong" });
      }
    };
    // Se a conexão cair (ex.: Gateway reiniciado), tenta de novo em 2 s.
    this.ws.onclose = () => {
      this.pronto = false;
      this.aoMudarConexao(false);
      setTimeout(() => this.conectar(), 2000);
    };
  }

  enviar(mensagem) {
    this.ws.send(JSON.stringify(mensagem));
  }

  enviarSubscribe(id, a) {
    this.enviar({ id, type: "subscribe", payload: { query: a.query, variables: a.variables } });
  }

  // Abre uma Subscription; devolve uma função que a encerra (mensagem "complete").
  assinar(query, variables, aoReceber) {
    const id = String(this.proximoId++);
    const assinatura = { query, variables, aoReceber };
    this.assinaturas.set(id, assinatura);
    if (this.pronto) this.enviarSubscribe(id, assinatura);
    return () => {
      this.assinaturas.delete(id);
      if (this.pronto) this.enviar({ id, type: "complete" });
    };
  }
}

// ------------------------------------------------------------------ utilidades

function lerLocal(chave) {
  try { return localStorage.getItem(chave); } catch (e) { return null; }
}

function gravarLocal(chave, valor) {
  try { localStorage.setItem(chave, valor); } catch (e) { /* navegação privada */ }
}

function obterClienteId() {
  let id = lerLocal("cliente_id");
  if (!id) {
    id = "cli-" + Math.random().toString(36).slice(2, 8);
    gravarLocal("cliente_id", id);
  }
  return id;
}

const moeda = (v) => Number(v).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });

function esc(texto) {
  const div = document.createElement("div");
  div.textContent = String(texto ?? "");
  return div.innerHTML;
}

function toast(mensagem, tipo = "") {
  const el = document.createElement("div");
  el.className = `toast ${tipo}`;
  el.textContent = mensagem;
  document.getElementById("toasts").appendChild(el);
  setTimeout(() => el.remove(), 4500);
}

// ------------------------------------------------------------------ catálogo

async function carregarProdutos() {
  try {
    const { produtos } = await graphql(Q_PRODUTOS, { categoria: estado.categoria || null });
    estado.produtos = produtos;
    produtos.forEach((p) => estado.catalogo.set(p.id, p));
    renderProdutos();
    renderCarrinho();
  } catch (e) {
    document.getElementById("produtos").innerHTML = `<p class="vazio">Não foi possível carregar os produtos (${esc(e.message)}).</p>`;
  }
}

function renderProdutos() {
  const el = document.getElementById("produtos");
  if (!estado.produtos.length) {
    el.innerHTML = `<p class="vazio">Nenhum produto disponível.</p>`;
    return;
  }
  el.innerHTML = estado.produtos.map((p) => `
    <article class="produto">
      <span class="categoria">Categoria ${esc(p.categoria)}</span>
      <h4>${esc(p.nome)}</h4>
      <span class="preco">${moeda(p.preco)}</span>
      <span class="estoque">${p.quantidade} em estoque</span>
      <div class="acoes">
        <input type="number" min="1" max="${p.quantidade}" value="1" id="qtd-${p.id}" aria-label="Quantidade">
        <button class="botao primario" data-adicionar="${p.id}">Adicionar</button>
      </div>
    </article>`).join("");
}

// ------------------------------------------------------------------ carrinho

function adicionarAoCarrinho(produtoId) {
  const qtd = parseInt(document.getElementById(`qtd-${produtoId}`).value, 10);
  if (!qtd || qtd <= 0) return toast("Quantidade inválida", "erro");
  estado.carrinho.set(produtoId, (estado.carrinho.get(produtoId) || 0) + qtd);
  renderCarrinho();
}

function renderCarrinho() {
  const lista = document.getElementById("carrinho");
  let total = 0;
  const linhas = [];
  for (const [id, qtd] of estado.carrinho) {
    const p = estado.catalogo.get(id);
    const nome = p ? p.nome : `Produto ${id}`;
    if (p) total += p.preco * qtd;
    linhas.push(`<li><span>${qtd}× ${esc(nome)}</span><span>${p ? moeda(p.preco * qtd) : ""}
      <button title="Remover" data-remover="${id}">✕</button></span></li>`);
  }
  lista.innerHTML = linhas.join("") || `<li class="vazio">Carrinho vazio</li>`;
  document.getElementById("carrinho-total").textContent = moeda(total);
  document.getElementById("finalizar").disabled = estado.carrinho.size === 0;
}

// Mutation criarPedido. A aba de pagamento é aberta já no clique (gesto do usuário, para não
// ser bloqueada como pop-up) e recebe a URL do checkout quando ela chegar pela Subscription.
async function finalizarPedido() {
  const itens = [...estado.carrinho].map(([produtoId, quantidade]) => ({ produtoId, quantidade }));
  const aba = window.open("", "_blank");
  if (aba) {
    aba.document.write(`<title>Aguardando pagamento…</title><body style="font-family:system-ui;display:grid;place-items:center;height:90vh;color:#555">
      <p>Reservando o estoque e gerando a cobrança…</p></body>`);
  }
  try {
    const { criarPedido: pedido } = await graphql(M_CRIAR_PEDIDO, { clienteId, itens });
    estado.pedidos.set(pedido.id, pedido);
    if (aba) estado.abasPagamento.set(pedido.id, aba);
    estado.carrinho.clear();
    renderCarrinho();
    renderPedidos(pedido.id);
    toast(`Pedido #${pedido.id} criado`);
  } catch (e) {
    if (aba) aba.close();
    toast(`Erro ao criar pedido: ${e.message}`, "erro");
  }
}

// ------------------------------------------------------------------ pedidos

async function carregarPedidos() {
  try {
    const { pedidos } = await graphql(Q_PEDIDOS, { clienteId });
    estado.pedidos = new Map(pedidos.map((p) => [p.id, p]));
    renderPedidos();
  } catch (e) {
    toast(`Não foi possível carregar os pedidos: ${e.message}`, "erro");
  }
}

function renderPedidos(destacar) {
  const el = document.getElementById("pedidos");
  const lista = [...estado.pedidos.values()].sort((a, b) => b.id - a.id);
  if (!lista.length) {
    el.innerHTML = `<p class="vazio">Nenhum pedido ainda.</p>`;
    return;
  }
  el.innerHTML = lista.map((p) => {
    const itens = p.itens.map((i) => `${i.quantidade}× ${esc(i.nome)}`).join(", ");
    // O servidor diz quais ações estão disponíveis no estado atual (podePagar / podeCancelar).
    const acoes = [
      p.podePagar ? `<a class="botao sucesso" href="${esc(p.pagamentoUrl)}" target="_blank">Pagar</a>` : "",
      p.podeCancelar ? `<button class="botao perigo" data-cancelar="${p.id}">Cancelar pedido</button>` : "",
    ].join("");
    const historico = p.historico.map((h) =>
      `<li><b>${esc(h.status)}</b> · ${esc(h.em.slice(11))} — ${esc(h.detalhe)}</li>`).join("");
    return `
      <article class="pedido ${p.id === destacar ? "destaque" : ""}">
        <div class="pedido-topo">
          <h4>Pedido #${p.id} · ${moeda(p.total)}</h4>
          <span class="badge ${STATUS_CLASSE[p.status] || "neutro"}">${esc(p.status)}</span>
        </div>
        <div class="itens">${itens}</div>
        <div class="detalhe">${esc(p.detalhe)}</div>
        ${acoes ? `<div class="acoes">${acoes}</div>` : ""}
        <details><summary class="ajuda">Histórico</summary><ul class="linha-tempo">${historico}</ul></details>
      </article>`;
  }).join("");
}

async function cancelarPedido(id) {
  try {
    await graphql(M_CANCELAR_PEDIDO, { id });
    toast(`Pedido #${id} cancelado`);
  } catch (e) {
    toast(`Não foi possível cancelar: ${e.message}`, "erro");
  }
}

// Chamado a cada mensagem da Subscription pedidoAtualizado.
function aoAtualizarPedido({ pedidoAtualizado: pedido }) {
  estado.pedidos.set(pedido.id, pedido);
  renderPedidos(pedido.id);
  tratarAbaPagamento(pedido);

  const tipo = STATUS_CLASSE[pedido.status] === "erro" ? "erro" : STATUS_CLASSE[pedido.status] === "ok" ? "ok" : "";
  toast(`Pedido #${pedido.id}: ${pedido.status}`, tipo);
  if (["Estoque confirmado", "Cancelado", "Estoque indisponível", "Pagamento recusado"].includes(pedido.status)) {
    carregarProdutos(); // estoque mudou (reserva ou devolução)
  }
}

// Leva a aba aberta no "Finalizar pedido" para o checkout do Mock de Pagamento.
function tratarAbaPagamento(pedido) {
  const aba = estado.abasPagamento.get(pedido.id);
  if (!aba) return;
  if (aba.closed) {
    estado.abasPagamento.delete(pedido.id);
  } else if (pedido.podePagar) {
    aba.location.href = pedido.pagamentoUrl;
    estado.abasPagamento.delete(pedido.id);
  } else if (["Estoque indisponível", "Pagamento recusado", "Cancelado"].includes(pedido.status)) {
    aba.close();
    estado.abasPagamento.delete(pedido.id);
  }
}

// ------------------------------------------------------------------ promoções

function categoriasMarcadas() {
  return [...document.querySelectorAll("#form-interesse input[type=checkbox]:checked")].map((c) => c.value);
}

async function inscrever(evento) {
  evento.preventDefault();
  const email = document.getElementById("email").value.trim().toLowerCase();
  const categorias = categoriasMarcadas();
  if (!categorias.length) return toast("Marque ao menos uma categoria", "erro");
  try {
    await graphql(M_REGISTRAR_INTERESSE, { email, categorias });
    toast(`Inscrição enviada: ${categorias.join(", ")}`, "ok");
    assinarPromocoes(email);
  } catch (e) {
    toast(`Erro: ${e.message}`, "erro");
  }
}

async function cancelarInteresse() {
  const email = document.getElementById("email").value.trim().toLowerCase();
  if (!email) return toast("Informe o e-mail", "erro");
  const categorias = categoriasMarcadas();
  try {
    // Sem categorias marcadas, envia null: o Gateway cancela todas.
    await graphql(M_CANCELAR_INTERESSE, { email, categorias: categorias.length ? categorias : null });
    toast(`Interesse cancelado: ${categorias.join(", ") || "todas as categorias"}`);
  } catch (e) {
    toast(`Erro: ${e.message}`, "erro");
  }
}

// Abre (ou troca) a Subscription novaPromocao para o e-mail inscrito.
function assinarPromocoes(email) {
  if (!email) return;
  if (estado.pararPromocoes && estado.emailPromocoes === email) return;
  if (estado.pararPromocoes) estado.pararPromocoes();
  estado.emailPromocoes = email;
  gravarLocal("email_promocoes", email);
  estado.pararPromocoes = subscriptions.assinar(S_NOVA_PROMOCAO, { email }, ({ novaPromocao: p }) => {
    estado.promocoes.unshift(p);
    estado.promocoes = estado.promocoes.slice(0, 10);
    renderPromocoes();
    toast(`Promoção: ${p.produtoNome} com ${p.descontoPercentual}% OFF`, "ok");
  });
  renderPromocoes();
}

function renderPromocoes() {
  const el = document.getElementById("promocoes-recebidas");
  const quem = estado.emailPromocoes ? `Recebendo para <b>${esc(estado.emailPromocoes)}</b>` : "Inscreva-se para receber promoções aqui, em tempo real.";
  const itens = estado.promocoes.map((p) => `
    <li>
      <span><b>${esc(p.produtoNome)}</b> <span class="ajuda">· cat. ${esc(p.categoria)} · ${esc(p.geradaEm.slice(11))}</span></span>
      <span><s class="ajuda">${moeda(p.precoOriginal)}</s> <b>${moeda(p.precoPromocional)}</b> <span class="badge ok">${p.descontoPercentual}%</span></span>
    </li>`).join("");
  el.innerHTML = `<p class="ajuda">${quem}</p><ul class="lista-promocoes">${itens}</ul>`;
}

// ------------------------------------------------------------------ conexão das Subscriptions

const indicador = document.getElementById("conexao-status");
const subscriptions = new ClienteSubscriptions(GRAPHQL_WS, (conectado) => {
  indicador.className = `sse ${conectado ? "on" : "off"}`;
  indicador.textContent = conectado ? "Subscriptions conectadas" : "Subscriptions reconectando…";
});

// ------------------------------------------------------------------ eventos da página

document.getElementById("cliente-id").textContent = clienteId;
if (estado.emailPromocoes) document.getElementById("email").value = estado.emailPromocoes;

document.getElementById("produtos").addEventListener("click", (e) => {
  const id = e.target.dataset.adicionar;
  if (id) adicionarAoCarrinho(Number(id));
});
document.getElementById("carrinho").addEventListener("click", (e) => {
  const id = e.target.dataset.remover;
  if (id) { estado.carrinho.delete(Number(id)); renderCarrinho(); }
});
document.getElementById("pedidos").addEventListener("click", (e) => {
  const id = e.target.dataset.cancelar;
  if (id) cancelarPedido(Number(id));
});
document.getElementById("filtros").addEventListener("click", (e) => {
  if (!e.target.dataset || e.target.dataset.categoria === undefined) return;
  estado.categoria = e.target.dataset.categoria;
  document.querySelectorAll("#filtros .chip").forEach((c) => c.classList.toggle("ativo", c === e.target));
  carregarProdutos();
});
document.getElementById("finalizar").addEventListener("click", finalizarPedido);
document.getElementById("form-interesse").addEventListener("submit", inscrever);
document.getElementById("cancelar-interesse").addEventListener("click", cancelarInteresse);

renderCarrinho();
renderPromocoes();
carregarProdutos();
carregarPedidos();
subscriptions.assinar(S_PEDIDO_ATUALIZADO, { clienteId }, aoAtualizarPedido);
if (estado.emailPromocoes) {
  const email = estado.emailPromocoes;
  estado.emailPromocoes = null;
  assinarPromocoes(email);
}
