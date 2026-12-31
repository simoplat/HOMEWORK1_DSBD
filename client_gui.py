"""Client web minimale (solo stdlib) per testare la piattaforma."""
import json
import threading
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


URLS = {
    "users": "http://localhost:8001",
    "market": "http://localhost:8002",
    "portfolio": "http://localhost:8003",
    "orders": "http://localhost:8004",
}
HOST = "127.0.0.1"
PORT = 8765

PAGE = """<!doctype html>
<html lang="it">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Paper Trading - Test Client</title>
  <style>
    :root { color-scheme: light; font-family: system-ui, sans-serif; color: #202a36; background: #f3f5f7; }
    * { box-sizing: border-box; }
    body { max-width: 1080px; margin: 0 auto; padding: 28px 18px; }
    h1 { margin: 0 0 4px; font-size: 1.65rem; }
    .subtitle { margin: 0 0 22px; color: #667085; }
    .panel { margin: 12px 0; padding: 16px; border: 1px solid #dfe3e8; border-radius: 8px; background: #fff; }
    h2 { margin: 0 0 12px; font-size: 1rem; }
    .controls { display: flex; flex-wrap: wrap; align-items: end; gap: 9px; }
    .watchlist-controls + .watchlist-controls { margin-top: 9px; }
    .order-row { display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); align-items: end; gap: 9px; }
    .order-row + .order-row { margin-top: 9px; }
    .order-title { align-self: center; padding-bottom: 8px; color: #344054; }
    label { display: grid; gap: 4px; color: #475467; font-size: .82rem; }
    input, select, button { min-height: 36px; border: 1px solid #cbd2da; border-radius: 5px; padding: 7px 9px; font: inherit; }
    input, select { background: #fff; }
    button { cursor: pointer; color: #fff; background: #315b91; border-color: #315b91; }
    button:hover { background: #244875; }
    button.secondary { color: #344054; background: #fff; border-color: #cbd2da; }
    button.secondary:hover { background: #f2f4f7; }
    .console-heading { display: flex; justify-content: space-between; align-items: center; gap: 12px; }
    .console-heading h2 { margin: 0; }
    #output { min-height: 180px; max-height: 390px; margin-top: 12px; overflow: auto; padding: 12px; border-radius: 5px; color: #e6edf3; background: #17212b; font: .84rem/1.5 Consolas, monospace; white-space: pre-wrap; overflow-wrap: anywhere; }
    .entry + .entry { margin-top: 12px; padding-top: 12px; border-top: 1px solid #394552; }
    .entry-title { margin-bottom: 4px; color: #9dc2f2; }
    @media (max-width: 600px) {
      body { padding: 18px 12px; }
      .panel { padding: 12px; }
      .controls > * { flex: 1 1 140px; }
      .controls button { flex-grow: 0; }
      .order-row { grid-template-columns: 1fr 1fr; }
      .order-title { grid-column: 1 / -1; padding-bottom: 0; }
      .order-row label { min-width: 0; }
      .order-row button { width: 100%; }
    }
  </style>
</head>
<body>
  <h1>Paper Trading</h1>
  <p class="subtitle">Client web per testare i servizi della piattaforma.</p>

  <section class="panel">
    <h2>Utente e portafoglio</h2>
    <div class="controls">
      <label>Email
        <input id="email" type="email" value="mario@example.com" autocomplete="email">
      </label>
      <button id="create-user">Crea utente</button>
      <button id="get-user" class="secondary">Verifica</button>
      <button id="delete-user" class="secondary">Elimina</button>
      <button id="open-portfolio">Apri portafoglio</button>
      <button id="get-portfolio" class="secondary">Stato portafoglio</button>
      <button id="withdraw-cash" class="secondary">Ritira cash</button>
    </div>
  </section>

  <section class="panel">
    <h2>Watchlist e prezzi</h2>
    <div class="controls watchlist-controls">
      <button id="get-watchlist" class="secondary">Watchlist</button>
    </div>
    <div class="controls watchlist-controls">
      <label>Simbolo
        <input id="symbol" value="AAPL" maxlength="16">
      </label>
      <button id="add-watchlist">Segui</button>
      <button id="remove-watchlist" class="secondary">Rimuovi</button>
      <button id="latest-price" class="secondary">Ultimo prezzo</button>
      <button id="history-price" class="secondary">Storico 30g</button>
      <label>N giorni
        <input id="days" type="number" value="5" min="1" max="365">
      </label>
      <button id="avg-price" class="secondary">Media</button>
    </div>
  </section>

  <section class="panel">
    <h2>Ordini</h2>
    <div class="order-row">
      <label>Simbolo
        <input id="buy-symbol" value="AAPL" maxlength="16" placeholder="Es. MSFT">
      </label>
      <label>Quantita'
        <input id="buy-qty" type="number" value="2" min="1" step="1">
      </label>
      <label>Idempotency-Key
        <input id="buy-key" class="key" spellcheck="false">
      </label>
      <button id="new-buy-key" class="secondary">Nuova key</button>
      <button id="send-buy-order">Compra</button>
    </div>
    <div class="order-row">
      <label>Simbolo
        <select id="sell-symbol">
          <option value="">Apri il portafoglio per caricare i titoli</option>
        </select>
      </label>
      <label>Quantita'
        <input id="sell-qty" type="number" value="1" min="1" step="1">
      </label>
      <label>Idempotency-Key
        <input id="sell-key" class="key" spellcheck="false">
      </label>
      <button id="new-sell-key" class="secondary">Nuova key</button>
      <button id="send-sell-order">Vendi</button>
    </div>
    <div class="controls" style="margin-top: 9px;">
      <button id="list-orders" class="secondary">Ordini utente</button>
    </div>
  </section>

  <section class="panel">
    <h2>Stato Raccolta</h2>
    <div class="controls">
      <button id="market-status" class="secondary">Stato (/status)</button>
    </div>
  </section>

  <section class="panel">
    <div class="console-heading">
      <h2>Terminale</h2>
      <button id="clear-output" class="secondary">Svuota terminale</button>
    </div>
    <div id="output" role="log" aria-live="polite">I risultati delle richieste appariranno qui.</div>
  </section>

  <script>
    const output = document.querySelector("#output");
    const email = () => encodeURIComponent(document.querySelector("#email").value.trim().toLowerCase());
    const rawEmail = () => document.querySelector("#email").value.trim().toLowerCase();
    const symbol = () => encodeURIComponent(document.querySelector("#symbol").value.trim().toUpperCase());
    const buyKeyInput = document.querySelector("#buy-key");
    const sellKeyInput = document.querySelector("#sell-key");
    let activeUserId = null;
    let activeUserEmail = null;

    function setActiveUser(user) {
      if (user && user.id && user.email) {
        activeUserId = user.id;
        activeUserEmail = user.email.trim().toLowerCase();
      }
    }

    function requireUserId() {
      if (activeUserId && activeUserEmail === rawEmail()) return activeUserId;
      showResult("ERRORE INPUT", "Verifica o crea prima l'utente con questa email");
      return null;
    }

    function newKey(input) {
      input.value = crypto.randomUUID();
    }

    function showResult(title, body) {
      if (output.textContent === "I risultati delle richieste appariranno qui.") {
        output.textContent = "";
      }
      const entry = document.createElement("div");
      entry.className = "entry";
      const heading = document.createElement("div");
      heading.className = "entry-title";
      heading.textContent = title;
      const content = document.createElement("div");
      content.textContent = body;
      entry.append(heading, content);
      output.prepend(entry);
    }

    async function callApi(method, path, body = null, headers = {}, display = true) {
      const requestId = crypto.randomUUID();
      const requestHeaders = { "X-Request-ID": requestId, ...headers };
      const options = { method, headers: requestHeaders };
      if (body !== null) {
        requestHeaders["Content-Type"] = "application/json";
        options.body = JSON.stringify(body);
      }
      try {
        const response = await fetch(`/api/${path}`, options);
        const raw = await response.text();
        let data = null;
        let formatted = raw || "(vuoto)";
        try {
          data = raw ? JSON.parse(raw) : null;
          formatted = raw ? JSON.stringify(data, null, 2) : "(vuoto)";
        } catch (_) {}
        const responseId = response.headers.get("X-Request-ID") || requestId;
        const locationHeader = response.headers.get("Location");
        const retryAfter = response.headers.get("Retry-After");
        const extraHeaders = [];
        if (locationHeader) extraHeaders.push(`Location=${locationHeader}`);
        if (retryAfter) extraHeaders.push(`Retry-After=${retryAfter}s`);
        const extraSuffix = extraHeaders.length ? ` | ${extraHeaders.join(", ")}` : "";
        if (display) {
          showResult(`${method} /${path} -> ${response.status} (rid=${responseId}${extraSuffix})`, formatted);
        }
        return { status: response.status, data };
      } catch (error) {
        if (display) {
          showResult(`${method} /${path} -> ERRORE`, error.message);
        }
        return { status: 0, data: { detail: error.message } };
      }
    }

    document.querySelector("#create-user").onclick = async () => {
      const result = await callApi("POST", "users/users", { email: document.querySelector("#email").value.trim() });
      if (result && result.status >= 200 && result.status < 300) setActiveUser(result.data);
    };
    document.querySelector("#get-user").onclick = async () => {
      const result = await callApi("GET", `users/users/${email()}`);
      if (result && result.status === 200) setActiveUser(result.data);
    };
    document.querySelector("#delete-user").onclick = async () => {
      const userId = requireUserId();
      if (!userId) return;
      const result = await callApi("DELETE", `users/users/by-id/${encodeURIComponent(userId)}`);
      if (result && result.status === 204) {
        activeUserId = null;
        activeUserEmail = null;
      }
    };
    document.querySelector("#open-portfolio").onclick = () => {
      const userId = requireUserId();
      if (!userId) return;
      return callApi("POST", "portfolio/portfolios", {
        user_id: userId,
        email: rawEmail()
      });
    };
    document.querySelector("#get-portfolio").onclick = () => {
      const userId = requireUserId();
      if (!userId) return;
      return callApi("GET", `portfolio/portfolios/by-id/${encodeURIComponent(userId)}`);
    };
    document.querySelector("#withdraw-cash").onclick = () => {
      const userId = requireUserId();
      if (!userId) return;
      return callApi("POST", `portfolio/portfolios/by-id/${encodeURIComponent(userId)}/withdraw`);
    };
    document.querySelector("#add-watchlist").onclick = () => {
      const userId = requireUserId();
      if (!userId) return;
      return callApi("POST", "market/watchlist", {
        user_id: userId,
        user_email: rawEmail(),
        symbol: document.querySelector("#symbol").value.trim()
      });
    };
    document.querySelector("#remove-watchlist").onclick = () => {
      const userId = requireUserId();
      if (!userId) return;
      if (!symbol()) {
        showResult("DELETE /market/watchlist -> ERRORE INPUT", "Inserisci il simbolo da rimuovere");
        return;
      }
      callApi("DELETE", `market/watchlist/by-id/${encodeURIComponent(userId)}/${symbol()}`);
    };
    document.querySelector("#get-watchlist").onclick = async () => {
      const userId = requireUserId();
      if (!userId) return;
      const path = `market/watchlist/by-id/${encodeURIComponent(userId)}`;
      const result = await callApi("GET", path, null, {}, false);
      if (result.status !== 200) {
        showResult(`GET /${path} -> ${result.status || "ERRORE"}`, JSON.stringify(result.data, null, 2));
        return;
      }

      const symbols = result.data?.symbols;
      if (!Array.isArray(symbols)) {
        showResult(`GET /${path} -> ERRORE`, "La risposta non contiene una lista di simboli valida");
        return;
      }
      if (symbols.length === 0) {
        showResult("Watchlist", "Nessun titolo seguito");
        return;
      }

      const entries = await Promise.all(symbols.map(async ticker => {
        const pricePath = `market/prices/${encodeURIComponent(ticker)}/latest`;
        const priceResult = await callApi("GET", pricePath, null, {}, false);
        if (priceResult.status !== 200) {
          return {
            symbol: ticker,
            errore: priceResult.data?.detail || `HTTP ${priceResult.status}`
          };
        }
        return {
          symbol: ticker,
          ultimo_prezzo: priceResult.data.close,
          data: priceResult.data.date
        };
      }));
      showResult("Watchlist - ultimo prezzo e data", JSON.stringify(entries, null, 2));
    };
    document.querySelector("#latest-price").onclick = () =>
      callApi("GET", `market/prices/${symbol()}/latest`);
    document.querySelector("#history-price").onclick = () =>
      callApi("GET", `market/prices/${symbol()}/history?days=30`);
    document.querySelector("#avg-price").onclick = () =>
      callApi("GET", `market/prices/${symbol()}/average?days=${encodeURIComponent(document.querySelector("#days").value.trim())}`);
    document.querySelector("#market-status").onclick = () => callApi("GET", "market/status");
    function validateQuantity(quantityValue) {
      const quantity = Number(quantityValue);
      if (!Number.isInteger(quantity) || quantity <= 0) {
        showResult("POST /orders -> ERRORE INPUT", "La quantita' deve essere un intero positivo");
        return null;
      }
      return quantity;
    }

    document.querySelector("#new-buy-key").onclick = () => newKey(buyKeyInput);
    document.querySelector("#send-buy-order").onclick = () => {
      const orderSymbol = document.querySelector("#buy-symbol").value.trim().toUpperCase();
      const quantity = validateQuantity(document.querySelector("#buy-qty").value);
      if (!orderSymbol) {
        showResult("POST /orders -> ERRORE INPUT", "Inserisci il simbolo da acquistare");
        return;
      }
      if (quantity === null) return;
      const userId = requireUserId();
      if (!userId) return;
      callApi("POST", "orders/orders", {
        user_id: userId,
        user_email: rawEmail(),
        symbol: orderSymbol,
        side: "BUY",
        quantity
      }, { "Idempotency-Key": buyKeyInput.value.trim() });
    };

    document.querySelector("#new-sell-key").onclick = () => newKey(sellKeyInput);
    document.querySelector("#send-sell-order").onclick = () => {
      const orderSymbol = document.querySelector("#sell-symbol").value;
      const quantity = validateQuantity(document.querySelector("#sell-qty").value);
      if (!orderSymbol) {
        showResult("POST /orders -> ERRORE INPUT", "Seleziona un simbolo posseduto");
        return;
      }
      if (quantity === null) return;
      const userId = requireUserId();
      if (!userId) return;
      callApi("POST", "orders/orders", {
        user_id: userId,
        user_email: rawEmail(),
        symbol: orderSymbol,
        side: "SELL",
        quantity
      }, { "Idempotency-Key": sellKeyInput.value.trim() });
    };

    document.querySelector("#list-orders").onclick = () => {
      const userId = requireUserId();
      if (!userId) return;
      return callApi("GET", `orders/orders?user_id=${encodeURIComponent(userId)}`);
    };
    document.querySelector("#clear-output").onclick = () => {
      output.replaceChildren();
    };

    const sellSymbolSelect = document.querySelector("#sell-symbol");
    async function updateSellSymbolOptions() {
      sellSymbolSelect.replaceChildren();
      const emptyOption = document.createElement("option");
      emptyOption.value = "";
      emptyOption.textContent = "Nessuna azione posseduta";
      sellSymbolSelect.append(emptyOption);

      const userId = activeUserId && activeUserEmail === rawEmail() ? activeUserId : null;
      if (!userId) return;
      const response = await fetch(`/api/portfolio/portfolios/by-id/${encodeURIComponent(userId)}`);
      if (!response.ok) return;

      const portfolio = await response.json();
      const positions = (portfolio.positions || [])
        .filter(position => Number(position.quantity) > 0)
        .sort((a, b) => a.symbol.localeCompare(b.symbol));

      sellSymbolSelect.replaceChildren();
      if (positions.length === 0) {
        sellSymbolSelect.append(emptyOption);
        return;
      }

      for (const position of positions) {
        const option = document.createElement("option");
        option.value = position.symbol;
        option.textContent = `${position.symbol} (${position.quantity} possedute)`;
        sellSymbolSelect.append(option);
      }
    }

    newKey(buyKeyInput);
    newKey(sellKeyInput);
    updateSellSymbolOptions();
    document.querySelector("#email").addEventListener("input", () => {
      activeUserId = null;
      activeUserEmail = null;
      updateSellSymbolOptions();
    });
    document.querySelector("#create-user").addEventListener("click", () => setTimeout(updateSellSymbolOptions, 500));
    document.querySelector("#delete-user").addEventListener("click", () => setTimeout(updateSellSymbolOptions, 500));
    document.querySelector("#open-portfolio").addEventListener("click", () => setTimeout(updateSellSymbolOptions, 500));
    document.querySelector("#get-portfolio").addEventListener("click", updateSellSymbolOptions);
    document.querySelector("#withdraw-cash").addEventListener("click", () => setTimeout(updateSellSymbolOptions, 500));
    document.querySelector("#send-buy-order").addEventListener("click", () => setTimeout(updateSellSymbolOptions, 1000));
    document.querySelector("#send-sell-order").addEventListener("click", () => setTimeout(updateSellSymbolOptions, 1000));
  </script>
</body>
</html>
"""


class ClientHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            page = PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        self._proxy()

    def do_POST(self):
        self._proxy()

    def do_DELETE(self):
        self._proxy()

    def _proxy(self):
        parsed = urlsplit(self.path)
        parts = parsed.path.split("/", 3)
        if len(parts) != 4 or parts[1] != "api" or parts[2] not in URLS:
            self._send_json(404, {"detail": "Percorso non trovato"})
            return

        service, upstream_path = parts[2], parts[3]
        target = f"{URLS[service]}/{upstream_path}"
        if parsed.query:
            target = f"{target}?{parsed.query}"
        content_length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(content_length) if content_length else None
        headers = {
            "X-Request-ID": self.headers.get("X-Request-ID", str(uuid.uuid4())),
        }
        for header in ("Content-Type", "Idempotency-Key"):
            if self.headers.get(header):
                headers[header] = self.headers[header]

        request = urllib.request.Request(
            target, data=body, headers=headers, method=self.command
        )
        try:
            with urllib.request.urlopen(request, timeout=12) as response:
                self._send_upstream_response(response.status, response.read(), response.headers)
        except urllib.error.HTTPError as error:
            self._send_upstream_response(error.code, error.read(), error.headers)
        except urllib.error.URLError as error:
            self._send_json(502, {"detail": f"Servizio {service} non raggiungibile: {error.reason}"})

    def _send_upstream_response(self, status, body, headers):
        self.send_response(status)
        self.send_header("Content-Type", headers.get("Content-Type", "application/json"))
        request_id = headers.get("X-Request-ID")
        if request_id:
            self.send_header("X-Request-ID", request_id)
        for passthrough in ("Location", "Retry-After"):
            value = headers.get(passthrough)
            if value:
                self.send_header(passthrough, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _send_json(self, status, body):
        encoded = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), ClientHandler)
    print(f"Client web disponibile su http://{HOST}:{PORT} (Ctrl+C per terminare)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nClient web arrestato.")
    finally:
        server.server_close()
