# HOMEWORK1_DSBD — Piattaforma di Paper Trading

Piattaforma a microservizi per la raccolta di prezzi giornalieri OHLCV e la simulazione di ordini su un portafoglio con capitale virtuale iniziale di 10.000 USD.

## Servizi e porte

| Servizio | Porte | Database | Descrizione |
|---|---|---|---|
| `users` | `8001` (REST) | `db-users` | Registrazione, verifica esistenza e cancellazione utenti |
| `market-data` | `8002` (REST) | `db-market-data` | Watchlist utenti, raccolta giornaliera OHLCV (Yahoo Finance) e query prezzi |
| `portfolio` | `8003` (REST), `50051` (gRPC) | `db-portfolio` | Apertura/consultazione portafoglio e applicazione ordini (`ApplyOrder` gRPC) |
| `orders` | `8004` (REST) | `db-orders` | Ricezione ordini idempotente (`Idempotency-Key`), lettura prezzo, esecuzione/rifiuto |

## Avvio rapido

```bash
cp .env.example .env   # opzionale: compose.yaml ha gia' valori di default
docker compose up --build
```

## Client web di test

Dopo aver avviato i servizi, esegui:

```bash
python client_gui.py
```

Apri `http://127.0.0.1:8765` nel browser. Il client usa un proxy locale incluso nello script e non richiede dipendenze aggiuntive; il pulsante **Svuota terminale** cancella i risultati mostrati nella pagina. Per arrestare il server, premi `Ctrl+C` nel terminale.

## Flusso di test rapido

```bash
# 1. Registra utente
curl -X POST http://localhost:8001/users -H "Content-Type: application/json" -d '{"email":"mario@example.com"}'

# 2. Aggiungi titolo in watchlist (scarica ~1 mese di storico OHLCV)
curl -X POST http://localhost:8002/watchlist -H "Content-Type: application/json" -d '{"user_email":"mario@example.com","symbol":"AAPL"}'

# 3. Apri portafoglio (10.000 USD)
curl -X POST http://localhost:8003/portfolios -H "Content-Type: application/json" -d '{"email":"mario@example.com"}'

# 4. Invia ordine BUY (ripetibile con la stessa Idempotency-Key senza doppio addebito)
curl -X POST http://localhost:8004/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 11111111-1111-4111-8111-111111111111" \
  -d '{"user_email":"mario@example.com","symbol":"AAPL","side":"BUY","quantity":2}'

# 5. Verifica portafoglio e ordini
curl http://localhost:8003/portfolios/mario@example.com
curl "http://localhost:8004/orders?user_email=mario@example.com"

# 6. Chiusura account (dopo aver venduto tutte le azioni): ritira il cash ed elimina l'utente
curl -X POST http://localhost:8003/portfolios/mario@example.com/withdraw
curl -X DELETE http://localhost:8001/users/mario@example.com
```

Per i dettagli architetturali e le scelte progettuali consultare [RELAZIONE.md](RELAZIONE.md) e [database-schema.md](database-schema.md).
