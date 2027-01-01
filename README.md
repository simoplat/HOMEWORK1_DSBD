# HOMEWORK1_DSBD — Piattaforma di Paper Trading

Piattaforma a microservizi per la raccolta di prezzi giornalieri OHLCV e la simulazione di ordini su un portafoglio con capitale virtuale iniziale di 10.000 USD.

## Servizi e porte

| Servizio | Porte | Database | Descrizione |
|---|---|---|---|
| `users` | `8001` (REST) | `db-users` | Registrazione, verifica esistenza e cancellazione utenti |
| `market-data` | `8002` (REST) | `db-market-data` | Watchlist utenti, raccolta giornaliera OHLCV (Twelve Data) e query prezzi |
| `portfolio` | `8003` (REST) | `db-portfolio` | Apertura/consultazione portafoglio e consumer Kafka (`orders.commands` → `orders.results`) |
| `orders` | `8004` (REST) | `db-orders` | Ricezione ordini idempotente (`Idempotency-Key`), prezzo solo-DB con circuit breaker, outbox relay su `orders.commands` e consumer esiti su `orders.results` |
| `kafka` | `9092` (interno) | `kafka-data` | Broker Apache Kafka in modalita' KRaft (`orders.commands` e `orders.results`, 4 partizioni ciascuno, creati da `kafka-init`) |

## Avvio rapido

```bash
cp .env.example .env
# Imposta TWELVE_DATA_API_KEY in .env (obbligatoria per market-data)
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
# Usa l'id UUID restituito nella risposta come <USER_ID> per le richieste successive.

# 2. Verifica e aggiungi titolo in watchlist (scarica ~1 mese di storico OHLCV prima dell'inserimento)
curl -X POST http://localhost:8002/watchlist -H "Content-Type: application/json" -d '{"user_id":"<USER_ID>","user_email":"mario@example.com","symbol":"AAPL"}'

# 3. Apri portafoglio (10.000 USD)
curl -X POST http://localhost:8003/portfolios -H "Content-Type: application/json" -d '{"user_id":"<USER_ID>","email":"mario@example.com"}'

# 4. Invia ordine BUY (202 Accepted con prezzo fissato e relay asincrono; replay con stessa Idempotency-Key restituisce 202 se PENDING o 200 se EXECUTED/REJECTED)
curl -i -X POST http://localhost:8004/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: 11111111-1111-4111-8111-111111111111" \
  -d '{"user_id":"<USER_ID>","user_email":"mario@example.com","symbol":"AAPL","side":"BUY","quantity":2}'

# 5. Verifica portafoglio e ordini
curl "http://localhost:8003/portfolios/by-id/<USER_ID>"
curl "http://localhost:8004/orders?user_id=<USER_ID>"

# 6. Chiusura account: la prima DELETE porta l'utente in stato DELETING (blocca BUY/nuovi portafogli/watchlist)
#    e restituisce 409 finche' ci sono azioni o cash; dopo vendita e withdraw, la DELETE completa in DELETED.
curl -X DELETE "http://localhost:8001/users/by-id/<USER_ID>"
curl -X POST "http://localhost:8003/portfolios/by-id/<USER_ID>/withdraw"
curl -X DELETE "http://localhost:8001/users/by-id/<USER_ID>"

# 7. E' possibile creare un nuovo account con la stessa email (avendo un nuovo ID univoco)
curl -X POST http://localhost:8001/users -H "Content-Type: application/json" -d '{"email":"mario@example.com"}'
```

> **Nota sullo schema DB**: `market-data` applica automaticamente le migrazioni Alembic all'avvio. Se modifichi manualmente lo schema degli altri servizi o vuoi ripartire da zero, usa `docker compose down -v && docker compose up --build`.

## Servizio `market-data` (Twelve Data): variabili d'ambiente ed endpoint

`market-data` utilizza l'endpoint `GET /time_series` di Twelve Data con intervallo `1day` e fuso `America/New_York`. Se `TWELVE_DATA_API_KEY` manca o e' vuota, il servizio termina immediatamente all'avvio (fail fast).

La raccolta automatica opera dal lunedi' al venerdi' e usa il calendario NYSE (`exchange-calendars`) per saltare anche le festivita' di borsa senza consumare crediti. Una risposta senza una barra per l'ultima sessione attesa non viene trattata come festivita': il simbolo resta stale e appare in `/status` come `missing_market_session`. La raccolta continua a interrogare i simboli distinti presenti nelle watchlist, indipendentemente dal numero di utenti che seguono ciascun simbolo.

Prima di accettare un `BUY` o `SELL`, `orders` controlla prima la `Idempotency-Key` localmente in `db-orders` (cosi' un replay funziona anche se `users` o `market-data` sono giu', restituendo `202` se `PENDING` o `200` se `EXECUTED`/`REJECTED`, senza nuovi messaggi). Per un nuovo ordine interroga l'endpoint interno solo-DB `GET /internal/prices/{symbol}/latest` di `market-data` (nessun `refresh_if_stale` e nessuna chiamata verso Twelve Data), protetto da timeout breve (`MARKET_DATA_TIMEOUT`, default `3` s) e circuit breaker `pybreaker`:

- **`market-data` irraggiungibile / timeout / `5xx` / breaker aperto**: risposta `503` con header `Retry-After`, senza salvare l'ordine.
- **Nessun prezzo (`404`) o prezzo invalido**: risposta `422` (`NO_PRICE` / `INVALID_PRICE`), senza salvare l'ordine (la `Idempotency-Key` resta riusabile). Questi esiti **non** aprono il breaker.
- **Prezzo `stale`**: risposta `503` con header `Retry-After`, senza salvare l'ordine (aggiornamento demandato allo scheduler / `POST /collect`). Anche questo esito **non** apre il breaker.
- **Prezzo valido e fresco**: `Order` (`PENDING`, `price` e `price_date` fissati) e `OutboxEvent` vengono salvati nella stessa transazione e `POST /orders` risponde `202 Accepted` con `Location: /orders/{id}`.

Un relay background in `orders` preleva gli eventi `outbox_events` (`SELECT ... FOR UPDATE SKIP LOCKED` con lease e backoff esponenziale) e li pubblica su Kafka (`orders.commands`, `acks=all`, `enable.idempotence=true`, chiave `user_id`, header `X-Request-ID`). Il servizio `portfolio` (consumer group `portfolio`) applica l'ordine in modo idempotente tramite `applied_orders`, pubblica l'esito su `orders.results` (chiave `user_id`, header `X-Request-ID`) e committa l'offset solo dopo l'ack del broker. Il consumer group `orders` aggiorna quindi `Order.status` a `EXECUTED` o `REJECTED` e committa l'offset dopo il commit DB, garantendo l'**invariante 4** anche in caso di arresto e riavvio di `orders`, `portfolio` o Kafka.

## Integrazione Kafka

| Aspetto | Configurazione |
|---|---|
| Broker | `apache/kafka:latest` in modalita' KRaft single-node con volume persistente `kafka-data` (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) |
| Creazione topic | Container one-shot `kafka-init` (`orders.commands` e `orders.results`, `4` partizioni, `replication-factor=1`) |
| Chiave di partizionamento | `user_id` (mantiene l'ordine di pubblicazione per ciascun portafoglio) |
| Consumer groups | `portfolio` (su `orders.commands`) e `orders` (su `orders.results`) |
| Header di tracciamento | `X-Request-ID` solo negli header Kafka (non duplicato nel body JSON) |
| Messaggi malformati | Log dell'errore e commit dell'offset (nessun topic DLQ, nessuna partizione bloccata) |
| Errori transitori (`users`/DB/Kafka) | Nessun commit dell'offset, `seek` sullo stesso offset e retry con backoff esponenziale |
| Payload `orders.commands` | `{order_id, user_id, user_email, symbol, side, quantity, price, price_date}` |
| Payload `orders.results` | `{order_id, user_id, symbol, side, quantity, price, price_date, status, cash, position_quantity, replayed, message}` |

## Circuit Breaker (`pybreaker`)

| Chiamata protetta | Libreria | Apertura (`fail_max`) | Durata aperto (`reset_timeout`) | Chiusura (`success_threshold`) | Errori che aprono il breaker | Comportamento a breaker aperto |
|---|---|---|---|---|---|---|
| `orders` → `market-data` (`GET /internal/prices/{symbol}/latest`) | `pybreaker` | `5` fallimenti consecutivi (`MD_CB_FAIL_MAX`) | `30 s` (`MD_CB_RESET_TIMEOUT`) | `2` successi consecutivi in `HALF_OPEN` (`MD_CB_SUCCESS_THRESHOLD`) | Rete, timeout (`MARKET_DATA_TIMEOUT=3s`) e HTTP `5xx` dopo eventuali `MARKET_DATA_MAX_ATTEMPTS` | Fail-fast immediato: `503` con `Retry-After` residuo, nessun ordine salvato |
| `market-data` → Twelve Data (`GET /time_series`) | `pybreaker` | `3` chiamate esaurite consecutive (`TD_CB_FAIL_MAX`) | `60 s` (`TD_CB_RESET_TIMEOUT`) | `2` successi consecutivi in `HALF_OPEN` (`TD_CB_SUCCESS_THRESHOLD`) | Timeout, rete, HTTP `>=500` o errore TD `>=500` solo **dopo** l'esaurimento di `TWELVE_DATA_MAX_RETRIES` | Fail-fast immediato (senza consumare token del rate limiter): ritorna `fatal_error="circuit_breaker_open"`, interrompe la raccolta corrente e risponde `503` su `watchlist`/refresh pubblici; gli ordini continuano a leggere il DB locale finche' i prezzi sono freschi |

Non aprono i breaker: `404` / simbolo inesistente, prezzo `stale`, errori `4xx` permanenti, `401`/`403` auth e `429` quota/rate limit (gestiti dal rate limiter o da `fatal_error="auth_error"` / `daily_quota_exhausted`).

Stati esposti: `market_data_breaker` in `GET /health` di `orders`, e `provider_breaker_state` in `GET /status` di `market-data`.

### Variabili d'ambiente (`market-data`)

| Variabile | Default | Descrizione |
|---|---|---|
| `TWELVE_DATA_API_KEY` | *(obbligatoria)* | API key Twelve Data (mai salvata nel codice o nel repository) |
| `TWELVE_DATA_BASE_URL` | `https://api.twelvedata.com` | Base URL API Twelve Data |
| `TWELVE_DATA_TIMEOUT` | `10` | Timeout esplicito (secondi) su ogni richiesta HTTP a Twelve Data |
| `TWELVE_DATA_CREDITS_PER_MINUTE` | `8` | Limite piano gratuito (8 crediti/minuto) per il token bucket client-side |
| `TWELVE_DATA_CREDITS_PER_DAY` | `800` | Limite piano gratuito (800 crediti/giorno, reset a `00:00 UTC`) |
| `TWELVE_DATA_TIME_SERIES_CREDIT_COST` | `1` | Costo in crediti per simbolo su `/time_series` (batch `N` simboli = `N` crediti) |
| `TWELVE_DATA_DAILY_RESERVE` | `50` | Riserva giornaliera esclusa dalla raccolta pianificata, riservata a retry e storici iniziali |
| `TWELVE_DATA_QUOTA_TIMEZONE` | `UTC` | Fuso orario di reset del contatore giornaliero `credit_usage` |
| `TWELVE_DATA_MAX_BATCH_SIZE` | `8` | Numero massimo di simboli per chiamata batch (limitato a `<= TWELVE_DATA_CREDITS_PER_MINUTE`) |
| `TWELVE_DATA_MAX_RETRIES` | `3` | Tentativi massimi su errori `5xx`, timeout o errori di rete (backoff esponenziale + jitter) |
| `TWELVE_DATA_RETRY_BASE_DELAY` | `1` | Attesa base (secondi) per backoff esponenziale |
| `TWELVE_DATA_RETRY_MAX_DELAY` | `30` | Attesa massima (secondi) tra un retry e il successivo |
| `TWELVE_DATA_RATE_LIMIT_WAIT_SECONDS` | `61` | Attesa (secondi) in caso di `429` per superamento del limite al minuto |
| `TWELVE_DATA_HISTORY_DAYS` | `30` | Giorni di storico iniziale scaricati in modo asincrono per un nuovo simbolo |
| `MARKET_TIMEZONE` | `America/New_York` | Fuso orario di borsa per date e pianificazione |
| `COLLECTION_HOUR` / `COLLECTION_MINUTE` | `17` / `0` | Orario raccolta giornaliera primaria (`America/New_York`) |
| `RETRY_COLLECTION_HOUR` / `RETRY_COLLECTION_MINUTE` | `20` / `0` | Secondo tentativo giornaliero, eseguito solo se la raccolta precedente non ha completato tutti i simboli |
| `TD_CB_FAIL_MAX` / `TD_CB_RESET_TIMEOUT` / `TD_CB_SUCCESS_THRESHOLD` | `3` / `60` / `2` | Soglie del circuit breaker `pybreaker` verso Twelve Data |
| `ENABLE_SCHEDULER` | `true` | Abilita APScheduler e la raccolta di recupero allo startup |

### Endpoint principali (`market-data`, porta `8002`)

| Metodo e Path | Descrizione |
|---|---|
| `POST /watchlist` | Verifica il simbolo e ne recupera lo storico iniziale prima di inserirlo (`201` se valido; `422` se inesistente/senza dati o se il budget giornaliero verrebbe superato; `503` se non è possibile verificarlo; nessun costo aggiuntivo se già verificato e seguito da altri utenti) |
| `GET /watchlist/{email}` / `GET /watchlist/by-id/{user_id}` | Restituisce i simboli seguiti dall'utente |
| `DELETE /watchlist/by-id/{user_id}` / `/{symbol}` | Rimuove la watchlist o un singolo simbolo |
| `GET /internal/prices/{symbol}/latest` | Endpoint interno solo-DB usato da `orders` (zero chiamate verso Twelve Data): `200` con `stale` e `expected_market_date`, `404` se assente o `invalid` |
| `GET /prices/{symbol}/latest` | Restituisce l'ultima chiusura OHLCV, `date`, `expected_market_date`, `stale` e `last_successful_collection`. La freschezza e' valutata per simbolo rispetto all'ultima sessione attesa NYSE, non rispetto all'ultima data globale o all'esito di un altro simbolo. Se `stale=true`, `?refresh_if_stale=true` tenta un aggiornamento mirato da Twelve Data; se non arriva un prezzo valido per la sessione attesa risponde `503`. Se il simbolo non ha prezzi, recupera lo storico iniziale senza aggiungerlo alla watchlist. |
| `GET /prices/{symbol}/history?days=30` | Storico giornaliero recente |
| `GET /prices/{symbol}/average?days=N` | Media delle ultime `N` chiusure |
| `POST /collect` | Avvia manualmente la raccolta con backfill (`200` se `success`, `207` se `partial`/`failed`, `409` se una raccolta e' gia' in corso) |
| `GET /status` | Restituisce esito dell'ultima esecuzione (`last_run`), `expected_market_date`, simboli delle watchlist non aggiornati (`outdated_symbols`, con ragione e ultima data salvata) e crediti usati nella giornata (`credit_usage`) |
| `GET /health` | Readiness check con query al database |

### Test locali (con mock Twelve Data)

```bash
cd market-data
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
