# HOMEWORK1_DSBD — Piattaforma di Paper Trading

Piattaforma a microservizi per la raccolta di prezzi giornalieri OHLCV e la simulazione di ordini su un portafoglio con capitale virtuale iniziale di 10.000 USD.

## Servizi e porte

| Servizio | Porte | Database | Descrizione |
|---|---|---|---|
| `users` | `8001` (REST) | `db-users` | Registrazione, verifica esistenza e cancellazione utenti |
| `market-data` | `8002` (REST) | `db-market-data` | Watchlist utenti, raccolta giornaliera OHLCV (Twelve Data) e query prezzi |
| `portfolio` | `8003` (REST), `50051` (gRPC) | `db-portfolio` | Apertura/consultazione portafoglio e applicazione ordini (`ApplyOrder` gRPC) |
| `orders` | `8004` (REST) | `db-orders` | Ricezione ordini idempotente (`Idempotency-Key`), lettura prezzo, esecuzione/rifiuto |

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

# 4. Invia ordine BUY (ripetibile con la stessa Idempotency-Key senza doppio addebito)
curl -X POST http://localhost:8004/orders \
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

Prima di eseguire un BUY o SELL, `orders` interroga `market-data` con `refresh_if_stale=true`: il provider viene chiamato solo se il dato salvato e' stale. Se il refresh non e' riuscito o non restituisce la sessione attesa, l'ordine resta `PENDING` e puo' essere riprovato con la stessa `Idempotency-Key`; il prezzo non viene fissato finche' non e' valido.

Il servizio `orders` usa `MARKET_DATA_TIMEOUT` (default `90` secondi) per questa richiesta potenzialmente piu' lenta e la esegue una sola volta per tentativo, evitando refresh duplicati mentre l'ordine resta riprovabile.

Gli ordini `PENDING` non vengono eliminati automaticamente: un esito gRPC ambiguo può significare che il portafoglio ha già applicato l'ordine. Il servizio `orders` effettua alcuni retry gRPC interni, ma se l'esito resta ambiguo non avvia una riconciliazione automatica: il recupero richiede che il client ripeta la richiesta `POST /orders` con la stessa `Idempotency-Key` e lo stesso payload. In quel caso `portfolio` restituisce l'esito già registrato e `orders` aggiorna lo stato. Se il client non riprova, l'ordine può restare `PENDING` in `orders` anche se è già stato applicato in `portfolio`, lasciando i due servizi disallineati. Gli ordini vengono comunque eliminati quando si cancellano gli ordini dell'utente.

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
| `ENABLE_SCHEDULER` | `true` | Abilita APScheduler e la raccolta di recupero allo startup |

### Endpoint principali (`market-data`, porta `8002`)

| Metodo e Path | Descrizione |
|---|---|
| `POST /watchlist` | Verifica il simbolo e ne recupera lo storico iniziale prima di inserirlo (`201` se valido; `422` se inesistente/senza dati o se il budget giornaliero verrebbe superato; `503` se non è possibile verificarlo; nessun costo aggiuntivo se già verificato e seguito da altri utenti) |
| `GET /watchlist/{email}` / `GET /watchlist/by-id/{user_id}` | Restituisce i simboli seguiti dall'utente |
| `DELETE /watchlist/by-id/{user_id}` / `/{symbol}` | Rimuove la watchlist o un singolo simbolo |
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
