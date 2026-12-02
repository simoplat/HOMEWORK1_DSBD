# Relazione Tecnica — Homework 1 DSBD

## 1. Architettura e scelte progettuali

### Scomposizione in microservizi e database separati
Il sistema è suddiviso in quattro microservizi indipendenti, ciascuno con un proprio database PostgreSQL isolato su una rete Docker interna dedicata (`users-net`, `market-data-net`, `portfolio-net`, `orders-net`), mentre i servizi comunicano tra loro su `services-net`:

1. **`users` (porta 8001, DB `db-users`)**: gestisce il ciclo di vita dell'utente (`email` come chiave primaria), esponendo creazione (`POST /users`), verifica esistenza (`GET /users/{email}`) e cancellazione (`DELETE /users/{email}`).
2. **`market-data` (porta 8002, DB `db-market-data`)**: gestisce le watchlist (`watchlist`) e la serie storica giornaliera (`daily_prices`, una riga per coppia `(symbol, date)`). Interroga la fonte esterna `yfinance` all'aggiunta di un nuovo simbolo (storico di 1 mese) e tramite scheduler giornaliero.
3. **`portfolio` (porta 8003 REST, 50051 gRPC, DB `db-portfolio`)**: mantiene saldo (`cash`), posizioni (`positions`) e registro di deduplicazione (`applied_orders`). Espone REST per apertura, lettura, ritiro simulato del cash (`POST /portfolios/{email}/withdraw`) e cancellazione del portafoglio a saldo/azioni zero (`DELETE /portfolios/{email}`), oltre a gRPC (`Portfolio.ApplyOrder`) per l'applicazione atomica degli ordini.
4. **`orders` (porta 8004, DB `db-orders`)**: riceve gli ordini dal client con `Idempotency-Key`, legge l'ultima chiusura da `market-data`, invoca `portfolio.ApplyOrder` via gRPC e salva l'esito (`EXECUTED`, `REJECTED` o `PENDING`) insieme al prezzo e alla data usati.

### Stack tecnologico e igiene dei microservizi
- **Linguaggio e framework**: Python 3.12 con FastAPI, SQLAlchemy 2 (sincrono), `psycopg` (driver PostgreSQL) e `httpx`. La scelta di mantenere lo stesso stack sincrono su tutti e quattro i servizi evita complessità accidentale e rende uniforme la gestione di transazioni e retry.
- **Tipi monetari**: in `portfolio` e `orders` gli importi e i prezzi usano `DECIMAL(18, 4)` sul database e `Decimal` in Python (trasmessi come stringa in gRPC `ApplyOrderRequest.price`), evitando errori di arrotondamento IEEE 754 tipici dei `float`.
- **Osservabilità e igiene**: ogni servizio espone `GET /health` (verifica connettività DB con `SELECT 1`), restituisce `503 Service Unavailable` su `OperationalError`/`PoolTimeoutError` del DB e usa un middleware HTTP per propagare `X-Request-ID` in ogni log (`rid=...`) e in tutte le chiamate HTTP e gRPC (`x-request-id` nei metadata).

### Scelte e alternative considerate
- **Comunicazione sincrona REST + gRPC**: come previsto dalla traccia, `orders -> portfolio` usa gRPC con Protobuf (`ApplyOrder`) per avere un contratto tipizzato e compatto sul percorso critico di esecuzione; le altre chiamate interne usano REST/JSON su HTTP sincrono, evitando l'introduzione di broker di messaggi o code non necessari in questo homework.
- **Politica di cancellazione dell'utente (`DELETE /users/{email}`)**:
  - *Alternative considerate*: (a) cancellazione forzata in cascata che azzera anche eventuali posizioni aperte e saldo; (b) introduzione di una macchina a stati distribuita con tabella di prenotazione delle operazioni attive tra servizi.
  - *Scelta adottata*: se l'utente ha aperto un portafoglio, può essere eliminato **solo quando non possiede azioni (`quantity == 0`) e il saldo è `0`** (`POST /portfolios/{email}/withdraw` simula il ritiro totale del cash solo in assenza di azioni aperte, restituendo `409` altrimenti). `DELETE /users/{email}` chiama per prima cosa `DELETE /portfolios/{email}`: se il portafoglio ha ancora cash o azioni, `portfolio` risponde `409 Conflict` e `users` propaga subito `409` **senza toccare** `watchlist`, `orders` o `users`, permettendo all'utente di vendere le azioni e ritirare il cash. Quando il portafoglio è vuoto (o inesistente), `users` procede con le `DELETE` idempotenti verso `market-data` (`DELETE /watchlist/{email}`) e `orders` (`DELETE /orders/users/{email}`), ed elimina infine la riga in `users`. Se un servizio non è raggiungibile risponde `503` rendendo la `DELETE` ripetibile.
  - *Limite noto*: senza transazioni distribuite (2PC/Saga), una richiesta concorrente di apertura portafoglio o ordine arrivata nell'istante in cui `DELETE /users/{email}` è già in corso resta un trade-off accettato per mantenere l'architettura semplice e priva di lock distribuiti.

---

## 2. Chiamate remote e idempotenza

Tutte le chiamate remote hanno **timeout configurabili** (`HTTP_TIMEOUT=3s`, `GRPC_TIMEOUT=3s`) e **retry con backoff esponenziale** (`MAX_ATTEMPTS=3`, attese `0.3s`, `0.6s`) esclusivamente sulle operazioni idempotenti e su errori transitori:

| Chiamata | Protocollo | Idempotenza | Gestione errori e retry |
|---|---|---|---|
| `orders -> market-data` (`GET /prices/{symbol}/latest`) | HTTP GET | Intrinsecamente idempotente (sola lettura) | Retry su errori di rete e `5xx`. Se `market-data` non risponde, l'ordine resta `PENDING` (`202`). Se risponde `404`, l'ordine viene marcato `REJECTED` (`NO_PRICE`). |
| `orders -> portfolio` (`ApplyOrder`) | gRPC | Idempotente tramite `order_id` (`applied_orders` PK) | Retry solo su `UNAVAILABLE` e `DEADLINE_EXCEEDED`. Errori definitivi (`INVALID_ARGUMENT`, ecc.) -> `REJECTED`. Se il timeout persiste, l'ordine resta `PENDING` (`202`) e il client può ritentare con la stessa `Idempotency-Key`. |
| `portfolio / market-data / orders -> users` (`GET /users/{email}`) | HTTP GET | Intrinsecamente idempotente | Retry su errori di rete e `5xx`; `404` -> `404` al client; indisponibilità persistente -> `503`. |
| `users -> market-data / orders / portfolio` (`DELETE`) | HTTP DELETE | Idempotente (`204` o `404` considerati successo) | Retry su errori di rete e `5xx`. `portfolio` risponde `409` se il portafoglio non è vuoto (propagato subito senza toccare gli altri servizi); su errori transitori persistenti `users` restituisce `503`. |
| `market-data -> yfinance` (`history`) | HTTPS (libreria) | Idempotente lato DB via `INSERT ... ON CONFLICT DO UPDATE` su `(symbol, date)` | Distingue assenza dati (`NO_DATA`) da errori di rete/rate-limit (`PROVIDER_ERROR`). |

### Garanzia dell'Invariante 2 (una sola applicazione per ordine)
- Il client invia `POST /orders` con header obbligatorio `Idempotency-Key` (UUID), che diventa la chiave primaria `orders.id`.
- Se l'ordine è già completato (`EXECUTED` o `REJECTED`), `orders` verifica che il payload coincida (`409` in caso contrario) e restituisce `200 OK` senza richiamare `portfolio`.
- Se `orders` fissa `price` e `price_date` sul record `PENDING` prima della chiamata gRPC, un retry successivo a un `DEADLINE_EXCEEDED` invia a `portfolio` lo stesso `order_id` e lo stesso prezzo.
- In `portfolio`, `ApplyOrder` controlla la tabella `applied_orders` (PK `order_id`) nella stessa transazione ACID che aggiorna `portfolios` e `positions`: se `order_id` è già presente, non modifica alcun saldo e restituisce l'esito già registrato (`replayed=True`).

---

## 3. Richieste concorrenti e invarianti

I punti di conflitto tra richieste concorrenti sono risolti direttamente tramite vincoli e lock ACID di PostgreSQL, senza coordinazione esterna:

1. **Registrazione concorrente dello stesso utente (`POST /users`)** e **apertura concorrente dello stesso portafoglio (`POST /portfolios`)**:
   - Decide la **chiave primaria** (`users.email` e `portfolios.user_email`): la prima `INSERT` committa (`201`), la seconda riceve `IntegrityError` e restituisce `409 Conflict`.
2. **Aggiunta concorrente in watchlist (`POST /watchlist`)** e **raccolta prezzi concorrente**:
   - In `watchlist`, `INSERT ... ON CONFLICT DO NOTHING` sulla PK `(user_email, symbol)` evita errori di duplicazione.
   - In `daily_prices`, `INSERT ... ON CONFLICT DO UPDATE` sulla PK `(symbol, date)` mantiene esattamente una riga per simbolo e giornata.
3. **Invio concorrente dello stesso ordine (stessa `Idempotency-Key`)**:
   - La PK `orders.id` fa vincere una sola `INSERT` iniziale; subito dopo `orders` acquisisce `SELECT ... FOR UPDATE` sulla riga `orders.id`, serializzando eventuali retry concorrenti con la stessa chiave.
4. **Ordini concorrenti sullo stesso portafoglio (chiavi diverse, stesso `user_email`)**:
   - All'interno di `portfolio.ApplyOrder`, una singola transazione acquisisce un lock esclusivo di riga con `SELECT ... FROM portfolios WHERE user_email = :email FOR UPDATE`.
   - Gli ordini dello stesso utente vengono quindi serializzati: il secondo legge `cash` e `quantity` già aggiornati dal primo.
   - **Invariante 1 (saldi non negativi)** è garantito sia dal controllo applicativo sotto lock (`pf.cash >= total` per `BUY`, `held >= qty` per `SELL`) sia dai vincoli `CHECK (cash >= 0)` e `CHECK (quantity >= 0)` definiti sulle tabelle PostgreSQL.
   - **Invariante 3 (conservazione del cash)** segue direttamente dall'atomicità della transazione che modifica `cash`, aggiorna `positions` e inserisce `applied_orders` in un unico `COMMIT` (con capitale iniziale `10000`, finché non viene eseguito il prelievo finale `POST /portfolios/{email}/withdraw` per la chiusura del conto, che azzera `cash` dopo la liquidazione di tutte le posizioni).

---

## 4. Fonte esterna (`yfinance`)

- **Scelta della fonte e limiti**: si utilizza `yfinance` (API non ufficiale di Yahoo Finance, gratuita e senza API key). Pur non avendo una quota formale documentata come i piani a pagamento, è soggetta a rate-limiting su base IP (indicativamente nell'ordine di ~1.500–2.000 richieste/ora con burst limitati).
- **Frequenza e numero di chiamate**:
  - *Inizializzazione titolo*: al primo `POST /watchlist` per un simbolo non ancora presente in `daily_prices`, viene effettuata **1 chiamata** (`period="1mo"`, ~20–22 giornate di borsa, coprendo l'ultimo mese richiesto). Se altri utenti seguono lo stesso simbolo, i dati sono già nel DB locale (`0` chiamate aggiuntive).
  - *Raccolta giornaliera*: il `BackgroundScheduler` (APScheduler, timezone `Europe/Rome`) esegue `collect_all_watched_symbols()` una volta al giorno alle **22:15** (15 minuti dopo la chiusura del NYSE alle 16:00 NY = 22:00 italiane). Per $S$ simboli distinti nelle watchlist, effettua **$S$ chiamate al giorno** (`1` chiamata per simbolo con `period="5d"`). Per una scala didattica/piccola (es. 10–100 simboli unici), il traffico è ampiamente sotto i limiti di rate-limit.
- **Cosa accade se la raccolta fallisce o salta un giorno**:
  - La raccolta usa `period="5d"` anziché `"1d"`: se un giorno il container è spento o `yfinance` fallisce temporaneamente, la raccolta del giorno successivo recupera automaticamente fino a 5 giornate di borsa arretrate e le consolida tramite upsert idempotente su `(symbol, date)`.
  - Se `collect_all_watched_symbols()` fallisce solo su alcuni simboli, quelli riusciti vengono comunque salvati; su `POST /collect` manuale il servizio restituisce HTTP `207 Multi-Status` (`PARTIAL_FAILURE`) elencando per ogni simbolo lo stato (`UPDATED`, `NO_DATA`, `PROVIDER_ERROR`), oltre a registrare gli errori nei log.
- **Come se ne accorge il client**:
  - Consultando `GET /prices/{symbol}/latest` (o `history`), il client riceve esplicitamente il campo `date` dell'ultima candela disponibile e può verificare se è antecedente all'ultima chiusura di mercato; in caso di mancata raccolta iniziale di un simbolo nuovo, riceve `404` da `GET /prices/{symbol}/latest` e l'eventuale ordine viene registrato come `REJECTED` con motivazione `NO_PRICE`.
  - Analogamente, su `POST /orders`, la risposta include `price` e `price_date` effettivamente utilizzati per valutare l'ordine.
