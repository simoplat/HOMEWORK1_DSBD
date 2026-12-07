# Relazione Tecnica — Homework 1 DSBD

## 1. Architettura e scelte progettuali

### Scomposizione in microservizi e database separati
Il sistema è suddiviso in quattro microservizi indipendenti, ciascuno con un proprio database PostgreSQL isolato su una rete Docker interna dedicata (`users-net`, `market-data-net`, `portfolio-net`, `orders-net`), mentre i servizi comunicano tra loro su `services-net`:

1. **`users` (porta 8001, DB `db-users`)**: gestisce il ciclo di vita dell'utente tramite un `id` UUID (chiave primaria) e uno stato (`ACTIVE`, `DELETING`, `DELETED`). Un indice univoco parziale su `email` (`WHERE status != 'DELETED'`) garantisce al più un solo account attivo o in cancellazione per email, consentendo la creazione di un nuovo account con la stessa email (e nuovo `id`) dopo il completamento della cancellazione. Espone `POST /users`, `GET /users/{email}`, `GET /users/by-id/{user_id}` e `DELETE /users/{email}`.
2. **`market-data` (porta 8002, DB `db-market-data`)**: gestisce le watchlist per `user_id` (`watchlist`) e la serie storica giornaliera (`daily_prices`, una riga per coppia `(symbol, date)`). Interroga la fonte esterna `yfinance` all'aggiunta di un nuovo simbolo (storico di 1 mese, serializzato per simbolo tramite lock locale) e tramite scheduler giornaliero.
3. **`portfolio` (porta 8003 REST, 50051 gRPC, DB `db-portfolio`)**: mantiene saldo (`cash`), stato (`ACTIVE` | `CLOSING`), posizioni (`positions`) e registro di deduplicazione (`applied_orders`) indicizzati per `user_id`. Espone REST per apertura, lettura, ritiro simulato del cash (`POST /portfolios/{email}/withdraw`) e cancellazione per ID (`DELETE /portfolios/by-id/{user_id}`), oltre a gRPC (`Portfolio.ApplyOrder`) per l'applicazione atomica degli ordini.
4. **`orders` (porta 8004, DB `db-orders`)**: riceve gli ordini dal client con `Idempotency-Key` (associandoli a `user_id`), legge l'ultima chiusura da `market-data`, invoca `portfolio.ApplyOrder` via gRPC e salva l'esito (`EXECUTED`, `REJECTED` o `PENDING`) insieme al prezzo e alla data usati.

### Stack tecnologico e igiene dei microservizi
- **Linguaggio e framework**: Python 3.12 con FastAPI, SQLAlchemy 2 (sincrono), `psycopg` (driver PostgreSQL) e `httpx`. La scelta di mantenere lo stesso stack sincrono su tutti e quattro i servizi evita complessità accidentale e rende uniforme la gestione di transazioni e retry.
- **Tipi monetari**: in `portfolio` e `orders` gli importi e i prezzi usano `DECIMAL(18, 4)` sul database e `Decimal` in Python (trasmessi come stringa in gRPC `ApplyOrderRequest.price`), evitando errori di arrotondamento IEEE 754 tipici dei `float`.
- **Osservabilità e igiene**: ogni servizio espone `GET /health` (verifica connettività DB con `SELECT 1`), restituisce `503 Service Unavailable` su `OperationalError`/`PoolTimeoutError` del DB e usa un middleware HTTP per propagare `X-Request-ID` in ogni log (`rid=...`) e in tutte le chiamate HTTP e gRPC (`x-request-id` nei metadata).

### Scelte e alternative considerate
- **Comunicazione sincrona REST + gRPC**: come previsto dalla traccia, `orders -> portfolio` usa gRPC con Protobuf (`ApplyOrder`) per avere un contratto tipizzato e compatto sul percorso critico di esecuzione; le altre chiamate interne usano REST/JSON su HTTP sincrono, evitando l'introduzione di broker di messaggi o code non necessari in questo homework.
- **Politica di cancellazione dell'utente (`DELETE /users/{email}`) e macchina a stati**:
  - *Scelta adottata*: `User` possiede un `id` UUID e una macchina a stati irreversibile `ACTIVE -> DELETING -> DELETED` (oltre al flag `portfolio_deleted`).
    1. Alla chiamata `DELETE /users/{email}`, `users` acquisisce `SELECT ... FOR UPDATE` sull'account non-`DELETED`, lo porta subito in `DELETING` e committa. Da questo istante sono bloccati (`403`) nuovi acquisti (`BUY`), apertura nuovi portafogli (`POST /portfolios`), aggiunte in watchlist (`POST /watchlist`) e (`409`) nuove registrazioni con la stessa email, mentre l'utente può ancora vendere (`SELL`) le azioni rimaste e prelevare (`withdraw`) il cash.
    2. `users` invoca `DELETE /portfolios/by-id/{user_id}`: se il portafoglio ha ancora cash o azioni, `portfolio` lo marca `CLOSING` (bloccando anche eventuali `BUY` già in volo dentro `ApplyOrder`) e risponde `409`, lasciando l'utente in `DELETING`.
    3. Quando cash e azioni sono zero, `portfolio` elimina portafoglio e posizioni, ma conserva gli esiti in `applied_orders` come tombstone d'idempotenza: un retry PENDING dopo un timeout può così recuperare il risultato anche durante la cancellazione. `users` registra `portfolio_deleted=True` (impedendo nuove vendite), elimina per `user_id` la watchlist (`DELETE /watchlist/by-id/{user_id}`) e gli ordini (`DELETE /orders/by-user/{user_id}`), e infine porta l'utente in `DELETED` con `deleted_at`.
    4. Se `market-data` o `orders` non sono raggiungibili (`503`), la `DELETE` è ripetibile in modo idempotente fino al completamento (`DELETED`), momento in cui l'email torna registrabile con un nuovo `id` senza alcuna collisione con i vecchi dati.
  - *Protezioni anti-TOCTOU e retry*: `portfolio_lifecycle` conserva un gate per `user_id` (`OPEN`, `CLOSING`, `CLOSED`) anche dopo l'eliminazione del portafoglio. Apertura, applicazione degli ordini, prelievo e cancellazione serializzano le operazioni sul gate: una cancellazione su un utente senza portafoglio crea comunque il tombstone `CLOSED`, impedendo a una richiesta di apertura ritardata di ricrearlo. `CLOSING` consente la liquidazione (`SELL` e `withdraw`), ma blocca nuovi acquisti; `CLOSED` impedisce ogni nuova applicazione.
  - `order_user_lifecycle` applica la stessa barriera nel database di `orders`: l'inserimento di un ordine e la cancellazione degli ordini si sincronizzano sulla riga dell'utente; la cancellazione chiude il gate e rimuove gli ordini nella stessa transazione. Una richiesta che arriva dopo non può ricreare ordini orfani. Un retry PENDING viene comunque inviato a `ApplyOrder`: se il tentativo precedente era riuscito, il servizio restituisce il risultato salvato; altrimenti il gate di `portfolio` rifiuta una nuova applicazione non consentita.
  - I controlli post-commit su `portfolio` e `market-data` restano una difesa aggiuntiva contro lo stato `DELETING`; la correttezza non si basa solo su una verifica remota separata dalla scrittura. Le operazioni remote possono fallire lasciando l'account `DELETING`: il retry ripete i passi idempotenti fino a `DELETED`.

---

## 2. Chiamate remote e idempotenza

Tutte le chiamate remote hanno **timeout configurabili** (`HTTP_TIMEOUT=3s`, `GRPC_TIMEOUT=3s`) e **retry con backoff esponenziale** (`MAX_ATTEMPTS=3`, attese `0.3s`, `0.6s`) esclusivamente sulle operazioni idempotenti e su errori transitori:

| Chiamata | Protocollo | Idempotenza | Gestione errori e retry |
|---|---|---|---|
| `orders -> market-data` (`GET /prices/{symbol}/latest`) | HTTP GET | Intrinsecamente idempotente (sola lettura) | Retry su errori di rete e `5xx`. Se `market-data` non risponde, l'ordine resta `PENDING` (`202`). Se risponde `404`, l'ordine viene marcato `REJECTED` (`NO_PRICE` -> `404`). |
| `orders -> portfolio` (`ApplyOrder`) | gRPC | Idempotente tramite `order_id` (`applied_orders` PK) | Retry solo su `UNAVAILABLE` e `DEADLINE_EXCEEDED`. Errori definitivi -> `REJECTED` (`422` per `INVALID_ARGUMENT`, `502` per gli altri). `PORTFOLIO_NOT_FOUND` -> `404`; `REJECTED_USER_DELETING` -> `403`. Se il timeout persiste, l'ordine resta `PENDING` (`202`). |
| `portfolio / market-data / orders -> users` (`GET /users/{email}`, `GET /users/by-id/{user_id}`) | HTTP GET | Intrinsecamente idempotente | Retry su errori di rete e `5xx`; `404` -> `404` al client; stato `DELETING` -> `403` per operazioni non consentite (`BUY`, apertura portafoglio, aggiunta watchlist); indisponibilità persistente -> `503`. |
| `users -> market-data / orders / portfolio` (`DELETE` per `user_id`) | HTTP DELETE | Idempotente (`204` o `404` considerati successo) | Retry su errori di rete e `5xx`. `portfolio` marca `CLOSING` e risponde `409` se il portafoglio non è vuoto (propagato subito senza toccare `watchlist`/`orders`, lasciando l'utente in `DELETING`); su errori transitori persistenti `users` restituisce `503`. |
| `market-data -> yfinance` (`history`) | HTTPS (libreria) | Idempotente lato DB via `INSERT ... ON CONFLICT DO UPDATE` su `(symbol, date)` | Distingue assenza dati (`NO_DATA` -> `404` su `POST /watchlist`) da errori di rete/rate-limit (`PROVIDER_ERROR` -> `503`). |

### Garanzia dell'Invariante 2 (una sola applicazione per ordine)
- Il client invia `POST /orders` con header obbligatorio `Idempotency-Key` (UUID), che diventa la chiave primaria `orders.id`.
- Se l'ordine è già completato (`EXECUTED` o `REJECTED`), `orders` controlla che payload e `user_id` coincidano (`409` in caso contrario) e restituisce l'esito registrato senza richiamare `portfolio`; il replay di un ordine concluso rimane tale anche se l'utente è nel frattempo `DELETING`.
- Se `orders` fissa `price` e `price_date` sul record `PENDING` prima della chiamata gRPC, un retry successivo a un `DEADLINE_EXCEEDED` invia a `portfolio` lo stesso `order_id` e lo stesso prezzo.
- In `portfolio`, `ApplyOrder` controlla la tabella `applied_orders` (PK `order_id`) nella stessa transazione ACID che aggiorna `portfolios` e `positions`: se `order_id` è già presente, non modifica alcun saldo e restituisce l'esito già registrato (`replayed=True`).

---

## 3. Richieste concorrenti e invarianti

I punti di conflitto tra richieste concorrenti sono risolti direttamente tramite vincoli e lock ACID di PostgreSQL, senza coordinazione esterna:

1. **Registrazione concorrente dello stesso utente (`POST /users`)** e **apertura concorrente dello stesso portafoglio (`POST /portfolios`)**:
   - In `users`, decide l'**indice univoco parziale** `uq_users_active_email` su `email WHERE status != 'DELETED'`: la prima `INSERT` committa (`201`), la seconda riceve `IntegrityError` e restituisce `409 Conflict` (mentre dopo `DELETED` è consentito creare un nuovo account con la stessa email e un nuovo `id`).
   - In `portfolio`, la PK `portfolios.user_id` evita duplicati e il lock su `portfolio_lifecycle.user_id` serializza apertura, ordini e cancellazione. Il tombstone `CLOSED` resta anche quando non esisteva un portafoglio da eliminare.
2. **Aggiunta concorrente in watchlist (`POST /watchlist`)** e **raccolta prezzi concorrente**:
   - In `watchlist`, `INSERT ... ON CONFLICT DO NOTHING` sulla PK `(user_id, symbol)` evita errori di duplicazione (con lock per simbolo sul fetch iniziale da `yfinance` e verifica post-commit sullo stato `ACTIVE`).
   - In `daily_prices`, `INSERT ... ON CONFLICT DO UPDATE` sulla PK `(symbol, date)` mantiene esattamente una riga per simbolo e giornata.
3. **Invio concorrente dello stesso ordine (stessa `Idempotency-Key`)**:
   - La PK `orders.id` fa vincere una sola `INSERT` iniziale; subito dopo `orders` acquisisce `SELECT ... FOR UPDATE` sulla riga `orders.id`, serializzando eventuali retry concorrenti con la stessa chiave. Il payload include anche `user_id`, così il riuso della stessa email da parte di un nuovo account non viene confuso con un replay.
   - `order_user_lifecycle.user_id` serializza l'ammissione di nuovi ordini con la pulizia: la transazione di cancellazione imposta `CLOSED` e rimuove gli ordini insieme; un inserimento concorrente o precede la pulizia ed è rimosso, oppure la segue e viene rifiutato.
4. **Ordini concorrenti sullo stesso portafoglio (chiavi diverse, stesso `user_id`) e race con `DELETE /users`**:
   - All'interno di `portfolio.ApplyOrder`, una singola transazione acquisisce un lock esclusivo di riga con `SELECT ... FROM portfolios WHERE user_id = :uid FOR UPDATE`.
   - Gli ordini dello stesso utente vengono quindi serializzati: il secondo legge `cash` e `quantity` già aggiornati dal primo. Per ordini `BUY`, `ApplyOrder` verifica inoltre che l'account sia `ACTIVE` (su `users` prima del lock) e che `pf.status == 'ACTIVE'` sotto lock (`REJECTED_USER_DELETING` altrimenti).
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
