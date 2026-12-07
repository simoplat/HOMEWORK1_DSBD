# Relazione tecnica — Homework 1 DSBD

La piattaforma simula il paper trading: raccoglie prezzi giornalieri OHLCV, gestisce watchlist e portafogli con capitale virtuale iniziale di 10.000 USD e registra gli ordini.

## 1. Architettura e scelte progettuali

### Servizi e responsabilità

Il sistema è composto da quattro microservizi Python/FastAPI, ciascuno con un database PostgreSQL dedicato. Docker Compose separa i database su reti interne e collega i servizi applicativi tramite `services-net`.

| Servizio | Porte | Responsabilità |
|---|---|---|
| `users` | REST 8001 | Registrazione, consultazione e cancellazione degli utenti. Ogni account ha un UUID immutabile e uno stato `ACTIVE`, `DELETING` o `DELETED`. |
| `market-data` | REST 8002 | Watchlist per `user_id`, raccolta dei prezzi da Yahoo Finance e query sullo storico giornaliero. |
| `portfolio` | REST 8003, gRPC 50051 | Saldo e posizioni; applicazione atomica degli ordini tramite `ApplyOrder`. |
| `orders` | REST 8004 | Ricezione e deduplicazione degli ordini, lettura del prezzo e invocazione di `portfolio`. |

I servizi condividono Python 3.12, FastAPI, SQLAlchemy sincrono, PostgreSQL/`psycopg` e `httpx`. Gli importi e i prezzi registrati in `orders` e `portfolio` usano `Decimal` e `DECIMAL(18, 4)` per evitare errori di arrotondamento dei `float`. Un `X-Request-ID` viene propagato nelle chiamate interne e nei log.

### Comunicazione e decisioni principali

`orders` invoca `portfolio` via gRPC con un contratto Protobuf tipizzato: è la chiamata sul percorso critico che applica l'ordine. Le altre comunicazioni interne usano REST/JSON. Per questo progetto si è preferita la comunicazione sincrona a un broker o a code: riduce i componenti da gestire, pur lasciando al client la gestione degli esiti `PENDING`.

La cancellazione dell'utente usa una macchina a stati `ACTIVE → DELETING → DELETED`, coordinata da `users` tramite chiamate `DELETE` idempotenti agli altri servizi. L'account passa a `DELETING` prima della pulizia; gli acquisti, la creazione di un portafoglio e le nuove voci in watchlist vengono bloccati, mentre l'utente può liquidare le posizioni e prelevare il saldo. Se il portafoglio non è vuoto, `portfolio` lo marca `CLOSING` e risponde `409`: la cancellazione resta incompleta e può essere ripresa dopo la liquidazione. Un errore temporaneo lascia l'account in `DELETING`, così una nuova `DELETE` può proseguire la pulizia. Solo al termine lo stato diventa `DELETED` e l'email può essere riutilizzata con un nuovo UUID.

## 2. Chiamate remote e idempotenza

Le chiamate HTTP interne hanno un timeout configurabile (3 s di default); `ApplyOrder` usa un deadline gRPC configurabile (anch'esso 3 s). I retry previsti usano al massimo 3 tentativi, con attese di 0,3 s e 0,6 s. I `GET` interni vengono ritentati su errori di rete o risposte `5xx`; per le `DELETE`, `204` e `404` sono successi idempotenti, mentre il `409` del portafoglio viene restituito subito per consentire la liquidazione. `yfinance` non ha un timeout o un retry applicativo configurato.

| Chiamata | Comportamento in caso di errore |
|---|---|
| `orders → market-data`: `GET /prices/{symbol}/latest` | `GET` con retry su rete/`5xx`. Se il servizio resta irraggiungibile, l'ordine rimane `PENDING` e `POST /orders` risponde `202`. Se non è disponibile un prezzo, l'ordine viene rifiutato con motivazione `NO_PRICE`. |
| `orders → portfolio`: gRPC `ApplyOrder` | Retry solo su `UNAVAILABLE` e `DEADLINE_EXCEEDED`. Se l'esito resta ambiguo, l'ordine rimane `PENDING`; errori definitivi diventano un rifiuto. Il client può riprovare con la stessa chiave. |
| `portfolio`, `market-data`, `orders → users`: `GET` utente | GET idempotente, ritentato su rete/`5xx`; un `404` indica utente inesistente, mentre un'indisponibilità persistente viene segnalata come errore al servizio chiamante. |
| `users → portfolio`, `market-data`, `orders`: `DELETE` per `user_id` | Operazioni ripetibili: `204` e `404` sono considerati completamento. Il `409` di `portfolio` indica che il portafoglio va prima liquidato; dopo gli errori persistenti `users` restituisce `503` e conserva lo stato `DELETING`. |
| `market-data → yfinance`: download dello storico | Il download può produrre `NO_DATA` o `PROVIDER_ERROR`; non è previsto un retry applicativo. L'upsert nel database rende idempotente il salvataggio, non la chiamata al provider. |

Per `POST /orders` il client invia un `Idempotency-Key` UUID, usato come chiave primaria dell'ordine. Il servizio fissa prezzo e data sul record `PENDING` prima di invocare gRPC: i retry riutilizzano così gli stessi dati. `portfolio` registra `order_id` in `applied_orders` nella stessa transazione che aggiorna saldo e posizioni; se riceve nuovamente quell'ID con lo stesso payload, restituisce l'esito già registrato senza applicare l'ordine una seconda volta. Il registro è conservato anche dopo l'eliminazione del portafoglio, così un retry ancora `PENDING` può recuperare l'esito durante la cancellazione. Il riuso della chiave con dati diversi è rifiutato con `409`.

## 3. Richieste concorrenti e criteri di precedenza

La risoluzione dei conflitti si basa su vincoli e lock transazionali in PostgreSQL, non su coordinamento in memoria tra servizi.

- **Registrazioni con la stessa email:** l'indice univoco parziale in `users` permette un solo account non `DELETED`; una registrazione concorrente perde con `409`. Dopo la cancellazione completa, la stessa email può essere usata per un nuovo UUID.
- **Aperture, ordini e cancellazione del portafoglio:** il gate persistente `portfolio_lifecycle`, bloccato per `user_id`, serializza queste operazioni. La chiave primaria del portafoglio impedisce aperture duplicate; il gate `CLOSED` impedisce che una richiesta tardiva lo ricrei. `CLOSING` consente la liquidazione, ma blocca i nuovi acquisti.
- **Ordini sullo stesso portafoglio:** `ApplyOrder` blocca la riga del portafoglio con `SELECT ... FOR UPDATE`. Ogni ordine legge quindi il saldo e le quantità aggiornati dall'operazione precedente. Controlli applicativi e vincoli `CHECK` impediscono saldi o quantità negativi; saldo, posizione ed esito idempotente vengono aggiornati nella stessa transazione.
- **Retry concorrenti dello stesso ordine:** la chiave primaria `orders.id` individua un solo ordine e il lock sulla sua riga serializza i retry. Se la stessa chiave arriva con un payload differente, la richiesta viene rifiutata.
- **Aggiunta in watchlist e cancellazione:** `watchlist_lifecycle` serializza inserimenti e rimozione totale. La cancellazione chiude il gate e rimuove le voci nella stessa transazione; un inserimento concorrente o viene rimosso dalla pulizia o viene rifiutato. La chiave `(user_id, symbol)` evita doppioni.
- **Pulizia degli ordini:** `order_user_lifecycle` chiude l'ammissione e rimuove gli ordini nella stessa transazione, impedendo a richieste tardive di ricreare record dopo la cancellazione. Per lo storico prezzi, la chiave `(symbol, date)` e l'upsert mantengono una sola riga per titolo e data.

L'identità viene riferita tramite UUID, non soltanto tramite email: una richiesta tardiva per il vecchio ID non può operare sul nuovo account che riutilizza la stessa email.

## 4. Fonte esterna e raccolta dei prezzi

La fonte è `yfinance`, libreria che interroga Yahoo Finance senza API key. Non è stato scelto un piano commerciale con una quota pubblicata: la fonte non espone un limite formale su cui basare un confronto numerico, e può applicare limitazioni di frequenza non documentate. Di conseguenza il carico va considerato best-effort, non garantito da una quota contrattuale.

- **Nuovo simbolo:** se non esistono ancora righe per il simbolo in `daily_prices`, il primo `POST /watchlist` scarica uno storico `1mo` con una chiamata a `history`. Le richieste concorrenti di inizializzazione dello stesso simbolo sono serializzate da un lock locale al processo; se il provider non restituisce dati, la richiesta fallisce con `404` (`NO_DATA`) o `503` (`PROVIDER_ERROR`).
- **Raccolta periodica:** APScheduler esegue `collect_all_watched_symbols()` ogni giorno alle 22:15, fuso `Europe/Rome`. Per `S` simboli distinti nelle watchlist il job effettua `S` chiamate `history(period="5d", interval="1d")`, una per simbolo, indipendentemente dal numero di utenti che lo seguono. L'orario è stato scelto per collocare la raccolta dopo la chiusura del mercato statunitense; la differenza esatta rispetto alla chiusura varia durante i periodi in cui cambiano le date del passaggio all'ora legale tra Stati Uniti ed Europa.
- **Errori e recupero:** ogni simbolo viene elaborato separatamente, quindi un errore non annulla i dati già salvati per gli altri. Il job automatico registra gli esiti e gli errori nei log; `POST /collect` consente una raccolta manuale e restituisce `207 Multi-Status` se almeno un simbolo ha `PROVIDER_ERROR`, elencando lo stato di ciascuno. La finestra `5d` può recuperare dati recenti al successivo job riuscito, ma non garantisce il recupero di lacune più vecchie. L'upsert su `(symbol, date)` evita duplicati se una giornata viene scaricata più volte.
- **Visibilità per il client:** `GET /prices/{symbol}/latest` e lo storico restituiscono la data dell'ultima quotazione disponibile; `POST /orders` include `price` e `price_date` usati per l'ordine. Il servizio non verifica se la data è abbastanza recente né invia una notifica al client per un job automatico fallito: il client deve confrontare la data con l'ultima seduta attesa. Se manca qualunque prezzo, la query risponde `404` e l'ordine viene registrato come `REJECTED` con motivazione `NO_PRICE`.
