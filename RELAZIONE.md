# Relazione tecnica — Homework 1 DSBD

La piattaforma simula il paper trading: raccoglie prezzi giornalieri OHLCV, gestisce watchlist e portafogli con capitale virtuale iniziale di 10.000 USD e registra gli ordini.

## 1. Architettura e scelte progettuali

### Servizi e responsabilità

Il sistema è composto da quattro microservizi Python/FastAPI, ciascuno con un database PostgreSQL dedicato. Docker Compose separa i database su reti interne e collega i servizi applicativi tramite `services-net`.

| Servizio | Porte | Responsabilità |
|---|---|---|
| `users` | REST 8001 | Registrazione, consultazione e cancellazione degli utenti. Ogni account ha un UUID immutabile e uno stato `ACTIVE`, `DELETING` o `DELETED`. |
| `market-data` | REST 8002 | Watchlist per `user_id`, raccolta dei prezzi da Twelve Data e query sullo storico giornaliero. |
| `portfolio` | REST 8003, gRPC 50051 | Saldo e posizioni; applicazione atomica degli ordini tramite `ApplyOrder`. |
| `orders` | REST 8004 | Ricezione e deduplicazione degli ordini, lettura del prezzo e invocazione di `portfolio`. |

I servizi condividono Python 3.12, FastAPI, SQLAlchemy sincrono, PostgreSQL/`psycopg` e `httpx`. Gli importi e i prezzi registrati in `orders` e `portfolio` usano `Decimal` e `DECIMAL(18, 4)` per evitare errori di arrotondamento dei `float`. Un `X-Request-ID` viene propagato nelle chiamate interne e nei log.

### Comunicazione e decisioni principali

`orders` invoca `portfolio` via gRPC con un contratto Protobuf tipizzato: è la chiamata sul percorso critico che applica l'ordine. Le altre comunicazioni interne usano REST/JSON. Per questo progetto si è preferita la comunicazione sincrona a un broker o a code: riduce i componenti da gestire, pur lasciando al client la gestione degli esiti `PENDING`.

La cancellazione dell'utente usa una macchina a stati `ACTIVE → DELETING → DELETED`, coordinata da `users` tramite chiamate `DELETE` idempotenti agli altri servizi. L'account passa a `DELETING` prima della pulizia; gli acquisti, la creazione di un portafoglio e le nuove voci in watchlist vengono bloccati, mentre l'utente può liquidare le posizioni e prelevare il saldo. Se il portafoglio non è vuoto, `portfolio` lo marca `CLOSING` e risponde `409`: la cancellazione resta incompleta e può essere ripresa dopo la liquidazione. Un errore temporaneo lascia l'account in `DELETING`, così una nuova `DELETE` può proseguire la pulizia. Solo al termine lo stato diventa `DELETED` e l'email può essere riutilizzata con un nuovo UUID.

## 2. Chiamate remote e idempotenza

Le chiamate HTTP interne hanno un timeout configurabile (3 s di default); l'aggiornamento prezzo per gli ordini usa separatamente `MARKET_DATA_TIMEOUT` (90 s di default) e un solo tentativo, così un refresh lento non viene duplicato. `ApplyOrder` usa un deadline gRPC configurabile (anch'esso 3 s). Gli altri retry HTTP previsti usano al massimo 3 tentativi, con attese di 0,3 s e 0,6 s. I `GET` interni vengono ritentati su errori di rete o risposte `5xx`; per le `DELETE`, `204` e `404` sono successi idempotenti, mentre il `409` del portafoglio viene restituito subito per consentire la liquidazione. Le chiamate esterne verso Twelve Data hanno un timeout esplicito configurabile (`TWELVE_DATA_TIMEOUT`, default 10 s), rate limiting client-side (token bucket) e gestione differenziata di errori permanenti, limiti al minuto/giorno e retry con backoff esponenziale e jitter su `5xx`, timeout ed errori di rete.

| Chiamata | Comportamento in caso di errore |
|---|---|
| `orders → market-data`: `GET /prices/{symbol}/latest?refresh_if_stale=true` | Una singola richiesta con timeout `MARKET_DATA_TIMEOUT` (90 s di default): market-data aggiorna dal provider solo se il dato è stale. Se il refresh non è disponibile o non restituisce la sessione attesa, `market-data` risponde `503` e l'ordine resta `PENDING` (`POST /orders` risponde `202`); il client può riprovare con la stessa chiave. Un prezzo inesistente (`404`) viene rifiutato con `NO_PRICE`. Gli ordini `PENDING` non vengono rimossi automaticamente, così un retry può riutilizzare la chiave e il prezzo originali anche dopo un esito gRPC ambiguo. |
| `orders → portfolio`: gRPC `ApplyOrder` | Retry solo su `UNAVAILABLE` e `DEADLINE_EXCEEDED`. Se l'esito resta ambiguo, l'ordine rimane `PENDING`; errori definitivi diventano un rifiuto. Il client può riprovare con la stessa chiave. |
| `portfolio`, `market-data`, `orders → users`: `GET` utente | GET idempotente, ritentato su rete/`5xx`; un `404` indica utente inesistente, mentre un'indisponibilità persistente viene segnalata come errore al servizio chiamante. |
| `users → portfolio`, `market-data`, `orders`: `DELETE` per `user_id` | Operazioni ripetibili: `204` e `404` sono considerati completamento. Il `409` di `portfolio` indica che il portafoglio va prima liquidato; dopo gli errori persistenti `users` restituisce `503` e conserva lo stato `DELETING`. |
| `market-data → Twelve Data`: `GET /time_series` | Controlla status HTTP e corpo JSON (`status: "error"` anche con HTTP 200). Errori permanenti (`401/403`, simbolo inesistente `invalid`) senza retry; `429` al minuto con attesa e retry; `429` giornaliero interrompe la raccolta; `5xx`/timeout/rete con retry esponenziale + jitter. L'upsert su `prices(symbol, date)` rende idempotente la scrittura. |

Per `POST /orders` il client invia un `Idempotency-Key` UUID, usato come chiave primaria dell'ordine. Il servizio fissa prezzo e data sul record `PENDING` prima di invocare gRPC: i retry riutilizzano così gli stessi dati. `portfolio` registra `order_id` in `applied_orders` nella stessa transazione che aggiorna saldo e posizioni; se riceve nuovamente quell'ID con lo stesso payload, restituisce l'esito già registrato senza applicare l'ordine una seconda volta. Il registro è conservato anche dopo l'eliminazione del portafoglio, così un retry ancora `PENDING` può recuperare l'esito durante la cancellazione. Il riuso della chiave con dati diversi è rifiutato con `409`.

## 3. Richieste concorrenti e criteri di precedenza

La risoluzione dei conflitti si basa su vincoli e lock transazionali in PostgreSQL, non su coordinamento in memoria tra servizi.

- **Registrazioni con la stessa email:** l'indice univoco parziale in `users` permette un solo account non `DELETED`; una registrazione concorrente perde con `409`. Dopo la cancellazione completa, la stessa email può essere usata per un nuovo UUID.
- **Aperture, ordini e cancellazione del portafoglio:** il gate persistente `portfolio_lifecycle`, bloccato per `user_id`, serializza queste operazioni. La chiave primaria del portafoglio impedisce aperture duplicate; il gate `CLOSED` impedisce che una richiesta tardiva lo ricrei. `CLOSING` consente la liquidazione, ma blocca i nuovi acquisti.
- **Ordini sullo stesso portafoglio:** `ApplyOrder` blocca la riga del portafoglio con `SELECT ... FOR UPDATE`. Ogni ordine legge quindi il saldo e le quantità aggiornati dall'operazione precedente. Controlli applicativi e vincoli `CHECK` impediscono saldi o quantità negativi; saldo, posizione ed esito idempotente vengono aggiornati nella stessa transazione.
- **Retry concorrenti dello stesso ordine:** la chiave primaria `orders.id` individua un solo ordine e il lock sulla sua riga serializza i retry. Se la stessa chiave arriva con un payload differente, la richiesta viene rifiutata.
- **Aggiunta in watchlist e cancellazione:** `watchlist_lifecycle` serializza inserimenti e rimozione totale. La cancellazione chiude il gate e rimuove le voci nella stessa transazione; un inserimento concorrente o viene rimosso dalla pulizia o viene rifiutato. La chiave `(user_id, symbol)` evita doppioni.
- **Pulizia degli ordini:** `order_user_lifecycle` chiude l'ammissione e rimuove gli ordini nella stessa transazione, impedendo a richieste tardive di ricreare record dopo la cancellazione. Per lo storico prezzi, la chiave `(symbol, date)` con vincolo di unicità `uq_prices_symbol_date` e l'upsert mantengono una sola riga per titolo e data; un lock in-process impedisce raccolte concorrenti sovrapposte.

L'identità viene riferita tramite UUID, non soltanto tramite email: una richiesta tardiva per il vecchio ID non può operare sul nuovo account che riutilizza la stessa email.

## 4. Fonte esterna e raccolta dei prezzi

La fonte esterna è **Twelve Data** (`GET /time_series`, `interval=1day`, `timezone=America/New_York`), configurata tramite la variabile d'ambiente obbligatoria `TWELVE_DATA_API_KEY` (il servizio applica fail-fast all'avvio se assente). I limiti del piano gratuito (Basic) sono configurabili via ambiente: **8 crediti/minuto**, **800 crediti/giorno** con reset a **00:00 UTC**, e costo di **1 credito per simbolo** sia per richieste singole sia per batch comma-separated (`symbol=A,B,...`).

- **Nuovo simbolo e controllo di ammissione:** `POST /watchlist` verifica il budget giornaliero prima di ammettere un nuovo simbolo distinto (rifiuto con `422` se supererebbe `800 - 50 = 750` crediti), quindi verifica il simbolo e recupera lo storico iniziale prima di inserirlo. Simboli inesistenti o senza dati vengono rifiutati (`422`); errori temporanei o quota non disponibile impediscono l'inserimento (`503`). Un simbolo già verificato e seguito da altri utenti non richiede un nuovo recupero; lo storico iniziale può usare la riserva giornaliera.
- **Raccolta periodica, backfill e recupero:** APScheduler esegue `run_collection` nel fuso `America/New_York` alle **17:00** (raccolta primaria) e alle **20:00** (secondo tentativo eseguito solo se la raccolta precedente non ha completato tutti i simboli), dal lunedì al venerdì. Il calendario NYSE (`exchange-calendars`) salta anche le festività; raccolta primaria, retry e recupero startup non interrogano il provider nei giorni senza sessione. Una raccolta manuale resta invece disponibile. Per ogni simbolo distinto nelle watchlist viene richiesto l'intervallo dall'ultima data salvata (`symbol_state.last_saved_date`) a oggi, raggruppando i simboli con la stessa `start_date` in batch fino a 8 simboli e normalizzando le date nel fuso `America/New_York` (scartando eventuali righe incomplete). Una risposta vuota o priva della sessione attesa in un giorno di mercato resta un'anomalia, non viene classificata come festività.
- **Budget, token bucket ed errori:** un `TokenBucket` client-side limita il consumo al minuto; il contatore persistente `credit_usage` arresta la raccolta giornaliera lasciando `TWELVE_DATA_DAILY_RESERVE=50` crediti per retry e storici iniziali. Le risposte vengono controllate sia su status HTTP sia sul body JSON (`status: "error"` anche con HTTP 200), gestendo separatamente ciascun simbolo nei batch, evitando retry su errori permanenti, attendendo il minuto successivo su `429` al minuto, interrompendo la raccolta su quota giornaliera esaurita e ritentando `5xx`/timeout/errori di rete con backoff esponenziale e jitter.
- **Visibilità per il client e comportamento di `orders`:** `GET /prices/{symbol}/latest` restituisce prezzo, data, `expected_market_date`, `stale` e `last_successful_collection`. La freschezza è calcolata per simbolo confrontando la data dell'ultima barra con l'ultima sessione NYSE attesa; weekend e festività non creano lacune. `/status` espone la data attesa e segnala i simboli stale con ragione `missing_market_session` e ultima data salvata. Se la risposta del provider è vuota in una sessione prevista, resta salvato l'ultimo prezzo utile e il simbolo viene segnalato stale. Prima di BUY/SELL, `orders` richiede a `market-data` un refresh solo quando il dato è stale; se non si ottiene un prezzo valido, l'ordine resta `PENDING` invece di usare un prezzo vecchio.
