# Schema del database

Il progetto usa quattro database PostgreSQL separati, uno per ciascun servizio. Il diagramma mostra tutte le sette tabelle; le linee indicano esclusivamente chiavi esterne realmente definite nel database.

```mermaid
erDiagram
    portfolios ||--o{ positions : "contiene"

    users {
        string email PK
        datetime created_at
    }

    watchlist {
        string user_email PK
        string symbol PK
    }

    daily_prices {
        string symbol PK
        date date PK
        float open
        float high
        float low
        float close
        bigint volume
    }

    portfolios {
        string user_email PK
        decimal cash
        datetime created_at
    }

    positions {
        string user_email PK "FK to portfolios.user_email"
        string symbol PK
        bigint quantity
    }

    applied_orders {
        string order_id PK
        string user_email
        string symbol
        string side
        bigint quantity
        decimal price
        string status
        datetime processed_at
    }

    orders {
        string id PK
        string user_email
        string symbol
        string side
        bigint quantity
        string status
        string reason
        decimal price
        date price_date
        datetime created_at
        datetime updated_at
    }
```

## Database per servizio

| Servizio | Database | Tabelle |
|---|---|---|
| `users` | PostgreSQL (`db-users`) | `users` |
| `market-data` | PostgreSQL (`db-market-data`) | `watchlist`, `daily_prices` |
| `portfolio` | PostgreSQL (`db-portfolio`) | `portfolios`, `positions`, `applied_orders` |
| `orders` | PostgreSQL (`db-orders`) | `orders` |

`watchlist` ha chiave primaria composta `(user_email, symbol)`; `daily_prices` ha chiave primaria composta `(symbol, date)`; `positions` ha chiave primaria composta `(user_email, symbol)`. I campi `user_email` negli altri servizi e `applied_orders.order_id` sono riferimenti logici tra database distinti, non chiavi esterne.
