# Schema del database

Il progetto usa quattro database PostgreSQL separati, uno per ciascun servizio. Il diagramma mostra tutte le nove tabelle; le linee indicano esclusivamente chiavi esterne realmente definite nel database.

<!-- mermaid-checked: every attribute is `<type> <name> [<key>] ["<description>"]` with at most one of PK/FK/UK, no \n in descriptions, no {} in descriptions, every relationship label is double-quoted -->
```mermaid
erDiagram
    users ||--o{ user_operations : "registra"
    portfolios ||--o{ positions : "contiene"

    users {
        string email PK
        datetime created_at
        string status
    }

    user_operations {
        string operation_id PK
        string user_email FK
        string operation_type
        datetime created_at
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
```

## Database per servizio

| Servizio | Database | Tabelle |
|---|---|---|
| `users` | PostgreSQL | `users`, `user_operations` |
| `market-data` | PostgreSQL | `watchlist`, `daily_prices` |
| `portfolio` | PostgreSQL | `portfolios`, `positions`, `applied_orders` |
| `orders` | PostgreSQL | `orders` |

`watchlist` ha una chiave primaria composta da `user_email` e `symbol`; `daily_prices` da `symbol` e `date`; `positions` da `user_email` e `symbol`. I campi `user_email` negli altri servizi e `applied_orders.order_id` identificano riferimenti logici tra database distinti, non chiavi esterne.
