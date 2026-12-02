"""Minuscolo client grafico (solo stdlib: tkinter + urllib) per testare la piattaforma."""
import json
import threading
import tkinter as tk
import urllib.error
import urllib.parse
import urllib.request
import uuid
from tkinter import scrolledtext, ttk

URLS = {
    "users": "http://localhost:8001",
    "market": "http://localhost:8002",
    "portfolio": "http://localhost:8003",
    "orders": "http://localhost:8004",
}


class TestClient(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("Paper Trading - Test Client")
        self.geometry("760x560")

        self.email = tk.StringVar(value="mario@example.com")
        self.symbol = tk.StringVar(value="AAPL")
        self.side = tk.StringVar(value="BUY")
        self.qty = tk.StringVar(value="2")
        self.days = tk.StringVar(value="5")
        self.idem_key = tk.StringVar(value=str(uuid.uuid4()))

        self._build_ui()

    def _build_ui(self):
        pad = {"padx": 6, "pady": 4}

        # Riga 1: Utente + Portafoglio
        f1 = ttk.LabelFrame(self, text="Utente & Portafoglio")
        f1.pack(fill="x", **pad)
        ttk.Label(f1, text="Email:").pack(side="left", padx=4)
        ttk.Entry(f1, textvariable=self.email, width=26).pack(side="left", padx=4)
        ttk.Button(f1, text="Crea Utente", command=self.create_user).pack(side="left", padx=2)
        ttk.Button(f1, text="Verifica", command=self.get_user).pack(side="left", padx=2)
        ttk.Button(f1, text="Elimina", command=self.delete_user).pack(side="left", padx=2)
        ttk.Button(f1, text="Apri Portafoglio", command=self.open_portfolio).pack(side="left", padx=6)
        ttk.Button(f1, text="Stato Portafoglio", command=self.get_portfolio).pack(side="left", padx=2)

        # Riga 2: Market Data
        f2 = ttk.LabelFrame(self, text="Watchlist & Prezzi")
        f2.pack(fill="x", **pad)
        ttk.Label(f2, text="Simbolo:").pack(side="left", padx=4)
        ttk.Entry(f2, textvariable=self.symbol, width=10).pack(side="left", padx=4)
        ttk.Button(f2, text="Segui", command=self.add_watchlist).pack(side="left", padx=2)
        ttk.Button(f2, text="Watchlist", command=self.get_watchlist).pack(side="left", padx=2)
        ttk.Button(f2, text="Ultimo", command=self.latest_price).pack(side="left", padx=2)
        ttk.Button(f2, text="Storico 30g", command=self.history_price).pack(side="left", padx=2)
        ttk.Label(f2, text="N:").pack(side="left", padx=(6, 2))
        ttk.Entry(f2, textvariable=self.days, width=4).pack(side="left")
        ttk.Button(f2, text="Media", command=self.avg_price).pack(side="left", padx=2)
        ttk.Button(f2, text="Raccogli (/collect)", command=self.collect).pack(side="left", padx=6)

        # Riga 3: Ordini
        f3 = ttk.LabelFrame(self, text="Ordini (usa la stessa Idempotency-Key per testare i retry)")
        f3.pack(fill="x", **pad)
        ttk.Combobox(f3, textvariable=self.side, values=["BUY", "SELL"], width=6, state="readonly").pack(
            side="left", padx=4
        )
        ttk.Label(f3, text="Qty:").pack(side="left")
        ttk.Entry(f3, textvariable=self.qty, width=6).pack(side="left", padx=4)
        ttk.Label(f3, text="Key:").pack(side="left")
        ttk.Entry(f3, textvariable=self.idem_key, width=36).pack(side="left", padx=4)
        ttk.Button(f3, text="Nuova Key", command=lambda: self.idem_key.set(str(uuid.uuid4()))).pack(
            side="left", padx=2
        )
        ttk.Button(f3, text="Invia Ordine", command=self.send_order).pack(side="left", padx=4)
        ttk.Button(f3, text="Ordini Utente", command=self.list_orders).pack(side="left", padx=2)

        # Output
        self.out = scrolledtext.ScrolledText(self, font=("Consolas", 9))
        self.out.pack(fill="both", expand=True, **pad)

    def _call(self, method: str, url: str, body: dict | None = None, headers: dict | None = None):
        def worker():
            req_headers = {"X-Request-ID": str(uuid.uuid4()), **(headers or {})}
            data = None
            if body is not None:
                data = json.dumps(body).encode()
                req_headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=12) as resp:
                    raw = resp.read().decode()
                    rid = resp.headers.get("X-Request-ID", "-")
                    self._show(f"{method} {url} -> {resp.status} (rid={rid})", raw)
            except urllib.error.HTTPError as exc:
                raw = exc.read().decode()
                rid = exc.headers.get("X-Request-ID", "-") if exc.headers else "-"
                self._show(f"{method} {url} -> {exc.code} (rid={rid})", raw)
            except Exception as exc:
                self._show(f"{method} {url} -> ERRORE", str(exc))

        threading.Thread(target=worker, daemon=True).start()

    def _show(self, header: str, body: str):
        try:
            pretty = json.dumps(json.loads(body), indent=2, ensure_ascii=False) if body else "(vuoto)"
        except Exception:
            pretty = body or "(vuoto)"
        self.after(0, lambda: self._append(f"=== {header} ===\n{pretty}\n\n"))

    def _append(self, text: str):
        self.out.insert("1.0", text)

    def _email(self) -> str:
        return urllib.parse.quote(self.email.get().strip().lower())

    def _sym(self) -> str:
        return urllib.parse.quote(self.symbol.get().strip().upper())

    def create_user(self):
        self._call("POST", f"{URLS['users']}/users", {"email": self.email.get().strip()})

    def get_user(self):
        self._call("GET", f"{URLS['users']}/users/{self._email()}")

    def delete_user(self):
        self._call("DELETE", f"{URLS['users']}/users/{self._email()}")

    def open_portfolio(self):
        self._call("POST", f"{URLS['portfolio']}/portfolios", {"email": self.email.get().strip()})

    def get_portfolio(self):
        self._call("GET", f"{URLS['portfolio']}/portfolios/{self._email()}")

    def add_watchlist(self):
        self._call(
            "POST",
            f"{URLS['market']}/watchlist",
            {"user_email": self.email.get().strip(), "symbol": self.symbol.get().strip()},
        )

    def get_watchlist(self):
        self._call("GET", f"{URLS['market']}/watchlist/{self._email()}")

    def latest_price(self):
        self._call("GET", f"{URLS['market']}/prices/{self._sym()}/latest")

    def history_price(self):
        self._call("GET", f"{URLS['market']}/prices/{self._sym()}/history?days=30")

    def avg_price(self):
        self._call("GET", f"{URLS['market']}/prices/{self._sym()}/average?days={self.days.get().strip()}")

    def collect(self):
        self._call("POST", f"{URLS['market']}/collect")

    def send_order(self):
        try:
            qty = int(self.qty.get().strip())
        except ValueError:
            self._show("POST /orders -> ERRORE INPUT", "La quantita' deve essere un intero")
            return
        self._call(
            "POST",
            f"{URLS['orders']}/orders",
            {
                "user_email": self.email.get().strip(),
                "symbol": self.symbol.get().strip(),
                "side": self.side.get(),
                "quantity": qty,
            },
            headers={"Idempotency-Key": self.idem_key.get().strip()},
        )

    def list_orders(self):
        self._call("GET", f"{URLS['orders']}/orders?user_email={self._email()}")


if __name__ == "__main__":
    TestClient().mainloop()
