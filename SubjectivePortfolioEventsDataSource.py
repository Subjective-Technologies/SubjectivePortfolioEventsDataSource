import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from subjective_abstract_data_source_package import SubjectiveDataSource

from trading_contracts.market import utc_now
from trading_contracts.plugin_support import as_bool, icon_for


class SubjectivePortfolioEventsDataSource(SubjectiveDataSource):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.execution_mode = str(self._connection.get("execution_mode", "paper"))

    @classmethod
    def connection_schema(cls):
        return {
            "api_key": {"type": "password", "label": "Binance API Key"},
            "api_secret": {"type": "password", "label": "Binance API Secret"},
            "execution_mode": {"type": "select", "label": "Mode", "options": ["paper", "live"], "default": "paper"},
            "testnet": {"type": "bool", "label": "Use Testnet", "default": True},
            "market": {"type": "select", "label": "Market", "options": ["spot", "futures"], "default": "spot"},
            "poll_sec": {"type": "int", "label": "Poll Seconds", "default": 10, "min": 1},
        }

    @classmethod
    def request_schema(cls):
        return {"balances": {"type": "array", "label": "Injected Balances"}, "positions": {"type": "array", "label": "Injected Positions"}, "open_orders": {"type": "array", "label": "Injected Open Orders"}}

    @classmethod
    def output_schema(cls):
        return {
            "kind": {"type": "text", "label": "Kind"}, "exchange": {"type": "text", "label": "Exchange"},
            "ts": {"type": "text", "label": "Timestamp"}, "balances": {"type": "array", "label": "Balances"},
            "open_orders": {"type": "array", "label": "Open Orders"}, "positions": {"type": "array", "label": "Positions"},
            "error": {"type": "text", "label": "Error"},
        }

    @classmethod
    def icon(cls):
        return icon_for(__file__)

    def supports_streaming(self):
        return True

    def _empty(self, request, error=""):
        return {
            "kind": "portfolio", "exchange": "binance", "ts": utc_now(),
            "balances": list(request.get("balances") or []), "open_orders": list(request.get("open_orders") or []),
            "positions": list(request.get("positions") or []), "error": error,
        }

    def run(self, request):
        request = request or {}
        if self.execution_mode != "live" or any(key in request for key in ("balances", "positions", "open_orders")):
            return self._empty(request)
        api_key = self._connection.get("api_key")
        api_secret = self._connection.get("api_secret")
        if not api_key or not api_secret:
            return self._empty(request, "live mode requires api_key and api_secret")
        try:
            from binance import Client
            client = Client(api_key, api_secret, testnet=as_bool(self._connection.get("testnet", True), True))
            if self._connection.get("market", "spot") == "futures":
                balances = client.futures_account_balance()
                positions = [item for item in client.futures_position_information() if float(item.get("positionAmt", 0))]
                open_orders = client.futures_get_open_orders()
            else:
                account = client.get_account()
                balances = account.get("balances", [])
                positions = []
                open_orders = client.get_open_orders()
            return self._empty({"balances": balances, "positions": positions, "open_orders": open_orders})
        except Exception as exc:
            return self._empty(request, str(exc))

    def stream(self, request):
        if (request or {}).get("snapshots") is not None:
            for snapshot in request["snapshots"]:
                yield self.run(snapshot)
            return
        poll_sec = max(1, int(self._connection.get("poll_sec", 10)))
        while True:
            yield self.run(request or {})
            time.sleep(poll_sec)
