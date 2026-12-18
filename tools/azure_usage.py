"""Consumo medido de la suscripción con la API de consultas de Cost Management (docs/costos.md).

La suscripción de Azure for Students está en una cuenta Microsoft Customer Agreement. La API de
consultas (Microsoft.CostManagement/query) acepta un periodo propio (`timeframe` Custom) y agrupa
por día UTC y medidor: cantidad (p. ej. DBU-hora de Databricks) y costo antes del crédito.

Antes se usaba la API de uso (Microsoft.Consumption/usageDetails). Su `$filter` no admite
properties/usageStart ni usageEnd (learn.microsoft.com), y el 2026-12-02, con un periodo de
noviembre, devolvió solo diciembre. Microsoft además recomienda no depender de ella.

    .venv\\Scripts\\python tools\\azure_usage.py --subscription <id> --from 2026-11-01 \\
        --to 2026-11-30

`--from` y `--to` son días UTC y los dos se incluyen. Usa la sesión de `az login`
(AzureCliCredential) y solo lee.
"""
from __future__ import annotations

import argparse
import json
import urllib.request
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from datetime import date

MANAGEMENT = "https://management.azure.com"
QUERY_API = "2023-11-01"

GetJson = Callable[[str], dict]
PostJson = Callable[[str, dict], dict]


def query_url(subscription: str) -> str:
    return (f"{MANAGEMENT}/subscriptions/{subscription}/providers/Microsoft.CostManagement/"
            f"query?api-version={QUERY_API}")


def query_body(start: date, end: date) -> dict:
    """Costo real y cantidad por día UTC y medidor, de `start` a `end`, los dos incluidos."""
    return {
        "type": "ActualCost",
        "timeframe": "Custom",
        "timePeriod": {"from": f"{start.isoformat()}T00:00:00Z",
                       "to": f"{end.isoformat()}T23:59:59Z"},
        "dataset": {
            "granularity": "Daily",
            "aggregation": {
                "totalCost": {"name": "Cost", "function": "Sum"},
                "totalQuantity": {"name": "UsageQuantity", "function": "Sum"},
            },
            "grouping": [{"type": "Dimension", "name": "Meter"}],
        },
    }


def query_rows(url: str, body: dict, post_json: PostJson) -> Iterator[dict]:
    """Las filas de todas las páginas, cada una por nombre de columna; sigue `nextLink`."""
    while url:
        page = post_json(url, body)
        props = page.get("properties", page)
        names = [c["name"] for c in props.get("columns", [])]
        for row in props.get("rows", []):
            yield dict(zip(names, row, strict=False))
        url = props.get("nextLink") or page.get("nextLink")


def _day(value: object) -> str:
    """`UsageDate` llega como entero AAAAMMDD (20261104)."""
    s = str(value)
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}" if s.isdigit() and len(s) == 8 else s[:10]


def summarize(rows: Iterable[dict]) -> list[dict]:
    """Suma por (día, medidor, moneda), ordenado por día y medidor."""
    totals: dict[tuple[str, str, str], list[float]] = defaultdict(lambda: [0.0, 0.0])
    for r in rows:
        cost = r.get("Cost", r.get("PreTaxCost"))
        t = totals[(_day(r.get("UsageDate", "")), str(r.get("Meter") or "?"),
                    str(r.get("Currency") or "?"))]
        t[0] += float(r.get("UsageQuantity") or 0)
        t[1] += float(cost or 0)
    return [{"date": d, "meter": m, "currency": c, "quantity": round(q, 6), "cost": round(x, 6)}
            for (d, m, c), (q, x) in sorted(totals.items())]


BILLING_API = "2024-04-01"
CONSUMPTION_API = "2023-05-01"


def credit_summary(get_json: GetJson) -> list[dict]:
    """Saldo y lotes de crédito de cada perfil de facturación.

    La suscripción de Azure for Students está en una cuenta Microsoft Customer Agreement
    individual: el crédito vive en el perfil de facturación (lots), no en el portal de
    Azure Sponsorships. Los cargos se descuentan al procesar el periodo, no al momento.
    """
    out = []
    accounts = get_json(f"{MANAGEMENT}/providers/Microsoft.Billing/billingAccounts"
                        f"?api-version={BILLING_API}")
    for account in accounts.get("value", []):
        base = f"{MANAGEMENT}/providers/Microsoft.Billing/billingAccounts/{account['name']}"
        profiles = get_json(f"{base}/billingProfiles?api-version={BILLING_API}")
        for profile in profiles.get("value", []):
            consumption = (f"{base}/billingProfiles/{profile['name']}"
                           "/providers/Microsoft.Consumption")
            summary = get_json(f"{consumption}/credits/balanceSummary"
                               f"?api-version={CONSUMPTION_API}").get("properties", {})
            balance = summary.get("balanceSummary", {})
            lots = [lot.get("properties", {}) for lot in
                    get_json(f"{consumption}/lots?api-version={CONSUMPTION_API}").get("value", [])]
            out.append({
                "profile": profile.get("properties", {}).get("displayName") or profile["name"],
                "currency": summary.get("creditCurrency"),
                "current_balance": balance.get("currentBalance", {}).get("value"),
                "estimated_balance": balance.get("estimatedBalance", {}).get("value"),
                "lots": [{"source": p.get("source"), "start": str(p.get("startDate", ""))[:10],
                          "expires": str(p.get("expirationDate", ""))[:10],
                          "original": p.get("originalAmount", {}).get("value"),
                          "balance": p.get("closedBalance", {}).get("value")} for p in lots],
            })
    return out


def _az_session() -> tuple[GetJson, PostJson]:
    from azure.identity import AzureCliCredential

    token = AzureCliCredential().get_token(f"{MANAGEMENT}/.default").token
    headers = {"Authorization": f"Bearer {token}"}

    def get_json(url: str) -> dict:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.load(resp)

    def post_json(url: str, body: dict) -> dict:
        req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"), method="POST",
                                     headers={**headers, "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.load(resp)

    return get_json, post_json


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Consumo medido por día UTC y medidor (API de consultas de Cost Management).")
    parser.add_argument("--subscription",
                        help="id de la suscripción (output subscription_id del stack azure)")
    parser.add_argument("--from", dest="start", type=date.fromisoformat,
                        help="primer día UTC, incluido")
    parser.add_argument("--to", dest="end", type=date.fromisoformat,
                        help="último día UTC, incluido")
    parser.add_argument("--credit", action="store_true",
                        help="saldo y vencimiento del crédito, en vez del consumo")
    parser.add_argument("--json", action="store_true", help="salida en JSON")
    args = parser.parse_args(argv)
    if args.credit:
        get_json, _ = _az_session()
        credits = credit_summary(get_json)
        if args.json:
            print(json.dumps(credits, indent=2, ensure_ascii=False))
            return 0
        for c in credits:
            print(f"{c['profile']}: saldo {c['current_balance']} {c['currency']} "
                  f"(estimado {c['estimated_balance']})")
            for lot in c["lots"]:
                print(f"  {lot['source']}: {lot['balance']} de {lot['original']}, "
                      f"del {lot['start']} al {lot['expires']}")
        return 0
    if not (args.subscription and args.start and args.end):
        parser.error("el consumo pide --subscription, --from y --to")
    if args.end < args.start:
        parser.error("--to no puede ser anterior a --from")
    _, post_json = _az_session()
    rows = summarize(query_rows(query_url(args.subscription),
                                query_body(args.start, args.end), post_json))
    if args.json:
        print(json.dumps(rows, indent=2, ensure_ascii=False))
        return 0
    for r in rows:
        print(f"{r['date']}  {r['quantity']:>14,.4f}  {r['cost']:>10,.4f} {r['currency']}  "
              f"{r['meter']}")
    by_currency: dict[str, float] = defaultdict(float)
    for r in rows:
        by_currency[r["currency"]] += r["cost"]
    print("total:", ", ".join(f"{v:,.4f} {k}" for k, v in sorted(by_currency.items())) or "0")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
