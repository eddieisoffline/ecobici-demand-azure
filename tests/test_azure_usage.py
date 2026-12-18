"""Consumo con la API de consultas de Cost Management (tools/azure_usage.py), sin red."""
import importlib.util
import urllib.parse
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
spec = importlib.util.spec_from_file_location("azure_usage", ROOT / "tools" / "azure_usage.py")
azure_usage = importlib.util.module_from_spec(spec)
spec.loader.exec_module(azure_usage)

DBU = "Premium Automated Serverless Compute DBU"
COLUMNS = [{"name": "Cost", "type": "Number"}, {"name": "UsageQuantity", "type": "Number"},
           {"name": "UsageDate", "type": "Number"}, {"name": "Meter", "type": "String"},
           {"name": "Currency", "type": "String"}]


def test_url_points_to_the_subscription_query():
    parts = urllib.parse.urlsplit(azure_usage.query_url("sub-1"))
    assert parts.path == "/subscriptions/sub-1/providers/Microsoft.CostManagement/query"
    assert urllib.parse.parse_qs(parts.query) == {"api-version": [azure_usage.QUERY_API]}


def test_body_covers_whole_utc_days_by_meter():
    body = azure_usage.query_body(date(2026, 11, 1), date(2026, 11, 30))
    assert body["type"] == "ActualCost"
    assert body["timeframe"] == "Custom"
    assert body["timePeriod"] == {"from": "2026-11-01T00:00:00Z", "to": "2026-11-30T23:59:59Z"}
    dataset = body["dataset"]
    assert dataset["granularity"] == "Daily"
    assert {a["name"] for a in dataset["aggregation"].values()} == {"Cost", "UsageQuantity"}
    assert dataset["grouping"] == [{"type": "Dimension", "name": "Meter"}]


def test_rows_are_read_by_column_name_and_dated():
    reordered = [COLUMNS[3], COLUMNS[2], COLUMNS[0], COLUMNS[1], COLUMNS[4]]
    page = {"properties": {"columns": reordered,
                           "rows": [[DBU, 20261130, 0.795236, 1.691991, "USD"]]}}
    rows = list(azure_usage.query_rows("u1", {}, lambda url, body: page))
    assert azure_usage.summarize(rows) == [{"date": "2026-11-30", "meter": DBU,
                                            "currency": "USD", "quantity": 1.691991,
                                            "cost": 0.795236}]


def test_pages_follow_next_link_with_the_same_body():
    body = azure_usage.query_body(date(2026, 11, 1), date(2026, 11, 30))
    responses = {
        "u1": {"properties": {"columns": COLUMNS, "nextLink": "u2",
                              "rows": [[0.5, 1.0, 20261123, DBU, "USD"]]}},
        "u2": {"properties": {"columns": COLUMNS, "nextLink": None,
                              "rows": [[0.25, 0.5, 20261123, DBU, "USD"]]}},
    }
    seen = []

    def post_json(url, sent):
        seen.append((url, sent))
        return responses[url]

    rows = azure_usage.summarize(azure_usage.query_rows("u1", body, post_json))
    assert [url for url, _ in seen] == ["u1", "u2"]
    assert all(sent is body for _, sent in seen)
    assert rows == [{"date": "2026-11-23", "meter": DBU, "currency": "USD", "quantity": 1.5,
                     "cost": 0.75}]


def test_pretax_cost_and_missing_fields_do_not_break_the_summary():
    rows = azure_usage.summarize([{"PreTaxCost": 0.1, "UsageDate": 20261104},
                                  {"Meter": "m-1"}])
    assert rows == [
        {"date": "", "meter": "m-1", "currency": "?", "quantity": 0.0, "cost": 0.0},
        {"date": "2026-11-04", "meter": "?", "currency": "?", "quantity": 0.0, "cost": 0.1},
    ]


def test_reversed_dates_stop_before_any_call():
    with pytest.raises(SystemExit):
        azure_usage.main(["--subscription", "sub-1", "--from", "2026-11-30",
                          "--to", "2026-11-01"])


def test_credit_summary_reads_the_lots_of_each_billing_profile():
    account = "acct:1_2019-05-31"
    base = f"{azure_usage.MANAGEMENT}/providers/Microsoft.Billing/billingAccounts"
    consumption = f"{base}/{account}/billingProfiles/BP-1/providers/Microsoft.Consumption"
    responses = {
        f"{base}?api-version=2024-04-01": {"value": [{"name": account}]},
        f"{base}/{account}/billingProfiles?api-version=2024-04-01": {
            "value": [{"name": "BP-1", "properties": {"displayName": "Perfil"}}]},
        f"{consumption}/credits/balanceSummary?api-version=2023-05-01": {"properties": {
            "creditCurrency": "USD", "balanceSummary": {
                "currentBalance": {"value": 98.8}, "estimatedBalance": {"value": 97.5}}}},
        f"{consumption}/lots?api-version=2023-05-01": {"value": [{"properties": {
            "source": "Azure for students credit", "startDate": "2026-11-03T08:08:56Z",
            "expirationDate": "2027-11-03T08:08:56Z", "originalAmount": {"value": 100.0},
            "closedBalance": {"value": 98.8}}}]},
    }
    assert azure_usage.credit_summary(responses.__getitem__) == [{
        "profile": "Perfil", "currency": "USD", "current_balance": 98.8,
        "estimated_balance": 97.5,
        "lots": [{"source": "Azure for students credit", "start": "2026-11-03",
                  "expires": "2027-11-03", "original": 100.0, "balance": 98.8}],
    }]
