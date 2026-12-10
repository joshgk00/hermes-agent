"""Mobile model labels distinguish choices before the row truncates."""
from acp_adapter.model_catalog import _ModelCatalog


def test_subscription_models_are_distinguishable_in_first_24_characters():
    cat = _ModelCatalog(lambda p: p, "gpt-6.1-terra", "openai-codex", "")
    ids = ["gpt-6.1-terra", "gpt-6.2-astra", "gpt-6.2-sol"]
    cat.add_inventory_rows([{"slug": "openai-codex", "name": "ChatGPT or Codex Subscription",
                             "models": ids}], lambda p: p)
    assert len({row.name[:24] for row in cat.models}) == len(ids)
    assert [row.model_id for row in cat.models] == [f"openai-codex:{model}" for model in ids]
    assert cat.models[0].name == "gpt-6.1-terra · ChatGPT/Codex"
    assert cat.models[0].description == "Provider: ChatGPT or Codex Subscription • current"


def test_same_model_at_two_endpoints_keeps_distinct_routes_and_labels():
    cat = _ModelCatalog(lambda p: p, "same-model", "custom:one", "")
    cat.add_named_catalogs([("custom:one", "Personal Endpoint", [("same-model", "first")]),
                            ("custom:two", "Work Endpoint", [("same-model", "second")])], "custom:one")
    assert {row.model_id for row in cat.models} == {"custom:one:same-model", "custom:two:same-model"}
    assert {row.name for row in cat.models} == {"same-model · Personal Endpoint", "same-model · Work Endpoint"}
    assert "first" in cat.models[0].description and "current" in cat.models[0].description
