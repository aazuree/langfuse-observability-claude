"""Opus 5.6 and Sonnet 5.6 pricing (default models since CC 2.1.354).

Until 2026-12-25 both were unrecognised and billed at $0 plus a [WARN].
Rates: platform.claude.com/docs/en/about-claude/pricing (verified 2026-12-25).
"""
import importlib.util
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location(
    "langfuse_hook", Path(__file__).resolve().parent.parent / "langfuse-hook.py"
)
hook = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(hook)

M = 1_000_000


def _usage(inp=0, out=0, cache_read=0, cache_creation=0):
    return {
        "input": inp, "output": out, "total": inp + out,
        "cache_read": cache_read, "cache_creation": cache_creation,
    }


# model, (input, output, cache read, cache write 5m, cache write 1h)
RATES = [
    ("claude-opus-5-6", (4.0, 20.0, 0.20, 5.0, 8.0)),
    ("claude-sonnet-5-6", (2.0, 10.0, 0.10, 2.5, 4.0)),
]


@pytest.mark.parametrize("model,rates", RATES)
def test_rates(model, rates, monkeypatch):
    logs = []
    monkeypatch.setattr(hook, "log", logs.append)
    p_in, p_out, p_cr, p_5m, p_1h = rates
    total, _i, out, d = hook.calculate_turn_cost(
        _usage(inp=M, out=M, cache_read=M, cache_creation=2 * M),
        model, cache_5m=M, cache_1h=M,
    )
    assert d["input"] == pytest.approx(p_in)
    assert out == pytest.approx(p_out)
    assert d["cache_read_input_tokens"] == pytest.approx(p_cr)
    assert d["cache_creation_input_tokens"] == pytest.approx(p_5m + p_1h)
    assert total == pytest.approx(sum(rates))
    assert logs == []


@pytest.mark.parametrize("model,rates", RATES)
def test_us_geo_is_1_1x(model, rates):
    total, *_ = hook.calculate_turn_cost(_usage(inp=M), model, inference_geo="us")
    assert total == pytest.approx(rates[0] * 1.1)


def test_opus_5_6_fast_mode_is_2x():
    _t, inp, out, _d = hook.calculate_turn_cost(
        _usage(inp=M, out=M), "claude-opus-5-6", speed="fast")
    assert inp == pytest.approx(8.0)
    assert out == pytest.approx(40.0)


def test_sonnet_5_6_has_no_fast_mode():
    total, *_ = hook.calculate_turn_cost(_usage(inp=M), "claude-sonnet-5-6", speed="fast")
    assert total == pytest.approx(2.0)


@pytest.mark.parametrize("model,base", [
    ("claude-opus-5.6", 4.0),
    ("anthropic.claude-opus-5-6", 4.0),
    ("claude-opus-5-6-20261220", 4.0),
    ("claude-sonnet-5.6", 2.0),
    ("us.anthropic.claude-sonnet-5-6", 2.0),
])
def test_other_spellings(model, base):
    total, *_ = hook.calculate_turn_cost(_usage(inp=M), model)
    assert total == pytest.approx(base)


@pytest.mark.parametrize("model", ["claude-opus-5-7", "claude-sonnet-5-7"])
def test_next_minor_still_warns(model, monkeypatch):
    logs = []
    monkeypatch.setattr(hook, "log", logs.append)
    total, *_ = hook.calculate_turn_cost(_usage(inp=M), model)
    assert total == 0.0
    assert any("[WARN]" in m and model in m for m in logs)
