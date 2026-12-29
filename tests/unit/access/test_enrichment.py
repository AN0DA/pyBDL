"""Unit tests for enrichment decorator and helpers."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from pybdl.access.base import BaseAccess
from pybdl.access.enrichment import (
    EnrichmentSpec,
    _merge_enrichment,
    _normalize_lookup_dataframe,
    _normalize_requested_enrichments,
    with_enrichment,
)


class DummyAccess(BaseAccess):
    """Concrete access for enrichment tests."""

    pass


def _base_df() -> pd.DataFrame:
    return pd.DataFrame([{"id": 1, "value": 10}])


@pytest.mark.unit
def test_enrichment_merges_and_renames() -> None:
    """Ensure enrichment merges lookup data and applies rename map."""
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame([{"id": 1, "name": "one"}]),
        async_loader=AsyncMock(return_value=pd.DataFrame([{"id": 1, "name": "one"}])),
        rename_map={"name": "dummy_name"},
    )

    @with_enrichment(spec)
    def fetch(self: BaseAccess) -> pd.DataFrame:
        return _base_df()

    access = DummyAccess(MagicMock())
    df = fetch(access, enrich="dummy")

    assert "dummy_name" in df.columns
    assert df.loc[0, "dummy_name"] == "one"


@pytest.mark.unit
def test_enrichment_preserves_metadata_tuple() -> None:
    """Tuple results keep metadata untouched."""
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame([{"id": 1, "name": "one"}]),
        async_loader=AsyncMock(return_value=pd.DataFrame([{"id": 1, "name": "one"}])),
        rename_map={"name": "dummy_name"},
    )

    @with_enrichment(spec)
    def fetch(self: BaseAccess) -> tuple[pd.DataFrame, dict[str, Any]]:
        return _base_df(), {"meta": 123}

    access = DummyAccess(MagicMock())
    df, meta = fetch(access, enrich="dummy")

    assert "dummy_name" in df.columns
    assert meta == {"meta": 123}


@pytest.mark.unit
def test_enrichment_uses_cache_once() -> None:
    """Loader is called once per access instance due to caching."""
    loader = MagicMock(return_value=pd.DataFrame([{"id": 1, "name": "cached"}]))
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: loader(self),
        async_loader=AsyncMock(return_value=pd.DataFrame([{"id": 1, "name": "cached"}])),
        rename_map={"name": "dummy_name"},
    )

    @with_enrichment(spec)
    def fetch(self: BaseAccess) -> pd.DataFrame:
        return _base_df()

    access = DummyAccess(MagicMock())
    fetch(access, enrich="dummy")
    fetch(access, enrich="dummy")

    loader.assert_called_once()


@pytest.mark.unit
def test_signature_injected_enrich_parameter() -> None:
    """Decorator injects keyword-only enrich parameter into signature."""
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame(),
        async_loader=AsyncMock(return_value=pd.DataFrame()),
    )

    @with_enrichment(spec)
    def fetch(self: BaseAccess, some_arg: int) -> pd.DataFrame:
        return _base_df()

    sig = inspect.signature(fetch)
    assert "enrich" in sig.parameters
    param = sig.parameters["enrich"]
    assert param.default is None
    assert param.kind == inspect.Parameter.KEYWORD_ONLY
    assert "enrich_dummy" not in sig.parameters


@pytest.mark.unit
@pytest.mark.asyncio
async def test_async_enrichment_path() -> None:
    """Async wrapper awaits async loader and merges data."""
    async_loader = AsyncMock(return_value=pd.DataFrame([{"id": 1, "name": "async"}]))
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame([{"id": 1, "name": "sync"}]),
        async_loader=lambda self: async_loader(self),
        rename_map={"name": "dummy_name"},
    )

    @with_enrichment(spec)
    async def afetch(self: BaseAccess) -> pd.DataFrame:
        return _base_df()

    access = DummyAccess(MagicMock())
    df = await afetch(access, enrich="dummy")

    async_loader.assert_awaited_once()
    assert "dummy_name" in df.columns
    assert df.loc[0, "dummy_name"] == "async"


@pytest.mark.unit
def test_merge_enrichment_skips_when_main_empty() -> None:
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame(),
        async_loader=AsyncMock(return_value=pd.DataFrame()),
        rename_map={"name": "dummy_name"},
    )
    empty = pd.DataFrame(columns=["id"])
    lookup = pd.DataFrame([{"id": 1, "name": "x"}])
    out = _merge_enrichment(empty, lookup, spec)
    assert out.empty


@pytest.mark.unit
def test_merge_enrichment_skips_when_lookup_empty() -> None:
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame(),
        async_loader=AsyncMock(return_value=pd.DataFrame()),
        rename_map={"name": "dummy_name"},
    )
    df = pd.DataFrame([{"id": 1}])
    out = _merge_enrichment(df, pd.DataFrame(), spec)
    pd.testing.assert_frame_equal(out, df)


@pytest.mark.unit
def test_merge_enrichment_skips_when_id_column_missing() -> None:
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame(),
        async_loader=AsyncMock(return_value=pd.DataFrame()),
        rename_map={"name": "dummy_name"},
    )
    df = pd.DataFrame([{"other": 1}])
    lookup = pd.DataFrame([{"id": 1, "name": "x"}])
    out = _merge_enrichment(df, lookup, spec)
    pd.testing.assert_frame_equal(out, df)


@pytest.mark.unit
def test_normalize_lookup_dataframe_from_dict() -> None:
    access = DummyAccess(MagicMock())
    df = _normalize_lookup_dataframe(access, {"someId": 1, "displayName": "A"})
    assert list(df.columns) == ["some_id", "display_name"]
    assert df.loc[0, "some_id"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "enrich_arg",
    [
        ["dummy"],
        ("dummy",),
        {"dummy"},
        frozenset({"dummy"}),
    ],
)
def test_enrich_collection_enables_flag(enrich_arg: Any) -> None:
    """Using enrich= with list/tuple/set/frozenset enables the matching spec."""
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame([{"id": 1, "name": "one"}]),
        async_loader=AsyncMock(return_value=pd.DataFrame([{"id": 1, "name": "one"}])),
        rename_map={"name": "dummy_name"},
    )

    @with_enrichment(spec)
    def fetch(self: BaseAccess) -> pd.DataFrame:
        return _base_df()

    access = DummyAccess(MagicMock())
    df = fetch(access, enrich=enrich_arg)
    assert "dummy_name" in df.columns


@pytest.mark.unit
def test_enrich_invalid_type_raises() -> None:
    with pytest.raises(TypeError, match="enrich must be a string or a collection"):
        _normalize_requested_enrichments(123)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_async_lookup_cache_hit_second_call() -> None:
    """Second async call reuses cached lookup; async_loader awaited once."""
    async_loader = AsyncMock(return_value=pd.DataFrame([{"id": 1, "name": "cached"}]))
    spec = EnrichmentSpec(
        flag="enrich_dummy",
        id_column="id",
        cache_key="dummy",
        sync_loader=lambda self: pd.DataFrame(),
        async_loader=lambda self: async_loader(self),
        rename_map={"name": "dummy_name"},
    )

    @with_enrichment(spec)
    async def afetch(self: BaseAccess) -> pd.DataFrame:
        return _base_df()

    access = DummyAccess(MagicMock())
    await afetch(access, enrich="dummy")
    await afetch(access, enrich="dummy")
    assert async_loader.await_count == 1


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("rows", [[], [{"value": 1}], [{"id": 1, "label": "existing"}]])
async def test_skip_lookup_when_join_cannot_add_columns(rows: list[dict[str, Any]]) -> None:
    sync_loader, async_loader = MagicMock(), AsyncMock()
    spec = EnrichmentSpec("enrich_test", "id", "test", sync_loader, async_loader, {"name": "label"})
    original = pd.DataFrame(rows)

    @with_enrichment(spec)
    def fetch(self: BaseAccess) -> pd.DataFrame:
        return original

    @with_enrichment(spec)
    async def afetch(self: BaseAccess) -> pd.DataFrame:
        return original

    access = DummyAccess(MagicMock())
    assert fetch(access, enrich="test") is original
    assert await afetch(access, enrich="test") is original
    sync_loader.assert_not_called()
    async_loader.assert_not_awaited()


@pytest.mark.unit
def test_merge_keeps_original_id_and_only_adds_missing_columns() -> None:
    spec = EnrichmentSpec(
        "enrich_test", "level", "test", MagicMock(), AsyncMock(), {"name": "label", "description": "detail"}
    )
    source = pd.DataFrame({"id": [99, 100], "level": [2, 3], "label": ["existing", "other"]})
    lookup = pd.DataFrame({"id": [2], "name": ["replacement"], "description": ["region"], "unused": [1]})
    before = lookup.copy()
    result = _merge_enrichment(source, lookup, spec)
    assert list(result) == ["id", "level", "label", "detail"]
    pd.testing.assert_frame_equal(result[source.columns], source)
    assert result["detail"][0] == "region"
    assert pd.isna(result["detail"][1])
    pd.testing.assert_frame_equal(lookup, before)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_concurrent_async_lookups_share_a_single_load_and_retry_after_error() -> None:
    attempts = 0

    async def load(access: BaseAccess) -> pd.DataFrame:
        nonlocal attempts
        attempts += 1
        await asyncio.sleep(0)
        if attempts == 1:
            raise ValueError("lookup failed")
        return pd.DataFrame([{"id": 1, "name": "one"}])

    spec = EnrichmentSpec("enrich_test", "id", "test", MagicMock(), load, {"name": "label"})

    @with_enrichment(spec)
    async def fetch(self: BaseAccess) -> pd.DataFrame:
        return _base_df()

    access = DummyAccess(MagicMock())
    with pytest.raises(ValueError, match="lookup failed"):
        await fetch(access, enrich="test")
    frames = await asyncio.gather(*(fetch(access, enrich="test") for _ in range(5)))
    assert attempts == 2
    assert all(frame["label"].tolist() == ["one"] for frame in frames)


@pytest.mark.unit
@pytest.mark.parametrize("lookup_ids", [[2, 1], [1, 1], [1.0, 2.0]])
def test_lookup_matches_left_join_for_repeated_and_unknown_keys(lookup_ids: list[float]) -> None:
    spec = EnrichmentSpec("enrich_test", "level", "test", MagicMock(), AsyncMock(), {"name": "label"})
    source = pd.DataFrame({"id": [99, 100, 101, 102], "level": [1, 2, 1, 3]})
    lookup = pd.DataFrame({"id": lookup_ids, "name": ["a", "b"]})
    expected = source.merge(lookup.rename(columns={"id": "level", "name": "label"}), on="level", how="left")
    result = _merge_enrichment(source, lookup, spec)
    pd.testing.assert_frame_equal(result, expected)
