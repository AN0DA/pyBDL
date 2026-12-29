"""Reusable enrichment decorator for access layer DataFrames."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from functools import wraps
from typing import Any

import pandas as pd

from pybdl.access.base import UNIT_CODE_COLUMNS, BaseAccess

EnrichmentLoader = Callable[[BaseAccess], Any]
AsyncEnrichmentLoader = Callable[[BaseAccess], Awaitable[Any]]


@dataclass(frozen=True)
class EnrichmentSpec:
    """Configuration for a single enrichment dimension."""

    flag: str
    id_column: str
    cache_key: str
    sync_loader: EnrichmentLoader
    async_loader: AsyncEnrichmentLoader
    rename_map: dict[str, str] = field(default_factory=dict)
    lookup_id_column: str = "id"


def _normalize_lookup_dataframe(
    access: BaseAccess, data: Any, *, string_columns: frozenset[str] = frozenset()
) -> pd.DataFrame:
    """Apply the same column and type rules to both sides of a join."""
    return access._to_dataframe(data, function_name="", string_columns=string_columns)


def _collection_spec(
    endpoint: str,
    id_column: str,
    rename_map: dict[str, str],
    *,
    string_columns: frozenset[str] = frozenset(),
) -> EnrichmentSpec:
    """Load unfiltered reference collections through the existing client's HTTP pool and limiter."""

    def load(access: BaseAccess) -> pd.DataFrame:
        client = access.api_client
        page_size = access._get_default_page_size()
        list_items = getattr(client, f"list_{endpoint}", None)
        if list_items is not None:
            data = list_items(page_size=page_size, max_pages=None)
        else:
            data = client._fetch_collection_endpoint(endpoint, page_size=page_size)
        return _normalize_lookup_dataframe(access, data, string_columns=string_columns)

    async def aload(access: BaseAccess) -> pd.DataFrame:
        client = access.api_client
        page_size = access._get_default_page_size()
        list_items = getattr(client, f"alist_{endpoint}", None)
        if list_items is not None:
            data = await list_items(page_size=page_size, max_pages=None)
        else:
            data = await client._afetch_collection_endpoint(endpoint, page_size=page_size)
        return _normalize_lookup_dataframe(access, data, string_columns=string_columns)

    return EnrichmentSpec(
        flag=f"enrich_{endpoint}",
        id_column=id_column,
        cache_key=endpoint,
        sync_loader=load,
        async_loader=aload,
        rename_map=rename_map,
    )


LEVELS_SPEC = _collection_spec("levels", "level", {"name": "level_name"})
MEASURES_SPEC = _collection_spec("measures", "measure_unit_id", {"description": "measure_unit_description"})
ATTRIBUTES_SPEC = _collection_spec(
    "attributes",
    "attr_id",
    {"name": "attr_name", "symbol": "attr_symbol", "description": "attr_description"},
)
UNITS_SPEC = _collection_spec(
    "units",
    "unit_id",
    {
        "name": "unit_name_enriched",
        "level": "unit_level",
        "parent_id": "unit_parent_id",
        "kind": "unit_kind",
        "has_description": "unit_has_description",
    },
    string_columns=UNIT_CODE_COLUMNS,
)
AGGREGATES_SPEC = _collection_spec(
    "aggregates",
    "aggregate_id",
    {"name": "aggregate_name", "description": "aggregate_description", "level": "aggregate_level"},
)
SUBJECTS_SPEC = _collection_spec("subjects", "subject_id", {"name": "subject_name"})


def _needs_enrichment(df: pd.DataFrame, spec: EnrichmentSpec) -> bool:
    return not df.empty and spec.id_column in df and any(name not in df for name in spec.rename_map.values())


def _merge_enrichment(df: pd.DataFrame, lookup: pd.DataFrame, spec: EnrichmentSpec) -> pd.DataFrame:
    if lookup.empty or not _needs_enrichment(df, spec):
        return df

    columns = [col for col in lookup.columns if col in spec.rename_map and spec.rename_map[col] not in df.columns]
    if not columns:
        return df

    # Keep the lookup key out of the result. The main frame may have its own unrelated "id".
    right = lookup[[spec.lookup_id_column, *columns]].set_index(spec.lookup_id_column).rename(columns=spec.rename_map)
    keys = df[spec.id_column]
    if right.index.is_unique and right.index.dtype == keys.dtype:
        # A unique reference table has exactly one output row per input row.
        matched = right.reindex(keys)
        matched.index = df.index
        return pd.concat([df, matched], axis=1)
    return df.join(right, on=spec.id_column, how="left").reset_index(drop=True)


def _split_result(result: Any) -> tuple[pd.DataFrame, Any]:
    if isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], pd.DataFrame):
        return result[0], result[1]
    return result, None


def _recombine_result(df: pd.DataFrame, metadata: Any) -> Any:
    return (df, metadata) if metadata is not None else df


def _get_lookup(access: BaseAccess, spec: EnrichmentSpec) -> pd.DataFrame:
    cache = access._enrichment_cache
    with access._lookup_locks[spec.cache_key]:
        if spec.cache_key not in cache:
            cache[spec.cache_key] = spec.sync_loader(access)
        return cache[spec.cache_key]


async def _get_lookup_async(access: BaseAccess, spec: EnrichmentSpec) -> pd.DataFrame:
    cache = access._enrichment_cache
    async with access._async_lookup_locks[spec.cache_key]:
        if spec.cache_key not in cache:
            cache[spec.cache_key] = await spec.async_loader(access)
        return cache[spec.cache_key]


def _normalize_requested_enrichments(value: Any) -> set[str]:
    if value is None:
        return set()
    if isinstance(value, str):
        return {value}
    if isinstance(value, (list, tuple, set, frozenset)):
        normalized = {str(item) for item in value}
        return normalized
    raise TypeError("enrich must be a string or a collection of strings")


def select_enrichments(specs: tuple[EnrichmentSpec, ...], enrich: Any) -> tuple[EnrichmentSpec, ...]:
    """Resolve the requested lookup tables once per call or stream."""
    requested = _normalize_requested_enrichments(enrich)
    return tuple(spec for spec in specs if spec.flag in requested or spec.flag.removeprefix("enrich_") in requested)


def enrich_frame(access: BaseAccess, df: pd.DataFrame, specs: tuple[EnrichmentSpec, ...]) -> pd.DataFrame:
    for spec in specs:
        if _needs_enrichment(df, spec):
            df = _merge_enrichment(df, _get_lookup(access, spec), spec)
    return df


async def aenrich_frame(access: BaseAccess, df: pd.DataFrame, specs: tuple[EnrichmentSpec, ...]) -> pd.DataFrame:
    for spec in specs:
        if _needs_enrichment(df, spec):
            df = _merge_enrichment(df, await _get_lookup_async(access, spec), spec)
    return df


def with_enrichment(*specs: EnrichmentSpec) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """
    Decorator to enrich DataFrame results with reference metadata.

    Adds an `enrich` keyword-only parameter to the wrapped function,
    fetches lookup tables once per access instance, and left-joins enriched columns.
    """

    def _updated_signature(func: Callable[..., Any]) -> inspect.Signature:
        sig = inspect.signature(func)
        params = list(sig.parameters.values())
        existing = set(sig.parameters.keys())
        if "enrich" in existing:
            return sig
        insert_at = next(
            (index for index, param in enumerate(params) if param.kind is inspect.Parameter.VAR_KEYWORD),
            len(params),
        )
        params.insert(
            insert_at,
            inspect.Parameter(
                "enrich",
                kind=inspect.Parameter.KEYWORD_ONLY,
                default=None,
                annotation=list[str] | str | None,
            ),
        )
        return inspect.Signature(parameters=params, return_annotation=sig.return_annotation)

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        if inspect.iscoroutinefunction(func):

            @wraps(func)
            async def async_wrapper(self: BaseAccess, *args: Any, **kwargs: Any) -> Any:
                selected = select_enrichments(specs, kwargs.pop("enrich", None))
                result = await func(self, *args, **kwargs)
                df, metadata = _split_result(result)
                return _recombine_result(await aenrich_frame(self, df, selected), metadata)

            async_wrapper.__signature__ = _updated_signature(func)  # type: ignore[attr-defined]
            return async_wrapper

        @wraps(func)
        def wrapper(self: BaseAccess, *args: Any, **kwargs: Any) -> Any:
            selected = select_enrichments(specs, kwargs.pop("enrich", None))
            result = func(self, *args, **kwargs)
            df, metadata = _split_result(result)
            return _recombine_result(enrich_frame(self, df, selected), metadata)

        wrapper.__signature__ = _updated_signature(func)  # type: ignore[attr-defined]
        return wrapper

    return decorator
