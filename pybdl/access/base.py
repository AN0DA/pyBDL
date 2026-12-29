"""Base access class for converting API responses to DataFrames."""

import asyncio
import re
import sys
from collections import defaultdict
from threading import Lock
from typing import Any

import pandas as pd

# Unit and locality identifiers are codes, including significant leading zeros.
UNIT_CODE_COLUMNS = frozenset({"id", "parent_id"})
_BOOLEAN_VALUES = {"true": True, "false": False, "True": True, "False": False}


class BaseAccess:
    """
    Base class for access layer implementations.

    Supports per-function column renaming through the `_column_renames` class attribute.
    Child classes can define column rename mappings that apply to both sync and async methods.

    Example::

        class MyAccess(BaseAccess):
            _column_renames = {
                "list_items": {
                    "id": "item_id",
                    "name": "item_name",
                },
                "get_item": {
                    "id": "item_id",
                },
            }
    """

    # Column rename configuration: maps function_name -> {old_column: new_column}
    # Both sync and async methods use the same mapping (async methods are normalized by removing 'a' prefix)
    _column_renames: dict[str, dict[str, str]] = {}
    _string_columns: frozenset[str] = frozenset()

    def __init__(self, api_client: Any):
        """
        Initialize base access class.

        Args:
            api_client: API client instance (e.g., LevelsAPI, AttributesAPI).
        """
        self.api_client = api_client
        # Cache for enrichment lookups (e.g., levels, measures) to avoid refetching
        self._enrichment_cache: dict[str, pd.DataFrame] = {}
        self._lookup_locks: defaultdict[str, Lock] = defaultdict(Lock)
        self._async_lookup_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    def _get_default_page_size(self) -> int:
        """
        Get default page size from config.

        Returns:
            Default page size from config, or 100 if not available.
        """
        if hasattr(self.api_client, "config") and hasattr(self.api_client.config, "page_size"):
            return self.api_client.config.page_size
        return 100

    def _resolve_api_params(
        self,
        explicit_params: dict[str, Any],
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Resolve API parameters, giving precedence to kwargs over explicit parameters.

        For any parameter present in both explicit_params and kwargs, kwargs takes precedence.
        This prevents duplicate parameter errors when calling API client methods.

        Args:
            explicit_params: Dictionary of explicitly passed parameters.
            kwargs: Keyword arguments dict (will be modified to remove resolved params).

        Returns:
            Dictionary of resolved parameters (kwargs values override explicit values).

        Example:
            explicit = {"max_pages": None, "page_size": 100}
            kwargs = {"max_pages": 1, "extra": "value"}
            resolved = self._resolve_api_params(explicit, kwargs)
            # Returns: {"max_pages": 1, "page_size": 100}
            # kwargs now: {"extra": "value"}  (max_pages removed)
        """
        resolved = explicit_params.copy()

        # For each key in kwargs that matches an explicit parameter, use kwargs value
        for key in list(kwargs.keys()):
            if key in resolved:
                # kwargs takes precedence - use its value and remove from kwargs
                resolved[key] = kwargs.pop(key)

        return resolved

    def _to_dataframe(
        self,
        data: list[dict[str, Any]] | dict[str, Any] | pd.DataFrame,
        *,
        function_name: str | None = None,
        string_columns: frozenset[str] | None = None,
    ) -> pd.DataFrame:
        """
        Convert API response to DataFrame with proper column names and data types.

        Applies per-method column renames defined in `_column_renames`. Both sync and
        async methods are supported (async names are normalized by removing 'a' prefix).

        Args:
            data: Records, a single dictionary, or an existing DataFrame.
            function_name: Optional explicit function name for column rename lookup.
            string_columns: Override the columns that must retain their text representation.

        Returns:
            DataFrame with normalized column names and proper data types.
        """
        # Handle single dict by converting to list
        if isinstance(data, dict):
            data = [data]

        df = pd.DataFrame(data)
        if df.empty:
            return df

        # Normalize column names (camelCase to snake_case)
        df.columns = [self._camel_to_snake(col) for col in df.columns]

        df = self._infer_dtypes(df, string_columns=self._string_columns if string_columns is None else string_columns)

        if self._column_renames and function_name is None:
            function_name = self._get_calling_function_name()
        if function_name:
            df = self._apply_column_renames(df, function_name)

        return df

    def _get_calling_function_name(self) -> str | None:
        """
        Get the name of the function that called `_to_dataframe`.

        Inspects the call stack to find the calling function, skipping internal
        methods like `_to_dataframe` itself. The function name is automatically
        detected from the call stack.

        Returns:
            Function name if found, None otherwise.
        """
        try:
            func_name = sys._getframe(2).f_code.co_name
        except ValueError:
            return None
        if func_name != "<module>" and not func_name.startswith("__"):
            return func_name
        return None

    @staticmethod
    def _normalize_function_name(function_name: str) -> str:
        """
        Normalize function name for column rename lookup.

        Removes 'a' prefix from async function names so that sync and async
        methods can share the same column rename configuration.

        Args:
            function_name: Function name (e.g., 'list_aggregates' or 'alist_aggregates').

        Returns:
            Normalized function name (e.g., 'list_aggregates').

        Examples:
            >>> BaseAccess._normalize_function_name('alist_aggregates')
            'list_aggregates'
            >>> BaseAccess._normalize_function_name('list_aggregates')
            'list_aggregates'
        """
        if function_name.startswith("a") and len(function_name) > 1:
            # Check if it's likely an async function (a + verb pattern)
            # Common patterns: alist, aget, asearch, etc.
            return function_name[1:]
        return function_name

    def _apply_column_renames(
        self,
        df: pd.DataFrame,
        function_name: str,
    ) -> pd.DataFrame:
        """
        Apply column renames for a specific function.

        Looks up column rename mappings in `_column_renames` class attribute.
        Both sync and async methods use the same mapping (async names are normalized).

        Args:
            df: DataFrame to rename columns in.
            function_name: Function name (sync or async).

        Returns:
            DataFrame with renamed columns (if mappings exist).
        """
        # Normalize function name (remove 'a' prefix for async methods)
        normalized_name = self._normalize_function_name(function_name)

        # Get column rename mapping for this function
        rename_map = self._column_renames.get(normalized_name, {})

        if not rename_map:
            return df

        return df.rename(columns=rename_map)

    @staticmethod
    def _camel_to_snake(name: str) -> str:
        """
        Convert camelCase to snake_case.

        Args:
            name: Column name in camelCase.

        Returns:
            Column name in snake_case.
        """
        # Insert underscore before uppercase letters (except at the start)
        s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", name)
        # Insert underscore before uppercase letters that follow lowercase
        s2 = re.sub("([a-z0-9])([A-Z])", r"\1_\2", s1)
        return s2.lower()

    @staticmethod
    def _infer_dtypes(df: pd.DataFrame, *, string_columns: frozenset[str] = frozenset()) -> pd.DataFrame:
        """Infer scalar types once per column, leaving identifiers and nested values intact."""
        # Assign whole columns so the input remains untouched even without pandas Copy-on-Write.
        df = df.copy(deep=False)
        for col in df.columns:
            series = df[col]
            if col in string_columns:
                df[col] = series.astype("string")
                continue
            if not (pd.api.types.is_object_dtype(series.dtype) or pd.api.types.is_string_dtype(series.dtype)):
                continue

            try:
                numeric = pd.to_numeric(series, errors="raise")
                # Only integral Python numbers in object columns use nullable Int64.
                # Numeric strings keep pandas' inferred dtype, including floats with missing values.
                if pd.api.types.is_object_dtype(series.dtype):
                    non_na = series.dropna()
                    if not non_na.empty and all(isinstance(x, int | float) and float(x).is_integer() for x in non_na):
                        numeric = numeric.astype("Int64")
            except (ValueError, TypeError):
                non_na = series.dropna()
                if not non_na.empty and non_na.isin(_BOOLEAN_VALUES).all():
                    df[col] = series.map(_BOOLEAN_VALUES)
                elif pd.api.types.is_string_dtype(series.dtype):
                    df[col] = series.astype(object)
            else:
                df[col] = numeric

        return df

    def _normalize_nested_data(
        self,
        data: list[dict[str, Any]],
        nested_key: str = "values",
        parent_keys: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Normalize nested data structures by flattening nested arrays.

        Args:
            data: List of dictionaries, each potentially containing nested arrays.
            nested_key: Key name for the nested array (e.g., 'values').
            parent_keys: Retained for compatibility. All parent fields are included.

        Returns:
            List of flattened dictionaries.
        """
        normalized = []

        for item in data:
            # Extract parent fields
            parent_data = {k: v for k, v in item.items() if k != nested_key}

            # Get nested array
            nested_array = item.get(nested_key, [])

            if not nested_array:
                # If no nested data, include parent row as-is
                normalized.append(parent_data)
            else:
                # Flatten: create one row per nested item
                normalized.extend(parent_data | nested_item for nested_item in nested_array)

        return normalized
