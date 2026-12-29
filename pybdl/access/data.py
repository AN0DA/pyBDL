"""Access layer for data API endpoints with nested data normalization."""

from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any, Unpack

import pandas as pd

from pybdl.access.base import UNIT_CODE_COLUMNS, BaseAccess
from pybdl.access.enrichment import (
    AGGREGATES_SPEC,
    ATTRIBUTES_SPEC,
    UNITS_SPEC,
    aenrich_frame,
    enrich_frame,
    select_enrichments,
    with_enrichment,
)
from pybdl.api.data import VariableFilters

_DATA_ENRICHMENTS = (UNITS_SPEC, ATTRIBUTES_SPEC, AGGREGATES_SPEC)


class DataAccess(BaseAccess):
    """Access layer for data API, converting responses to DataFrames with nested data normalization."""

    _string_columns = frozenset({"unit_id", "unit_parent_id"})

    @staticmethod
    def _normalize_variable_ids(
        variable_ids: Sequence[str | int] | str | int | None,
    ) -> list[int]:
        if variable_ids is None:
            raise TypeError("'variable_ids' is required.")
        items = [variable_ids] if isinstance(variable_ids, (str, int)) else list(variable_ids)
        return [int(item) for item in items]

    def _normalize_variable_dataframe(self, data: list[dict[str, Any]]) -> pd.DataFrame:
        df = self._to_dataframe(self._normalize_nested_data(data), string_columns=UNIT_CODE_COLUMNS)
        # Move the renamed columns once, preserving the original order of observation fields.
        for source, target in (("id", "unit_id"), ("name", "unit_name"), ("attr_id", "attr_id")):
            if source in df:
                df[target] = df.pop(source)
        if "year" in df:
            df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")
        return df

    def _to_dataframe_result(
        self,
        result: Any,
        *,
        return_metadata: bool,
        normalize_variable_values: bool = False,
        string_columns: frozenset[str] | None = None,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        data, metadata = result if return_metadata else (result, {})
        if normalize_variable_values:
            df = self._normalize_variable_dataframe(data)
        else:
            df = self._to_dataframe(data, string_columns=string_columns)
        return (df, metadata) if return_metadata else df

    def iter_data_by_variable(
        self,
        variable_id: str,
        *,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        enrich: list[str] | str | None = None,
        **filters: Unpack[VariableFilters],
    ) -> Iterator[pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]]:
        """Yield one normalized DataFrame per nonempty page, optionally with its metadata.

        Filters match get_data_by_variable. Dtypes are inferred per page and
        requested enrichment tables are cached across pages.
        """
        specs = select_enrichments(_DATA_ENRICHMENTS, enrich)
        pages = self.api_client.iter_data_by_variable(variable_id, page_size=page_size, max_pages=max_pages, **filters)
        for page in pages:
            df = self._normalize_variable_dataframe(page["results"])
            df = enrich_frame(self, df, specs)
            yield (df, self.api_client._metadata_from_response(page, "results")) if return_metadata else df
            del df, page

    async def aiter_data_by_variable(
        self,
        variable_id: str,
        *,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        enrich: list[str] | str | None = None,
        **filters: Unpack[VariableFilters],
    ) -> AsyncIterator[pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]]:
        """Yield one normalized DataFrame per nonempty page, optionally with its metadata.

        Filters match aget_data_by_variable. Dtypes are inferred per page and
        requested enrichment tables are cached across pages.
        """
        specs = select_enrichments(_DATA_ENRICHMENTS, enrich)
        pages = self.api_client.aiter_data_by_variable(variable_id, page_size=page_size, max_pages=max_pages, **filters)
        async for page in pages:
            df = self._normalize_variable_dataframe(page["results"])
            df = await aenrich_frame(self, df, specs)
            yield (df, self.api_client._metadata_from_response(page, "results")) if return_metadata else df
            del df, page

    @with_enrichment(*_DATA_ENRICHMENTS)
    def get_data_by_variable(
        self,
        variable_id: str,
        years: list[int] | None = None,
        unit_parent_id: str | None = None,
        unit_level: int | None = None,
        aggregate_id: int | None = None,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Retrieve statistical data for a specific variable as a DataFrame.

        The nested 'values' array is normalized into separate rows, with each row containing:
        unit_id, unit_name, year, val, attr_id.

        Args:
            variable_id: Identifier of the variable.
            years: Optional list of years to filter by.
            unit_parent_id: Optional parent administrative unit ID.
            unit_level: Optional administrative unit aggregation level.
            aggregate_id: Optional aggregate ID.
            page_size: Number of results per page (defaults to config.page_size or 100).
            max_pages: Maximum number of pages to fetch (None for all pages).
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with normalized data, or tuple (DataFrame, metadata) if return_metadata is True.
        """
        if page_size is None:
            page_size = self._get_default_page_size()
        explicit_params = {
            "variable_id": variable_id,
            "years": years,
            "unit_parent_id": unit_parent_id,
            "unit_level": unit_level,
            "aggregate_id": aggregate_id,
            "page_size": page_size,
            "max_pages": max_pages,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = self.api_client.get_data_by_variable(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata, normalize_variable_values=True)

    def get_data_by_variable_with_metadata(self, *args: Any, **kwargs: Any) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Retrieve data by variable and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return self.get_data_by_variable(*args, **kwargs)

    @with_enrichment(*_DATA_ENRICHMENTS)
    def get_data_by_unit(
        self,
        unit_id: str,
        variable_ids: Sequence[str | int] | str | int | None = None,
        years: list[int] | None = None,
        aggregate_id: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Retrieve statistical data for a specific administrative unit as a DataFrame.

        Args:
            unit_id: Identifier of the administrative unit.
            variable_ids: Variable ID or sequence of variable IDs.
            years: Optional list of years to filter by.
            aggregate_id: Optional aggregate ID.
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with data, or tuple (DataFrame, metadata) if return_metadata=True.
        """
        variable_id_list = self._normalize_variable_ids(variable_ids)
        explicit_params = {
            "unit_id": unit_id,
            "variable_ids": variable_id_list,
            "years": years,
            "aggregate_id": aggregate_id,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = self.api_client.get_data_by_unit(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata)

    def get_data_by_unit_with_metadata(self, *args: Any, **kwargs: Any) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Retrieve data by unit and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return self.get_data_by_unit(*args, **kwargs)

    @with_enrichment(*_DATA_ENRICHMENTS)
    def get_data_by_variable_locality(
        self,
        variable_id: str,
        unit_parent_id: str,
        years: list[int] | None = None,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Retrieve data for a variable within a specific locality as a DataFrame.

        Args:
            variable_id: Identifier of the variable.
            unit_parent_id: Parent unit ID (required).
            years: Optional list of years to filter by.
            page_size: Number of results per page (defaults to config.page_size or 100).
            max_pages: Maximum number of pages to fetch (None for all pages).
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with data, or tuple (DataFrame, metadata) if return_metadata=True.
        """
        if page_size is None:
            page_size = self._get_default_page_size()
        explicit_params = {
            "variable_id": variable_id,
            "unit_parent_id": unit_parent_id,
            "years": years,
            "page_size": page_size,
            "max_pages": max_pages,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = self.api_client.get_data_by_variable_locality(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata, string_columns=UNIT_CODE_COLUMNS)

    def get_data_by_variable_locality_with_metadata(
        self, *args: Any, **kwargs: Any
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Retrieve locality data by variable and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return self.get_data_by_variable_locality(*args, **kwargs)

    @with_enrichment(*_DATA_ENRICHMENTS)
    def get_data_by_unit_locality(
        self,
        unit_id: str,
        variable_ids: Sequence[str | int] | str | int | None = None,
        years: list[int] | None = None,
        aggregate_id: int | None = None,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Retrieve data for a single statistical locality by unit as a DataFrame.

        Args:
            unit_id: Identifier of the statistical locality.
            variable_ids: Variable ID or sequence of variable IDs.
            years: Optional list of years to filter by.
            aggregate_id: Optional aggregate ID.
            page_size: Number of results per page (defaults to config.page_size or 100).
            max_pages: Maximum number of pages to fetch (None for all pages).
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with data, or tuple (DataFrame, metadata) if return_metadata=True.
        """
        if page_size is None:
            page_size = self._get_default_page_size()
        variable_id_list = self._normalize_variable_ids(variable_ids)
        explicit_params = {
            "unit_id": unit_id,
            "variable_ids": variable_id_list,
            "years": years,
            "aggregate_id": aggregate_id,
            "page_size": page_size,
            "max_pages": max_pages,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = self.api_client.get_data_by_unit_locality(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata)

    def get_data_by_unit_locality_with_metadata(self, *args: Any, **kwargs: Any) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Retrieve locality data by unit and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return self.get_data_by_unit_locality(*args, **kwargs)

    # Async versions
    @with_enrichment(*_DATA_ENRICHMENTS)
    async def aget_data_by_variable(
        self,
        variable_id: str,
        years: list[int] | None = None,
        unit_parent_id: str | None = None,
        unit_level: int | None = None,
        aggregate_id: int | None = None,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Asynchronously retrieve statistical data for a specific variable as a DataFrame.

        Args:
            variable_id: Identifier of the variable.
            years: Optional list of years to filter by.
            unit_parent_id: Optional parent administrative unit ID.
            unit_level: Optional administrative unit aggregation level.
            aggregate_id: Optional aggregate ID.
            page_size: Number of results per page (defaults to config.page_size or 100).
            max_pages: Maximum number of pages to fetch (None for all pages).
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with normalized data, or tuple (DataFrame, metadata) if return_metadata is True.
        """
        if page_size is None:
            page_size = self._get_default_page_size()
        explicit_params = {
            "variable_id": variable_id,
            "years": years,
            "unit_parent_id": unit_parent_id,
            "unit_level": unit_level,
            "aggregate_id": aggregate_id,
            "page_size": page_size,
            "max_pages": max_pages,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = await self.api_client.aget_data_by_variable(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata, normalize_variable_values=True)

    async def aget_data_by_variable_with_metadata(
        self, *args: Any, **kwargs: Any
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Asynchronously retrieve data by variable and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return await self.aget_data_by_variable(*args, **kwargs)

    @with_enrichment(*_DATA_ENRICHMENTS)
    async def aget_data_by_unit(
        self,
        unit_id: str,
        variable_ids: Sequence[str | int] | str | int | None = None,
        years: list[int] | None = None,
        aggregate_id: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Asynchronously retrieve statistical data for a specific administrative unit as a DataFrame.

        Args:
            unit_id: Identifier of the administrative unit.
            variable_ids: Variable ID or sequence of variable IDs.
            years: Optional list of years to filter by.
            aggregate_id: Optional aggregate ID.
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with data, or tuple (DataFrame, metadata) if return_metadata=True.
        """
        variable_id_list = self._normalize_variable_ids(variable_ids)
        explicit_params = {
            "unit_id": unit_id,
            "variable_ids": variable_id_list,
            "years": years,
            "aggregate_id": aggregate_id,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = await self.api_client.aget_data_by_unit(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata)

    async def aget_data_by_unit_with_metadata(self, *args: Any, **kwargs: Any) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Asynchronously retrieve data by unit and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return await self.aget_data_by_unit(*args, **kwargs)

    @with_enrichment(*_DATA_ENRICHMENTS)
    async def aget_data_by_variable_locality(
        self,
        variable_id: str,
        unit_parent_id: str,
        years: list[int] | None = None,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Asynchronously retrieve data for a variable within a specific locality as a DataFrame.

        Args:
            variable_id: Identifier of the variable.
            unit_parent_id: Parent unit ID (required).
            years: Optional list of years to filter by.
            page_size: Number of results per page (defaults to config.page_size or 100).
            max_pages: Maximum number of pages to fetch (None for all pages).
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with data, or tuple (DataFrame, metadata) if return_metadata=True.
        """
        if page_size is None:
            page_size = self._get_default_page_size()
        explicit_params = {
            "variable_id": variable_id,
            "unit_parent_id": unit_parent_id,
            "years": years,
            "page_size": page_size,
            "max_pages": max_pages,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = await self.api_client.aget_data_by_variable_locality(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata, string_columns=UNIT_CODE_COLUMNS)

    async def aget_data_by_variable_locality_with_metadata(
        self, *args: Any, **kwargs: Any
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Asynchronously retrieve locality data by variable and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return await self.aget_data_by_variable_locality(*args, **kwargs)

    @with_enrichment(*_DATA_ENRICHMENTS)
    async def aget_data_by_unit_locality(
        self,
        unit_id: str,
        variable_ids: Sequence[str | int] | str | int | None = None,
        years: list[int] | None = None,
        aggregate_id: int | None = None,
        page_size: int | None = None,
        max_pages: int | None = None,
        return_metadata: bool = False,
        **kwargs: Any,
    ) -> pd.DataFrame | tuple[pd.DataFrame, dict[str, Any]]:
        """
        Asynchronously retrieve data for a single statistical locality by unit as a DataFrame.

        Args:
            unit_id: Identifier of the statistical locality.
            variable_ids: Variable ID or sequence of variable IDs.
            years: Optional list of years to filter by.
            aggregate_id: Optional aggregate ID.
            page_size: Number of results per page (defaults to config.page_size or 100).
            max_pages: Maximum number of pages to fetch (None for all pages).
            return_metadata: If True, return tuple (DataFrame, metadata).
            **kwargs: Additional parameters passed to API layer, including `enrich=["units", ...]`.

        Returns:
            DataFrame with data, or tuple (DataFrame, metadata) if return_metadata=True.
        """
        if page_size is None:
            page_size = self._get_default_page_size()
        variable_id_list = self._normalize_variable_ids(variable_ids)
        explicit_params = {
            "unit_id": unit_id,
            "variable_ids": variable_id_list,
            "years": years,
            "aggregate_id": aggregate_id,
            "page_size": page_size,
            "max_pages": max_pages,
            "return_metadata": return_metadata,
        }
        resolved_params = self._resolve_api_params(explicit_params, kwargs)
        result = await self.api_client.aget_data_by_unit_locality(**resolved_params, **kwargs)
        return self._to_dataframe_result(result, return_metadata=return_metadata)

    async def aget_data_by_unit_locality_with_metadata(
        self, *args: Any, **kwargs: Any
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Asynchronously retrieve locality data by unit and always return `(dataframe, metadata)`."""
        kwargs["return_metadata"] = True
        return await self.aget_data_by_unit_locality(*args, **kwargs)
