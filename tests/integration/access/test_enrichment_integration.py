"""Integration tests for enrichment decorator across access layers."""

from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock

import pandas as pd
import pytest
import respx

from pybdl import BDL, BDLConfig
from pybdl.access.data import DataAccess
from pybdl.access.variables import VariablesAccess


@pytest.mark.integration
class TestEnrichmentIntegration:
    """Integration coverage for enrichment merges using sample payloads."""

    def test_variables_enrichment(
        self,
        mock_api_client: MagicMock,
        load_sample_data: Callable[[str], dict[str, Any]],
    ) -> None:
        """VariablesAccess enriches level, measure, and subject details."""
        samples = load_sample_data("samples_raw_variables.json")
        levels = load_sample_data("samples_raw_levels.json")
        measures = load_sample_data("samples_raw_measures.json")
        subjects = load_sample_data("samples_raw_subjects.json")

        mock_api_client.list_variables.return_value = samples["list_variables"]
        mock_api_client.list_levels.return_value = levels["list_levels"]
        mock_api_client.list_measures.return_value = measures["list_measures"]
        mock_api_client.list_subjects.return_value = subjects["list_subjects"]

        access = VariablesAccess(mock_api_client)
        df = access.list_variables(enrich=["levels", "measures", "subjects"])

        assert isinstance(df, pd.DataFrame)
        assert df["id"].tolist() == [row["id"] for row in samples["list_variables"]]
        assert "id_x" not in df and "id_y" not in df
        assert "level_name" in df.columns
        assert "measure_unit_description" in df.columns
        assert "subject_name" in df.columns
        assert df["level_name"].notna().any()
        assert df["measure_unit_description"].notna().any()
        assert df["subject_name"].notna().any()

    def test_data_enrichment(
        self,
        mock_api_client: MagicMock,
        load_sample_data: Callable[[str], dict[str, Any]],
    ) -> None:
        """DataAccess enriches units and attributes; metadata tuple is preserved."""
        data_samples = load_sample_data("samples_raw_data.json")
        units = load_sample_data("samples_raw_units.json")
        attributes = load_sample_data("samples_raw_attributes.json")

        raw_rows = data_samples["get_data_by_variable"]

        def _get_data_by_variable(*args: Any, **kwargs: Any) -> Any:
            if kwargs.get("return_metadata"):
                return raw_rows, {"totalRecords": len(raw_rows)}
            return raw_rows

        mock_api_client.get_data_by_variable.side_effect = _get_data_by_variable
        mock_api_client.list_units.return_value = units["list_units"]
        mock_api_client.list_attributes.return_value = attributes["list_attributes"]

        access = DataAccess(mock_api_client)
        df, metadata = access.get_data_by_variable(
            "3643",
            enrich=["units", "attributes"],
            return_metadata=True,
        )

        assert isinstance(df, pd.DataFrame)
        assert isinstance(metadata, dict)
        assert df["unit_id"].iloc[0] == "000000000000"
        assert df["unit_name_enriched"].iloc[0] == "POLSKA"
        assert "unit_level" in df.columns
        assert "unit_parent_id" in df.columns
        assert "attr_description" in df.columns
        assert df["attr_description"].notna().any()


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_lookup_reuses_http_client_and_quota(
    asynchronous: bool, respx_mock: respx.MockRouter, api_url: str
) -> None:
    config = BDLConfig(
        api_key="dummy", quota_cache_enabled=False, cache_backend=None, custom_quotas={900: 10}, page_size=20
    )
    observations = respx_mock.get(f"{api_url}/data/by-variable/3643").respond(
        json={"results": [{"id": "00001", "values": [{"year": "2023", "val": 3}]}]}
    )
    units = respx_mock.get(f"{api_url}/units").respond(
        json={"results": [{"id": "00001", "parentId": "00000", "name": "First"}, {"id": "001", "name": "Second"}]}
    )
    async with BDL(config) as client:
        for _ in range(2):
            if asynchronous:
                frame = await client.data.aget_data_by_variable("3643", max_pages=1, enrich=["units", "aggregates"])
            else:
                frame = client.data.get_data_by_variable("3643", max_pages=1, enrich=["units", "aggregates"])
            assert frame["unit_id"].tolist() == ["00001"]
            assert frame["unit_parent_id"].tolist() == ["00000"]
            assert frame["unit_name_enriched"].tolist() == ["First"]
        assert observations.call_count == 2
        assert units.call_count == 1
        assert units.calls[0].request.url.params["page-size"] == "20"
        assert units.calls[0].request.headers["X-ClientId"] == "dummy"
        limiter = client.api.data._async_limiter if asynchronous else client.api.data._sync_limiter
        assert limiter.get_remaining_quota() == {900: 7}
