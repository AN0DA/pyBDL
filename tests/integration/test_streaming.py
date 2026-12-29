"""Public iterators across the HTTP, pagination and DataFrame layers."""

from typing import Any

import httpx
import pandas as pd
import pytest
import respx

from pybdl import BDL, BDLConfig
from pybdl.api.exceptions import BDLResponseError

pytestmark = pytest.mark.integration


@pytest.fixture
def config() -> BDLConfig:
    return BDLConfig(cache_backend=None, quota_cache_enabled=False, custom_quotas={900: 100}, page_size=1)


def _page(index: int, link: str | None = None) -> dict[str, Any]:
    return {
        "results": [
            {
                "id": f"00{index}",
                "name": f"Unit {index}",
                "values": [{"year": str(year), "val": year + index, "attrId": 1} for year in (2020, 2021)],
            }
        ],
        "links": {"next": link} if link else {},
        "page": index,
        "pageSize": 1,
        "totalCount": 2,
        "source": f"page-{index}",
    }


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_frames_are_lazy_and_keep_filters_and_enrichment(
    config: BDLConfig, respx_mock: respx.MockRouter, api_url: str, asynchronous: bool
) -> None:
    url = f"{api_url}/data/by-variable/3643"
    link = f"{url}?cursor=xyz&year=2020&year=2021"
    route = respx_mock.get(url).mock(
        side_effect=[httpx.Response(200, json=_page(1, link)), httpx.Response(200, json=_page(2))]
    )
    lookup = respx_mock.get(f"{api_url}/attributes").respond(json={"results": [{"id": 1, "name": "Estimated"}]})
    async with BDL(config) as client:
        stream = client.data.aiter_data_by_variable if asynchronous else client.data.iter_data_by_variable
        batches: Any = stream(
            "3643",
            years=[2020, 2021],
            unit_level=0,
            unit_parent_id="001",
            aggregate_id=2,
            extra_query={"foo": "bar"},
            lang="pl",
            if_none_match="tag",
            return_metadata=True,
            enrich="attributes",
        )
        assert not respx_mock.calls
        frame, metadata = await anext(batches) if asynchronous else next(batches)
        assert route.call_count == lookup.call_count == 1
        assert frame["unit_id"].tolist() == ["001", "001"]
        assert frame["year"].tolist() == [2020, 2021]
        assert frame["attr_name"].tolist() == ["Estimated", "Estimated"]
        assert metadata == {"totalCount": 2, "source": "page-1"}
        params = route.calls[0].request.url.params
        assert params.get_list("year") == ["2020", "2021"]
        assert params["unit-level"] == "0" and params["unit-parent-id"] == "001"
        assert params["aggregate-id"] == "2" and params["foo"] == "bar"
        assert params["page-size"] == "1" and params["lang"] == "pl"

        second, metadata = await anext(batches) if asynchronous else next(batches)
        assert metadata == {"totalCount": 2, "source": "page-2"}
        assert second["unit_id"].tolist() == ["002", "002"]
        assert str(route.calls[1].request.url) == link
        assert all(call.request.headers["If-None-Match"] == "tag" for call in route.calls)
        assert (await anext(batches, None) if asynchronous else next(batches, None)) is None
        assert route.call_count == 2 and lookup.call_count == 1


async def test_frames_match_eager_results(config: BDLConfig, respx_mock: respx.MockRouter, api_url: str) -> None:
    url = f"{api_url}/data/by-variable/3643"
    respx_mock.get(url).respond(json=_page(1, f"{api_url}/next"))
    respx_mock.get(f"{api_url}/next").respond(json=_page(2))
    async with BDL(config) as client:
        eager = client.data.get_data_by_variable("3643")
        frames = [frame async for frame in client.data.aiter_data_by_variable("3643")]
        pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), eager)


def test_rows_and_pages_stop_without_prefetch(config: BDLConfig, respx_mock: respx.MockRouter, api_url: str) -> None:
    page = {"items": [{"i": 1}, {"i": 2}], "links": {"next": f"{api_url}/next"}}
    route = respx_mock.get(f"{api_url}/units").respond(json=page)
    with BDL(config) as client:
        api = client.api.units
        assert list(api.iter_pages("units", results_key="items", max_pages=0)) == []
        with pytest.raises(ValueError, match="page_size"):
            next(api.iter_pages("units", page_size=0))
        with pytest.raises(ValueError, match="max_pages"):
            next(api.iter_pages("units", max_pages=-1))
        assert not route.called
        assert list(api.iter_results("units", results_key="items", max_pages=1)) == page["items"]
        for raw in api.iter_pages("units", results_key="items"):
            assert raw == page
            break
        assert route.call_count == 2


async def test_async_rows_are_ordered_and_stop_on_empty(
    config: BDLConfig, respx_mock: respx.MockRouter, api_url: str
) -> None:
    respx_mock.get(f"{api_url}/units").respond(
        json={"items": [{"i": 1}, {"i": 2}], "links": {"next": f"{api_url}/next"}}
    )
    respx_mock.get(f"{api_url}/next").respond(json={"items": [], "links": {"next": f"{api_url}/unexpected"}})
    async with BDL(config) as client:
        rows = client.api.units.aiter_results("units", results_key="items")
        assert await anext(rows) == {"i": 1}
        assert await anext(rows) == {"i": 2}
        assert len(respx_mock.calls) == 1
        assert await anext(rows, None) is None
        assert len(respx_mock.calls) == 2


async def test_page_metadata_is_mutable_and_late_errors_are_lazy(
    config: BDLConfig, respx_mock: respx.MockRouter, api_url: str
) -> None:
    respx_mock.get(f"{api_url}/units").respond(json=_page(1, f"{api_url}/next"))
    respx_mock.get(f"{api_url}/next").respond(json={"message": "missing results"})
    async with BDL(config) as client:
        pages = client.api.units.aiter_pages("units")
        page = await anext(pages)
        page["links"].clear()
        assert len(respx_mock.calls) == 1
        with pytest.raises(BDLResponseError, match="results"):
            await anext(pages)
