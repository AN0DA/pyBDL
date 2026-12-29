# Main Client

The `pybdl.client.BDL` class is the main entry point for the library. It
provides **two interfaces** for accessing BDL data:

1. **Access Layer** (default, recommended): Returns pandas DataFrames -
   use `bdl.levels`, `bdl.data`, etc.
2. **API Layer**: Returns raw dictionaries - use `bdl.api.levels`,
   `bdl.api.data`, etc.

For most users, the **access layer is recommended** as it provides
DataFrames that are immediately ready for data analysis.

## Access Layer (Default Interface)

The access layer is the primary interface and returns pandas DataFrames:

``` python
from pybdl import BDL, BDLConfig

bdl = BDL(BDLConfig(api_key="your-api-key"))

# Access layer - returns DataFrames
levels_df = bdl.levels.list_levels()
variables_df = bdl.variables.list_variables()
data_df = bdl.data.get_data_by_variable(variable_id="3643", years=[2021])

# Data is ready for pandas operations
print(levels_df.head())
print(data_df.dtypes)
print(data_df.columns)
```

Key features of the access layer:

- **Automatic DataFrame conversion**: All responses are pandas
  DataFrames
- **Column normalization**: camelCase → snake_case (e.g., `variableId` →
  `variable_id`)
- **Data type inference**: Proper types (integers, floats, booleans)
- **Nested data flattening**: Complex structures are normalized into
  tabular format

See [access layer](access_layer.md) for comprehensive documentation on the access layer.

## API Layer (Low-Level Interface)

The API layer provides direct access to raw API responses as
dictionaries:

``` python
from pybdl import BDL

bdl = BDL()

# API layer - returns raw dictionaries
levels_data = bdl.api.levels.list_levels()
data_dict = bdl.api.data.get_data_by_variable(variable_id="3643", years=[2021])

# Raw API response structure
print(type(levels_data))  # list
print(type(data_dict))    # list or dict
```

Use the API layer when you need:

- Raw API response structure
- Custom response processing
- Direct access to API metadata
- Integration with non-pandas workflows

See [api clients](api_clients.md) for details about the API layer.

## Examples

### Basic Usage with Access Layer

``` python
from pybdl import BDL, BDLConfig

# Initialize client
bdl = BDL(BDLConfig(api_key="your-api-key"))

# Get administrative levels
levels = bdl.levels.list_levels()
print(f"Found {len(levels)} administrative levels")

# Get variables
variables = bdl.variables.search_variables(name="population")
print(f"Found {len(variables)} population variables")

# Get data
data = bdl.data.get_data_by_variable("3643", years=[2021], unit_level=2)
print(f"Retrieved {len(data)} data points")
print(data.head())
```

### Using Both Interfaces

``` python
from pybdl import BDL

bdl = BDL()

# Access layer: DataFrame analysis
df = bdl.data.get_data_by_variable("3643", years=[2021])
avg_value = df["val"].mean()
print(f"Mean value: {avg_value:.2f}")

# Access layer with metadata (pagination info)
df, meta = bdl.data.get_data_by_variable_with_metadata("3643", years=[2021])
print(f"Total pages available: {meta.get('totalPages', 'unknown')}")

# API layer: raw JSON when you need the full response structure
raw = bdl.api.data.get_data_by_variable("3643", years=[2021])
print(f"API returned {len(raw)} unit records")
```

### Streaming Pages and Records

Use `iter_data_by_variable` for large datasets. It accepts the filters of
`get_data_by_variable` as keyword arguments. Each nonempty API page produces
one DataFrame. A page of 100 units can produce more than 100 observations
when multiple years are returned.

``` python
from pybdl import BDL

with BDL() as bdl:
    batches = bdl.data.iter_data_by_variable(
        "3643", years=[2020, 2021], page_size=100, return_metadata=True
    )
    for frame, metadata in batches:
        print(len(frame), metadata.get("totalCount"))
```

The async iterator works directly with `async for`.

``` python
import asyncio
from pybdl import BDL

async def count_observations():
    count = 0
    async with BDL() as bdl:
        async for frame in bdl.data.aiter_data_by_variable("3643", years=[2021]):
            count += len(frame)
    return count

print(asyncio.run(count_observations()))
```

Pandas infers types independently on each page. Process and discard each
frame to keep memory usage bounded. Optional lookups such as
`enrich="units"` load a complete reference table once and retain it across
pages. The HTTP cache can also retain responses. Set `cache_backend=None`
to disable that cache for a single pass.

Every low-level API client supports `iter_pages` for complete JSON pages
and `iter_results` for records in API order. Pass an endpoint path relative
to the API root. Their async counterparts are `aiter_pages` and
`aiter_results`. For raw variable pages with named filters, use
`bdl.api.data.iter_data_by_variable` or `bdl.api.data.aiter_data_by_variable`.

``` python
from pybdl import BDL

with BDL() as bdl:
    for page in bdl.api.units.iter_pages("units", params={"level": 2}, max_pages=3):
        print(page.get("page"), len(page["results"]))
    for unit in bdl.api.units.iter_results("units"):
        print(unit["id"])
        break
```

Iteration starts on demand and follows `links.next` only after the current
page has been consumed. An empty page or a missing next link ends the
stream. `max_pages=0` sends no requests. Errors surface when advancing to
the affected page. Keep the client open while consuming the iterator.

### Context Manager and Session Lifecycle

Each `BDL` instance opens at most one sync pool and one async pool on
first use. All endpoints share the pool for their mode. Prefer per-request
headers since mutating a shared session affects other endpoints. Separate
`BDL` instances and independently constructed API clients own separate pools.

Closing one endpoint leaves its siblings usable. Use `with BDL()` or
`bdl.close()` for sync sessions. For async or mixed usage, keep a client
within one event loop and use `async with BDL()` or `await bdl.aclose()`
to close both pools.

``` python
from pybdl import BDL, BDLConfig

# Context manager — sessions are closed automatically on exit
with BDL(BDLConfig(api_key="your-api-key")) as bdl:
    levels = bdl.levels.list_levels()
    data = bdl.data.get_data_by_variable("3643", years=[2021])
```

When **not** using the context manager, call `bdl.close()` explicitly
when finished:

``` python
bdl = BDL()
try:
    data = bdl.data.get_data_by_variable("3643", years=[2021])
finally:
    bdl.close()
```

The async interface supports `async with`:

``` python
import asyncio
from pybdl import BDL

async def main():
    async with BDL() as bdl:
        data = await bdl.data.aget_data_by_variable("3643", years=[2021])
    return data

asyncio.run(main())
```

### Async Usage

Both interfaces support async operations:

``` python
import asyncio
from pybdl import BDL

async def main():
    async with BDL() as bdl:
        # Async access layer
        levels_df = await bdl.levels.alist_levels()
        variables_df = await bdl.variables.alist_variables()

        # Async API layer
        levels_data = await bdl.api.levels.alist_levels()

    return levels_df, variables_df, levels_data

asyncio.run(main())
```

## API reference

::: pybdl.client

!!! seealso

    - [Access layer](access_layer.md) — comprehensive access layer documentation
    - [API clients](api_clients.md) — API layer details
    - [Examples](examples.ipynb) — real-world usage
    - [Configuration](config.md) — configuration options
