# Join Chain Example

Assembles one table from three CSV sources with `std/join`: sensor readings, weather per site and
timestamp, and static device metadata. No Python needed.

## Pipeline

| Node | Block | What it does |
|---|---|---|
| `readings` | `std/ingest.csv` | 12 hourly readings (`device_id`, `site`, `timestamp`, `value`) of 4 devices. |
| `weather` | `std/ingest.csv` | Temperature per `site` and `timestamp`; the `south` site has no row for `02:00`. |
| `devices` | `std/ingest.csv` | One row per `device_id` with its `model`. |
| `with_weather` | `std/join` | `readings` ⟕ `weather` on `[site, timestamp]`, `how: left`: unmatched readings keep a null `temp`. |
| `with_devices` | `std/join` | Adds `model` on `[device_id]` (inner); `validate: many_to_one` fails if `devices` held a duplicate `device_id`. |

Join keys have the same type on both sides (`site`, `device_id`: `string`; `timestamp`: `timestamp`),
which is why every ingest declares an explicit `schema`.

## Run

```bash
cd examples/join
mallops validate
mallops run
```

A second `mallops run` hits the cache for all 5 blocks.

## Output

`with_devices.data` is a Parquet `dataset` artifact with 12 rows in `readings` order and columns
`device_id`, `site`, `timestamp`, `value`, `temp`, `model`. The two `south` readings at `02:00`
(`d3`, `d4`) have `temp = null`. See [`std/join`](../../docs/reference/join.md).
