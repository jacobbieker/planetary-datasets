# Planetary Datasets
Open source dataset loading and creation from Planetary Computer, GCP, and AWS. Built to support reproducible training of weather, energy, and mapping models.

This repository's goal is to make it easier to gather and use global and regional geospatial datasets for machine learning. It should provide
a fairly simple way of getting data, converting it to Xarray, combining it with other datasets, and saving it to disk for training and inference. 
A lot of the data sources are from the [Planetary Computer](https://planetarycomputer.microsoft.com/), but we also include data not available there from
Google Cloud and AWS, or converted from other sources and uploaded to Hugging Face.

## Examples

To get started, here are a few examples of using this library to fetch preprocessed datasets that are similar to ones used for training Google's MetNet regional forecasting model, and GraphCast global forecasting model.

## Installation

```bash
pip install planetary-datasets
```

## Usage

### Processing data

To preprocess data (i.e. native to Zarr), one option is the Planetary Computer.
To do that, you need to install `kbatch` and then, after signing in, run the following:

```bash
kbatch job submit -f pc/eumetsat-0deg.yaml
```

This will create a job that downloads EUMETSAT 0-Deg imagery, convert to zarr, and upload to Hugging Face.
You will need to set the EUMETSAT API key and secret, and Hugging Face token for it to work.

### Saving Processed data

### Using the datasets

#### Opening a store

Every store is an [Icechunk](https://icechunk.io) repository in the public
`us-west-2.opendata.source.coop` bucket and opens anonymously with plain xarray:

```python
import icechunk
import xarray as xr

storage = icechunk.s3_storage(
    bucket="us-west-2.opendata.source.coop",
    prefix="bkr/geo/goes-east_1000m.icechunk",
    region="us-west-2",
    anonymous=True,
)
repo = icechunk.Repository.open(storage)
store = repo.readonly_session("main").store
ds = xr.open_zarr(store, consolidated=False)
# A store with groups (several models, levels or products) opens as a tree:
# tree = xr.open_datatree(store, engine="zarr", consolidated=False)
```

A virtual store (references into the upstream files) also needs read access to those files.
They are public, so anonymous credentials do:

```python
containers = repo.config.virtual_chunk_containers or {}
credentials = icechunk.containers_credentials(
    {c.url_prefix: icechunk.s3_credentials(anonymous=True) for c in containers.values()}
)
repo = icechunk.Repository.open(storage, authorize_virtual_chunk_access=credentials)
```

Where a store needs more than this, its root `usage` attribute says how to open it
(`zarr.open_group(store, mode="r").attrs.get("usage")`). The cases so far:

- **Very many chunks (GOES RadF `bkr/geo/goes1*_radf_C*`, `bkr/geo/virtualized/goes1*_radf_*`).**
  The radiances are stored one scan by 226x226 pixels per chunk, about 10^8 chunks per array.
  xarray's default dask chunks follow the stored ones, so the first compute builds a graph of
  that many tasks and runs out of memory, even for a single pixel. Open with
  `chunks=None` (lazy indexing, no dask), or give dask bigger chunks:
  `chunks={"time": 1, "y_geostationary": -1, "x_geostationary": -1}` (one scan per task) or
  `chunks="auto"`. The chunk shape comes from the stored arrays, so no metadata change can
  make the default open use bigger dask chunks.
- **One group per source file (`bkr/polar/tropomi_*_virtual.icechunk`).** Open one file's tree,
  `xr.open_datatree(store, engine="zarr", group="2019/03/07425", consolidated=False, chunks=None)`,
  or use the day-stacked `bkr/polar/tropomi_*_stacked.icechunk` store that holds the same
  references along one axis.
- **Index coordinates one value per chunk (`bkr/dmi/virtualized/*`, `bkr/polar/jpss.icechunk`).**
  xarray reads each group's index coordinates (`init_time`, `granule`) when it opens, one small
  read per value, so a whole-tree open reads 10^5 to 10^6 of them. Open one group,
  `xr.open_dataset(store, engine="zarr", group="isobar/instant", consolidated=False, chunks=None)`,
  or raise zarr's concurrency before opening the tree: `zarr.config.set({"async.concurrency": 128})`.
- **A `complete` variable.** The store was repaired after an append stopped part-way
  (`scripts/pad_incomplete_stores.py`). `complete` is False at the steps where some variable was
  never written. That variable reads as NaN, NaT, an empty string or its masked `_FillValue` there.

#### Non-commercial opt-in stores

Some stores carry a non-commercial licence and are never part of a default reader or bundle:

- `bkr/obs/grid/redata_nc.icechunk` (Red Electrica de Espana REData, daily balance and demand,
  `planetary_datasets.providers.redata`). Use only for information and research, not for
  commercial purposes; credit REE as the source, keep the meaning of the data, and state the date
  of the latest update (legal notice section 5.1).

## Citing

If you find this library useful, it would be great if you could cite the repo! There is the cite button on the side. Or you can use the below.

```
@software{Bieker_Planetary_Datasets_2023,
author = {Bieker, Jacob},
month = feb,
title = {{Planetary Datasets}},
url = {https://github.com/jacobbieker/planetary-datasets},
year = {2023}
}
```

## License
