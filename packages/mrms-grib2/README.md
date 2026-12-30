# mrms-grib2-codec

A read-only [zarr v3](https://zarr.readthedocs.io/) codec, `mrms_grib2`, that decodes one
gzipped NOAA MRMS GRIB2 file (`.grib2.gz`, PNG or simple packing) into a `float32` field.

MRMS files are gzip over a PNG-packed GRIB2 message, so no byte range of an object holds
array values and kerchunk/VirtualiZarr GRIB references cannot point into them. A virtual
Icechunk store can still reference each *whole* object as one chunk; this codec undoes the
gzip and GRIB2 packing on read.

## Install

```bash
pip install mrms-grib2-codec
```

zarr finds the codec through the `zarr.codecs` entry point, so nothing has to be imported.

## Read the MRMS 3-D virtual store

```python
import icechunk
import xarray as xr

storage = icechunk.s3_storage(
    bucket="us-west-2.opendata.source.coop",
    prefix="bkr/mrms/conus_3d_virtual.icechunk",
    region="us-west-2",
    anonymous=True,
)
repo = icechunk.Repository.open(
    storage,
    authorize_virtual_chunk_access=icechunk.containers_credentials(
        {"s3://noaa-mrms-pds/": icechunk.s3_anonymous_credentials()}
    ),
)
session = repo.readonly_session("main")
ds = xr.open_zarr(session.store, group="reflectivity_3d", consolidated=False)
```

Values are the files' own: `-999` is missing (the arrays' fill value, so xarray shows NaN)
and `-99` is no coverage / no echo.

Each chunk is a whole file, so reading any point of a field decodes that field
(about 0.4 s for a 0.01 degree CONUS grid).

Supported GRIB2: one message per file, regular lat/lon grid (template 3.0) with scan mode 0,
simple packing (5.0) or PNG packing (5.41), with or without a bitmap. Encoding is not
supported.
