# eccodes-grib-codec

A read-only [zarr v3](https://zarr.readthedocs.io/) codec, `eccodes_grib`, that decodes one
whole GRIB2 message with [ecCodes](https://confluence.ecmwf.int/display/ECC) into a chunk.

Virtual Icechunk stores of GRIB archives (CORe, ICON-DREAM) point each chunk at one message.
Packings that kerchunk/gribberish cannot read, such as CCSDS/AEC, are decoded by ecCodes.

## Install

```bash
pip install "eccodes-grib-codec @ git+https://github.com/jacobbieker/planetary-datasets#subdirectory=packages/eccodes-grib"
```

This is the standalone install for readers who only need the codec. `planetary_datasets`
ships the same module and registers the same entry point, so installing it provides the
codec with nothing else (do not install both into one environment).

zarr finds the codec through the `zarr.codecs` entry point, so `xr.open_zarr` on such a store
needs no import of this package or of `planetary_datasets`.

## Dependencies and licence

The codec depends on the `eccodes` Python bindings and the ecCodes C library, both licensed
Apache-2.0, with libaec (BSD-2-Clause) in the C library for CCSDS/AEC packing. conda-forge's
`eccodes` and the PyPI wheels bundle them; a system build must be configured with libaec.
This package is MIT-licensed.

Configuration: `{"name": "eccodes_grib", "configuration": {"north_up": true}}` flips rows for
a file scanned south to north; the key is optional. Missing points become NaN. Encoding is
not supported.
