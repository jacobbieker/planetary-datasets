# himawari-hsd-codec

A read-only [zarr v3](https://zarr.readthedocs.io/) codec, `himawari_hsd`, that decodes one
Himawari-8/9 AHI segment file in Himawari Standard Data format (`.DAT`, or `.DAT.bz2` as on
NOAA's `noaa-himawari8` / `noaa-himawari9` buckets) into an array chunk.

The full-disk L1b files are bz2-compressed as a whole, so no byte range of an object holds
array values and no VirtualiZarr parser can reference into them. A virtual Icechunk store
can still reference each *whole* segment file as one chunk; this codec undoes the bz2 and
the HSD layout on read, and can calibrate with the file's own calibration block.

## Install

```bash
pip install himawari-hsd-codec
```

zarr finds the codec through the `zarr.codecs` entry point, so nothing has to be imported.
Depends only on numpy and zarr.

## Configuration

| key | values |
|---|---|
| `output` | `counts` (`uint16`), `radiance` (`float32`, W m-2 sr-1 um-1), `reflectance` (bands 1-6, %), `brightness_temperature` (bands 7-16, K), or `calibrated` (reflectance for 1-6, brightness temperature for 7-16) |
| `calibration` | `update` (default: the updated visible/near-IR coefficients in block 5, as satpy does) or `nominal` |

The array dtype must match `output`, and the chunk shape must be one segment,
`(1, lines, columns)`: 550 x 5500 for the 2 km bands, 1100 x 11000 for B01/B02/B04,
2200 x 22000 for B03.

Calibrated values match satpy's `ahi_hsd` reader to float32 rounding (max 2e-5 K / %). Error
and off-scan counts are NaN. Unlike satpy, pixels that hold a valid count but lie off the
Earth's disk are not masked (that needs the navigation), and a brightness temperature whose
radiance is not positive is NaN rather than 0 K.

## Cost

Each chunk is a whole segment file, so reading any pixel decodes its segment. Measured on an
Apple M-series laptop: 0.15-0.2 s for a 2 km segment (6 MB decoded), 0.6 s for 1 km
(24 MB), 1.4-2.6 s for B03 at 0.5 km (97 MB). bz2 and numpy release the GIL, and zarr
decodes chunks concurrently, so a full disk decodes in parallel.

Encoding is not supported.
