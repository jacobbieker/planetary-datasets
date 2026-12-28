"""SWOT KaRIn low-rate SSH, Expert product (L2_LR_SSH version D), every variable.

``bkr/obs/swot_l2_lr_ssh.icechunk`` holds the Expert files in the layout of
:mod:`planetary_datasets.providers.polar.swot_lr`: a ``time`` axis of along-track lines, a
``pixel`` (0-68) and a ``side`` (left, right) axis, ``latitude``/``longitude`` 2-D, and
``cycle``/``pass_number`` per line. Beyond Basic it keeps the uncertainties, the
``*_qual`` flags of every field, ``cross_track_distance`` and ``cross_track_angle`` (the
swath geometry per observation), spacecraft attitude and altitude (``sc_altitude``,
``sc_roll``, ``sc_pitch``, ``sc_yaw``), both mean sea surfaces (CNES-CLS and DTU), the
tides and geophysical corrections (``dac``, ``inv_bar_cor``, ``internal_tide_hret``,
``height_cor_xover``, ...) and the radiometer fields. Decoded floats, no correction applied
or removed at ingest, so a reader chooses which to use.

Copied, not referenced, for the reason Basic is: every variable is one gzip chunk of a
pass's own length. Needs an Earthdata login.

Source: https://podaac.jpl.nasa.gov/dataset/SWOT_L2_LR_SSH_EXPERT_D (doi:10.5067/SWOT-SSH-D)
"""

from __future__ import annotations

from planetary_datasets.providers.polar.swot_lr import SwotLrProvider


class SwotLrExpertProvider(SwotLrProvider):
    """A UTC day of SWOT low-rate Expert passes."""

    name = "swot_l2_lr_ssh"
    store_prefix = "bkr/obs/swot_l2_lr_ssh.icechunk"
    short_name = "SWOT_L2_LR_SSH_EXPERT_D"

