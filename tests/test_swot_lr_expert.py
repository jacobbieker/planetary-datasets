"""The Expert provider differs from Basic only in collection and store."""

from planetary_datasets.providers.polar import swot_lr, swot_lr_expert


def test_expert_names():
    """Expert reads its own collection into a store under bkr/obs."""
    p = swot_lr_expert.SwotLrExpertProvider
    assert p.short_name == "SWOT_L2_LR_SSH_EXPERT_D"
    assert p.store_prefix == "bkr/obs/swot_l2_lr_ssh.icechunk"
    assert p.store_prefix != swot_lr.SwotLrProvider.store_prefix
