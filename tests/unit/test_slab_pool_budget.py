"""The slab pool's retained-free budget follows the container when SLAB_POOL_BUDGET_BYTES
is unset (opteryx/config.py `slab_pool_budget_for`).

A fixed 4 GiB kept ~4.3 GB resident between jobs on the fleet's 6.5 GiB n4a-standard-2
node, which then OOMed 2 s into the next OPTIMIZE (2026-12-07). The 14.5 GiB node keeps
the measured 4 GiB knee.
"""

import os
import subprocess
import sys

from opteryx import config
from opteryx.compiled.structures.memory_pool import slab_pool_budget_bytes

GiB = 1 << 30


def test_large_fleet_node_keeps_four_gib():
    assert config.slab_pool_budget_for(int(14.5 * GiB)) == 4 * GiB
    assert config.slab_pool_budget_for(32 * GiB) == 4 * GiB
    assert config.slab_pool_budget_for(256 * GiB) == 4 * GiB


def test_small_fleet_node_keeps_an_eighth():
    assert config.slab_pool_budget_for(int(6.5 * GiB)) == int(6.5 * GiB) // 8  # 832 MiB
    assert config.slab_pool_budget_for(8 * GiB) == 1 * GiB
    assert config.slab_pool_budget_for(1 * GiB) == GiB // 8


def test_never_more_than_four_gib_nor_less_than_an_eighth():
    for gib_tenths in range(5, 2000, 7):
        container = gib_tenths * GiB // 10
        budget = config.slab_pool_budget_for(container)
        assert min(4 * GiB, container // 8) <= budget <= 4 * GiB


def test_the_pool_is_configured_with_the_config_value():
    assert slab_pool_budget_bytes() == config.SLAB_POOL_BUDGET_BYTES


def test_an_explicit_setting_wins():
    env = dict(os.environ, SLAB_POOL_BUDGET_BYTES=str(123 * 1024 * 1024))
    out = subprocess.run(
        [sys.executable, "-c",
         "from opteryx import config; "
         "from opteryx.compiled.structures.memory_pool import slab_pool_budget_bytes; "
         "print(config.SLAB_POOL_BUDGET_BYTES, slab_pool_budget_bytes())"],
        env=env, capture_output=True, text=True, check=True,
    ).stdout.split()
    assert out == [str(123 * 1024 * 1024)] * 2
