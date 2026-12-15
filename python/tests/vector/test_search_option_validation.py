# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

"""Integer search options must accept NumPy integers but reject non-integers."""

from __future__ import annotations

import numpy as np
import pytest

from lakesoul.catalog import _validate_int_option


@pytest.mark.parametrize("value", [1, np.int64(7), np.uint32(9), np.int32(3)])
def test_numpy_integers_accepted(value):
    _validate_int_option("top_k", value, minimum=1)


@pytest.mark.parametrize("value", [True, False, 2.5, "3", None if False else object()])
def test_non_integers_rejected(value):
    with pytest.raises(TypeError):
        _validate_int_option("top_k", value, minimum=1)


def test_range_checked():
    with pytest.raises(ValueError):
        _validate_int_option("nprobe", np.int64(0), minimum=1)
