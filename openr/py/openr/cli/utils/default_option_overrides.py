#!/usr/bin/env python3
# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is licensed under the MIT license found in the
# LICENSE file in the root directory of this source tree.

from typing import Any

from bunch import Bunch


def isEbbDevice(host: str) -> bool:
    return False


def validateOpenrCtrlTlsOptions(host: str, options: Bunch) -> None:
    """
    Raise if an Open/R ctrl client must not connect to `host` with `options`.
    The open source build adds no TLS requirement.
    """
    return None


def getDefaultOption(options: Bunch, name: str) -> Any:
    return options[name]
