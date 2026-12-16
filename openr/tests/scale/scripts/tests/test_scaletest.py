# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is licensed under the MIT license found in the
# LICENSE file in the root directory of this source tree.


from __future__ import annotations

import unittest
from typing import Any

from openr.tests.scale.scripts.scaletest import _build_config, _link_ref, _parse_args


def _base_doc() -> dict[str, Any]:
    """A minimal, valid YAML-equivalent mapping accepted by _build_config."""
    return {
        "dut": {"host": "dut.example", "port": 2018},
        "topology": {
            "dutRole": "leaf",
            "numSpines": 4,
            "numLeaves": 8,
            "numSuperSpines": 0,
            "numPods": 2,
            "numSites": 0,
            "numPrefixesPerNode": 1,
            "ecmpWidth": 2,
        },
        "injection": {
            "injectTopology": True,
            "simulateNeighbors": False,
            "enableFakeKvStore": False,
        },
    }


class ExactLinkCommandTest(unittest.TestCase):
    def test_exact_link_command_keeps_one_endpoint_selector(self) -> None:
        args = _parse_args(
            ["down-link", "leaf-0", "spine-0", "--local-interface", "eth2"]
        )
        ref = _link_ref(args.a, args.b, args)
        self.assertEqual(ref.localNode, "leaf-0")
        self.assertEqual(ref.remoteNode, "spine-0")
        self.assertEqual(ref.localIfName, "eth2")
        self.assertIsNone(ref.remoteIfName)


class BuildConfigAreasTest(unittest.TestCase):
    def test_areas_absent_yields_none(self) -> None:
        # No "areas" key -> field stays unset so the daemon keeps single-area
        # behavior (default area "0"), distinct from an explicit empty list.
        cfg = _build_config(_base_doc())
        self.assertIsNone(cfg.topology.areas)

    def test_multi_area_passed_through_in_order(self) -> None:
        doc = _base_doc()
        doc["topology"]["areas"] = ["pod", "plane"]
        cfg = _build_config(doc)
        self.assertEqual(list(cfg.topology.areas or []), ["pod", "plane"])

    def test_single_area_passed_through(self) -> None:
        doc = _base_doc()
        doc["topology"]["areas"] = ["solo"]
        cfg = _build_config(doc)
        self.assertEqual(list(cfg.topology.areas or []), ["solo"])

    def test_areas_non_list_raises(self) -> None:
        # A bare scalar would become list("pod") == ["p", "o", "d"]; the builder
        # must reject it instead of silently fanning out per-character areas.
        doc = _base_doc()
        doc["topology"]["areas"] = "pod"
        with self.assertRaisesRegex(ValueError, "areas must be a list"):
            _build_config(doc)


class BuildConfigFakeKvStoreTlsTest(unittest.TestCase):
    def test_tls_absent_yields_none(self) -> None:
        cfg = _build_config(_base_doc())
        self.assertIsNone(cfg.injection.fakeKvStoreTls)

    def test_tls_paths_passed_through_with_defaults(self) -> None:
        doc = _base_doc()
        doc["injection"]["fakeKvStoreTls"] = {
            "certPath": "/var/facebook/x509_svc/openr_server.pem",
            "caPath": "/var/facebook/rootcanal/ca.pem",
        }
        tls = _build_config(doc).injection.fakeKvStoreTls
        assert tls is not None
        self.assertEqual("/var/facebook/x509_svc/openr_server.pem", tls.certPath)
        self.assertEqual("", tls.keyPath)
        self.assertEqual("/var/facebook/rootcanal/ca.pem", tls.caPath)
        self.assertEqual("prime256v1", tls.eccCurveName)

    def test_tls_key_and_curve_passed_through(self) -> None:
        doc = _base_doc()
        doc["injection"]["fakeKvStoreTls"] = {
            "certPath": "/certs/server.pem",
            "keyPath": "/certs/server.key",
            "caPath": "/certs/ca.pem",
            "eccCurveName": "secp384r1",
        }
        tls = _build_config(doc).injection.fakeKvStoreTls
        assert tls is not None
        self.assertEqual("/certs/server.key", tls.keyPath)
        self.assertEqual("secp384r1", tls.eccCurveName)

    def test_tls_missing_ca_raises(self) -> None:
        doc = _base_doc()
        doc["injection"]["fakeKvStoreTls"] = {"certPath": "/certs/server.pem"}
        with self.assertRaisesRegex(
            ValueError, "missing required field: injection.fakeKvStoreTls.caPath"
        ):
            _build_config(doc)

    def test_tls_non_mapping_raises(self) -> None:
        doc = _base_doc()
        doc["injection"]["fakeKvStoreTls"] = "/certs/server.pem"
        with self.assertRaisesRegex(ValueError, "fakeKvStoreTls must be a mapping"):
            _build_config(doc)
