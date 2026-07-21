from __future__ import annotations

import unittest

from scripts.check_public_tree import line_has_secret


class PublicTreePatternTests(unittest.TestCase):
    def test_detects_credential_shapes(self) -> None:
        api_key = "api" + "_key=" + '"' + "sk-" + "abcdefghijklmnopqrstuvwxyz123456" + '"'
        proxy_url = "http" + "s://real-user:" + "real-password@proxy.invalid:443"
        password = "pass" + "word=" + '"' + "this-looks-like-a-real-secret" + '"'
        self.assertTrue(line_has_secret(api_key))
        self.assertTrue(line_has_secret(proxy_url))
        self.assertTrue(line_has_secret(password))

    def test_allows_explicit_placeholders(self) -> None:
        self.assertFalse(line_has_secret('api_key="your-api-key"'))
        self.assertFalse(line_has_secret('api_key="AC-notareal-yyds-fixture-000000"'))
        self.assertFalse(line_has_secret('password="change-me"'))


if __name__ == "__main__":
    unittest.main()
