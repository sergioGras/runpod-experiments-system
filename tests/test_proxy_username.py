import unittest

from runpod_experiments.contracts import ContractError
from runpod_experiments.provider import DirectSSHEndpoint, ProviderAdapter, SSHRouteEndpoint


class ProxyUsernameTests(unittest.TestCase):
    def test_digit_leading_provider_proxy_login(self):
        raw = {"ports": ["22/tcp"], "ssh": {"proxy": {
            "host": "ssh.runpod.io", "port": 22, "username": "3abc123-user"}}}
        endpoint = ProviderAdapter._endpoint_from_raw(raw, "proxy", ("22/tcp",))
        self.assertEqual(endpoint.username, "3abc123-user")
        self.assertEqual(endpoint.route, "proxy")

    def test_proxy_still_rejects_unsafe_logins(self):
        for username in ("-option", "a b", "a@host", "a;id", "", "x" * 65):
            with self.subTest(username=username), self.assertRaises(ContractError):
                SSHRouteEndpoint("ssh.runpod.io", 22, username, "proxy")

    def test_direct_login_remains_strict(self):
        with self.assertRaises(ContractError):
            SSHRouteEndpoint("example.org", 22, "3user", "direct")
        with self.assertRaises(ContractError):
            DirectSSHEndpoint("example.org", 22, "3user")


if __name__ == "__main__":
    unittest.main()
