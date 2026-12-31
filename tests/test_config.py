import unittest

from app.config import ConfigError, generate_keys, load_config


def good_env() -> dict[str, str]:
    return {
        "API_ID": "12345",
        "API_HASH": "a" * 32,
        "CONTROL_BOT_TOKEN": "123456:" + "A" * 35,
        "ADMIN_ID": "99",
        "MONGO_URI": "mongodb+srv://user:pw@host/db",
        "MONGO_DB": "vault",
        "DB_CHANNEL_ID": "-1001234567890",
        "DB_BACKUP_CHAT_ID": "-1009876543210",
        "PUBLIC_DOMAIN": "Links.Example.com",
        "CF_ACCOUNT_ID": "b" * 32,
        "CF_D1_DATABASE_ID": "12345678-1234-1234-1234-123456789012",
        "CF_API_TOKEN": "cf-secret-token",
        **generate_keys(),
    }


class ConfigTests(unittest.TestCase):
    def assert_rejected(self, name: str, **changes: str) -> None:
        with self.assertRaises(ConfigError) as ctx:
            load_config({**good_env(), **changes})
        self.assertIn(name, str(ctx.exception))

    def test_valid_and_defaults(self):
        cfg = load_config(good_env())
        self.assertEqual(cfg.public_domain, "links.example.com")
        self.assertEqual((cfg.port, cfg.tz_name), (8000, "Asia/Kolkata"))
        self.assertEqual(cfg.db_channel_id, -1001234567890)
        self.assertIsNone(cfg.userbot_session)
        self.assertEqual(len(cfg.token_key), 32)

    def test_secrets_hidden_in_repr(self):
        env = good_env()
        shown = repr(load_config(env))
        for name in ("SALT", "API_HASH", "MONGO_URI", "CF_API_TOKEN", "CONTROL_BOT_TOKEN"):
            self.assertNotIn(env[name], shown)

    def test_all_errors_reported_together(self):
        with self.assertRaises(ConfigError) as ctx:
            load_config({})
        for name in ("SALT", "API_ID", "MONGO_URI", "TOKEN_KEY", "ADMIN_ID"):
            self.assertIn(name, str(ctx.exception))

    def test_error_never_leaks_value(self):
        with self.assertRaises(ConfigError) as ctx:
            load_config({**good_env(), "SALT": "short-secret"})
        self.assertNotIn("short-secret", str(ctx.exception))

    def test_bad_values(self):
        self.assert_rejected("PUBLIC_DOMAIN", PUBLIC_DOMAIN="https://x.com/a")
        self.assert_rejected("PUBLIC_DOMAIN", PUBLIC_DOMAIN="t.me")
        self.assert_rejected("TOKEN_KEY", TOKEN_KEY="abc")
        self.assert_rejected("DB_CHANNEL_ID", DB_CHANNEL_ID="12345")
        self.assert_rejected("DB_BACKUP_CHAT_ID", DB_BACKUP_CHAT_ID="-1001234567890")
        self.assert_rejected("PORT", PORT="70000")
        self.assert_rejected("TZ_NAME", TZ_NAME="Mars/Base")
        self.assert_rejected("LEASE_TTL_S", LEASE_TTL_S="30", HEARTBEAT_S="20")

    def test_keys_must_differ(self):
        env = good_env()
        self.assert_rejected("different", BACKUP_KEY=env["TOKEN_KEY"], TOKEN_KEY=env["TOKEN_KEY"])

    def test_fingerprint_follows_salt(self):
        env = good_env()
        first = load_config(env).salt_fingerprint
        self.assertEqual(first, load_config(env).salt_fingerprint)
        self.assertNotEqual(first, load_config({**env, "SALT": "z" * 40}).salt_fingerprint)


if __name__ == "__main__":
    unittest.main()
