"""Unit test cho observability.py: chạy offline, không gửi request thật ra Internet.

Chạy (từ thư mục project2-tiki-crawler):  python -m unittest discover -s tests -v
"""
import logging
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib import error as urlerror

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from crawler import observability  # noqa: E402

ALERT_ENV_KEYS = (
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID",
    "DISCORD_WEBHOOK_URL",
    "SLACK_WEBHOOK_URL",
    "ALERT_WEBHOOK_URL",
)


def clean_env(**overrides):
    """Môi trường sạch: xóa mọi biến webhook có sẵn trong .env thật, rồi chỉ đặt các biến cần test."""
    env = {k: v for k, v in os.environ.items() if k not in ALERT_ENV_KEYS}
    env.update(overrides)
    return patch.dict(os.environ, env, clear=True)


class SetupLoggingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.log_dir = Path(self.tmp.name) / "logs"

    def tearDown(self):
        logger = logging.getLogger("test_obs")
        for h in list(logger.handlers):
            logger.removeHandler(h)
            h.close()
        self.tmp.cleanup()

    def test_creates_dir_and_writes_log_file(self):
        logger = observability.setup_logging(self.log_dir, name="test_obs")
        logger.info("xin chào")
        content = (self.log_dir / "crawl.log").read_text(encoding="utf-8")
        self.assertIn("[INFO] xin chào", content)

    def test_log_level_from_env_filters_messages(self):
        with clean_env(LOG_LEVEL="WARNING"):
            logger = observability.setup_logging(self.log_dir, name="test_obs")
        logger.info("không được ghi")
        logger.warning("phải được ghi")
        content = (self.log_dir / "crawl.log").read_text(encoding="utf-8")
        self.assertNotIn("không được ghi", content)
        self.assertIn("[WARNING] phải được ghi", content)

    def test_invalid_log_level_falls_back_to_info(self):
        with clean_env(LOG_LEVEL="ABC"):
            logger = observability.setup_logging(self.log_dir, name="test_obs")
        self.assertEqual(logger.level, logging.INFO)

    def test_calling_twice_does_not_duplicate_handlers(self):
        observability.setup_logging(self.log_dir, name="test_obs")
        logger = observability.setup_logging(self.log_dir, name="test_obs")
        self.assertEqual(len(logger.handlers), 2)  # 1 console + 1 file
        logger.info("một lần thôi")
        content = (self.log_dir / "crawl.log").read_text(encoding="utf-8")
        self.assertEqual(content.count("một lần thôi"), 1)

    def test_rotating_file_handler_rotates(self):
        with patch.object(observability, "LOG_MAX_BYTES", 300), patch.object(observability, "LOG_BACKUP_COUNT", 2):
            logger = observability.setup_logging(self.log_dir, name="test_obs")
        for i in range(50):
            logger.info("dòng log số %d để làm đầy file", i)
        files = sorted(p.name for p in self.log_dir.iterdir())
        self.assertEqual(files, ["crawl.log", "crawl.log.1", "crawl.log.2"])  # không vượt backupCount


class SendAlertTest(unittest.TestCase):
    def test_no_channel_configured_sends_nothing(self):
        with clean_env(), patch.object(observability, "_post_json") as post:
            sent = observability.send_alert("T", "M")
        self.assertEqual(sent, 0)
        post.assert_not_called()

    def test_telegram_requires_both_token_and_chat_id(self):
        with clean_env(TELEGRAM_BOT_TOKEN="tok"), patch.object(observability, "_post_json") as post:
            sent = observability.send_alert("T", "M")
        self.assertEqual(sent, 0)
        post.assert_not_called()

    def test_telegram_payload(self):
        with clean_env(TELEGRAM_BOT_TOKEN="tok123", TELEGRAM_CHAT_ID="999"), \
                patch.object(observability, "_post_json") as post:
            sent = observability.send_alert("Bị chặn", "ID 123", "ERROR")
        self.assertEqual(sent, 1)
        url, payload = post.call_args.args
        self.assertEqual(url, "https://api.telegram.org/bottok123/sendMessage")
        self.assertEqual(payload, {"chat_id": "999", "text": "[ERROR] Bị chặn\nID 123"})

    def test_discord_and_slack_payload(self):
        with clean_env(DISCORD_WEBHOOK_URL="https://discord.test/h", SLACK_WEBHOOK_URL="https://slack.test/h"), \
                patch.object(observability, "_post_json") as post:
            sent = observability.send_alert("Tiêu đề", "Nội dung")
        self.assertEqual(sent, 2)
        calls = {c.args[0]: c.args[1] for c in post.call_args_list}
        self.assertEqual(calls["https://discord.test/h"], {"content": "**[WARNING] Tiêu đề**\nNội dung"})
        self.assertEqual(calls["https://slack.test/h"], {"text": "*[WARNING] Tiêu đề*\nNội dung"})

    def test_alert_webhook_url_is_fallback_for_slack(self):
        with clean_env(ALERT_WEBHOOK_URL="https://generic.test/h"), \
                patch.object(observability, "_post_json") as post:
            sent = observability.send_alert("T", "M")
        self.assertEqual(sent, 1)
        self.assertEqual(post.call_args.args[0], "https://generic.test/h")

    def test_one_channel_failing_does_not_break_others(self):
        def fake_post(url, payload):
            if "discord" in url:
                raise urlerror.URLError("mất mạng")

        logger = logging.getLogger("test_obs_alert")
        with clean_env(DISCORD_WEBHOOK_URL="https://discord.test/h", SLACK_WEBHOOK_URL="https://slack.test/h"), \
                patch.object(observability, "_post_json", side_effect=fake_post), \
                self.assertLogs(logger, level="WARNING") as captured:
            sent = observability.send_alert("T", "M", logger=logger)
        self.assertEqual(sent, 1)
        self.assertIn("Không gửi được cảnh báo Discord", captured.output[0])

    def test_timeout_is_swallowed(self):
        with clean_env(SLACK_WEBHOOK_URL="https://slack.test/h"), \
                patch.object(observability, "_post_json", side_effect=TimeoutError()):
            sent = observability.send_alert("T", "M")  # không được raise
        self.assertEqual(sent, 0)


class PostJsonTest(unittest.TestCase):
    def test_builds_correct_http_request(self):
        with patch.object(observability.urlrequest, "urlopen") as urlopen:
            observability._post_json("https://x.test/h", {"text": "Xin chào"})
        req = urlopen.call_args.args[0]
        self.assertEqual(req.full_url, "https://x.test/h")
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.get_header("Content-type"), "application/json")
        self.assertEqual(req.data.decode("utf-8"), '{"text": "Xin chào"}')  # giữ nguyên tiếng Việt
        self.assertEqual(urlopen.call_args.kwargs["timeout"], observability.ALERT_TIMEOUT)


if __name__ == "__main__":
    unittest.main()
