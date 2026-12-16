import unittest
from unittest.mock import Mock, patch
import gmail_sender


class GmailTests(unittest.TestCase):
    @patch.dict('os.environ', {'GMAIL_APP_PASSWORD':'abcd efgh ijkl mnop'})
    @patch('smtplib.SMTP_SSL')
    def test_authentication(self, smtp):
        gmail_sender.connect()
        smtp.return_value.login.assert_called_once_with(gmail_sender.SENDER,'abcdefghijklmnop')
        smtp.return_value.send_message.assert_not_called()

    def test_single_recipient(self):
        smtp = Mock()
        gmail_sender.deliver(smtp,'recipient@example.invalid','Test','Content')
        call = smtp.send_message.call_args
        self.assertEqual(call.kwargs['to_addrs'], ['recipient@example.invalid'])
        self.assertEqual(call.args[0]['Subject'], 'Test')
