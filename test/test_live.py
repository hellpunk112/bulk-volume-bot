import unittest

import bulk_keychain as bk

from bot.live import base58_decode, order_item, user_settings_message


class LiveTests(unittest.TestCase):
    def test_user_settings_message_matches_sdk_when_owner_is_signer(self):
        kp = bk.Keypair()
        signer = bk.Signer.from_base58(kp.to_base58(), 'mainnet')
        expected = signer.sign_user_settings([('BTC-USD', 1.0)], 123)
        msg = user_settings_message([('BTC-USD', 1.0)], 123, kp.pubkey, 'mainnet')
        self.assertEqual(signer.sign_bytes(msg), expected['signature'])

    def test_limit_order_shape_maker_tif(self):
        item = order_item('BTC-USD', True, 0.1, 100.0, 'limit', False, 'ALO')
        self.assertEqual(item['order_type']['tif'], 'ALO')
        self.assertTrue(item['is_buy'])
        self.assertFalse(item['reduce_only'])

    def test_stop_trigger_shape_matches_bulk_keychain(self):
        kp = bk.Keypair()
        item = {'type':'stop','symbol':'BTC-USD','is_buy':False,'size':0.1,'trigger_price':95.0,'iso':False,'slippage':80.0}
        prepared = bk.prepare_order(item, 'mainnet', kp.pubkey, kp.pubkey, 123)
        action = prepared['actions'][0]['st']
        self.assertEqual(action['c'], 'BTC-USD')
        self.assertFalse(action['d'])
        self.assertEqual(action['sz'], 0.1)
        self.assertEqual(action['tr'], 95.0)
        self.assertEqual(action['slippage'], 80.0)

    def test_base58_decode_length(self):
        kp = bk.Keypair()
        self.assertEqual(len(base58_decode(kp.pubkey)), 32)


if __name__ == '__main__':
    unittest.main()
