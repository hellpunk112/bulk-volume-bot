import os
import tempfile
import unittest

os.environ['DATA_DIR'] = tempfile.mkdtemp()

import bulk_keychain as bk
from bot.wallet import WalletStore, normalize_subaccounts
from bot.live import LiveTrader


class WalletTests(unittest.TestCase):
    def make(self):
        return WalletStore(tempfile.mkdtemp())

    def test_sub_account_selection_and_master_fallback(self):
        w = self.make()
        owner = bk.Keypair().pubkey
        sub = bk.Keypair().pubkey
        with self.assertRaises(ValueError):
            w.set_sub_account(sub)
        w.w = {'owner': owner, 'network': 'mainnet'}
        self.assertEqual(w.trading_account, owner)
        w.set_sub_account(sub)
        self.assertEqual(w.sub_account, sub)
        self.assertEqual(w.trading_account, sub)
        w.set_sub_account('')
        self.assertEqual(w.trading_account, owner)

    def test_live_trader_signs_for_selected_trading_account(self):
        w = self.make()
        owner = bk.Keypair().pubkey
        sub = bk.Keypair().pubkey
        w.w = {'owner': owner, 'network': 'mainnet', 'sub_account': sub}
        trader = LiveTrader(w)
        self.assertEqual(trader.account, sub)
        w.set_sub_account('')
        self.assertEqual(trader.account, owner)

    def test_subaccount_rows_normalize_dicts_and_strings(self):
        rows = normalize_subaccounts([{'pubkey': 'abc', 'name': 'Bot'}, 'def'])
        self.assertEqual(rows, [{'pubkey': 'abc', 'name': 'Bot'}, {'pubkey': 'def', 'name': ''}])


if __name__ == '__main__':
    unittest.main()
