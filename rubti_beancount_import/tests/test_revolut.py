import shutil
import tempfile
import unittest
from pathlib import Path

from beangulp.identify import identify

from rubti_beancount_import.revolut import Revolut

STATEMENT = Path(__file__).parent / "revolut" / "revolut.csv"


class TestRevolutAccounts(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.personal = Revolut(
            "Assets:ES:Revolut", "EUR", file_pattern="revolut-personal*"
        )
        self.joint = Revolut(
            "Assets:ES:RevolutJoint",
            "EUR",
            file_pattern="revolut-joint*",
            tags={"joint"},
        )

    def statement(self, name):
        return shutil.copy(STATEMENT, self.dir / name)

    def identify(self, name):
        return identify([self.personal, self.joint], self.statement(name))

    def test_file_name_selects_importer(self):
        self.assertIs(self.identify("revolut-personal-2026-01.csv"), self.personal)
        self.assertIs(self.identify("Revolut-Joint-2026-01.csv"), self.joint)

    def test_unmatched_file_is_skipped(self):
        self.assertIsNone(self.identify("account-statement.csv"))

    def test_default_accepts_any_name(self):
        path = self.statement("account-statement.csv")
        self.assertTrue(Revolut("Assets:ES:Revolut", "EUR").identify(path))

    def test_account_and_tags(self):
        path = self.statement("revolut-joint.csv")
        *transactions, balance = self.joint.extract(path, [])
        self.assertEqual(len(transactions), 4)
        for txn in transactions:
            self.assertEqual(txn.tags, {"joint"})
            self.assertEqual(txn.postings[0].account, "Assets:ES:RevolutJoint")
        self.assertEqual(balance.account, "Assets:ES:RevolutJoint")


if __name__ == "__main__":
    unittest.main()
