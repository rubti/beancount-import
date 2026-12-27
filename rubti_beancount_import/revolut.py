from fnmatch import fnmatch
from pathlib import Path

from beangulp import mimetypes
from beangulp.importers import csvbase
from beangulp.testing import main


class Revolut(csvbase.Importer):
    """Importer for Revolut CSV account statements.

    Statements of different accounts (e.g. personal and joint) cannot be told
    apart by their content. To use several instances side by side, give each one
    a distinct file_pattern and rename the downloaded files accordingly.

    Args:
      account: Beancount account of the statement.
      currency: Currency of the account.
      file_pattern: Case-insensitive glob the file name has to match.
      tags: Tags added to every imported transaction.
      flag: Flag of the imported transactions.
    """

    date = csvbase.Date("Completed Date", "%Y-%m-%d %H:%M:%S")
    narration = csvbase.Column("Description")
    amount = csvbase.Amount("Amount")
    balance = csvbase.Amount("Balance")

    def __init__(
        self,
        account: str,
        currency: str = "EUR",
        flag: str = "*",
        file_pattern: str = "*",
        tags: set = frozenset(),
    ) -> None:
        super().__init__(account, currency, flag)
        self.file_pattern = file_pattern
        self.tags = frozenset(tags)

    def identify(self, filepath):
        if not fnmatch(Path(filepath).name.lower(), self.file_pattern.lower()):
            return False
        mimetype, _ = mimetypes.guess_type(filepath)
        if mimetype != "text/csv":
            return False
        with open(filepath, encoding="utf-8") as fd:
            try:
                head = fd.readline().strip()
            except UnicodeDecodeError:
                return False
        return head.startswith(
            "Type,Product,Started Date,Completed Date,Description,Amount,Fee,Currency,State,Balance"
        )

    def finalize(self, txn, row):
        return txn._replace(tags=txn.tags | self.tags)

    def filename(self, filepath):
        return "revolut.csv"


if __name__ == "__main__":
    main(Revolut("Assets:ES:Revolut", "EUR"))
