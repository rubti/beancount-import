# Beancount Importer

[Beancount](https://beancount.github.io/docs/) importers for European banks and brokers, built on [beangulp](https://github.com/beancount/beangulp).

## Available importers

| Importer | Source | File format | Recognised by | Balance assertion | Account mapping | Tags |
|---|---|---|---|:-:|:-:|:-:|
| `SpkGiroImporter` | [Sparkasse](https://www.sparkasse.de/) checking and savings accounts | CSV (`CSV-CAMT V2`) | Header and IBAN | – | ✓ | – |
| `SpkMasterCardImporter` | [Sparkasse](https://www.sparkasse.de/) MasterCard | CSV | Header and last four card digits | – | ✓ | – |
| `BBVAImporter` | [BBVA](https://www.bbva.es/) checking accounts | Excel (`.xlsx`) | Header | ✓ | ✓ | ✓ |
| `MyInvestor` | [MyInvestor](https://myinvestor.es/) | CSV | Header | – | – | – |
| `Revolut` | [Revolut](https://www.revolut.com/es-ES/) | CSV | Header and optional file name pattern | ✓ | – | ✓ |
| `Degiro` | [Degiro](https://www.degiro.de/) cash account | CSV (German `Account.csv`) | Header | ✓ | – | – |

* **Balance assertion**: adds a `balance` directive for the day after the latest transaction, based on the balance in the statement.
* **Account mapping**: completes known transactions with the counter account, see [Account mapping](#account-mapping).
* **Tags**: adds the configured tags to every transaction.

All importers create one transaction per statement row with a posting to the configured account.
They also support archiving statements with beangulp.

## Usage

Install the package:

```bash
pip install rubti-beancount-import
```

Create an `import.py` with the importers you need:

```python
import beangulp

from rubti_beancount_import import BBVAImporter, Revolut

importers = [
    BBVAImporter(
        "Assets:ES:BBVA:Checking",
        "ES12345678901234567890",
        account_mapping="account_map.yaml",
        tags={"shared"},
    ),
    Revolut("Assets:ES:Revolut", "EUR"),
]

if __name__ == "__main__":
    beangulp.Ingest(importers)()
```

Then run it on a file or folder:

```bash
python import.py identify ~/Downloads
python import.py extract ~/Downloads >> main.bean
python import.py archive --destination documents ~/Downloads
```

## Importers in detail

The currency defaults to `EUR` in all importers that have a `currency` argument.

### Sparkasse checking account

```python
SpkGiroImporter(iban="DE12345678901234567890", account="Assets:DE:Checking", account_mapping="account_map.yaml")
```

* Several accounts can be used side by side, as they are told apart by their IBAN.
* `date_format` and `file_encoding` can be changed if your export differs from the default.

To download the statement, log in to your online banking account, select the bank account and
**the time span of interest**, and export the transactions in the `CSV-CAMT V2` format.

### Sparkasse MasterCard

```python
SpkMasterCardImporter("Liabilities:DE:MasterCard", "1234", account_mapping="account_map.yaml")
```

* Several cards can be used side by side, as they are told apart by their last four digits.

To download the statement, select the credit card and **the time span of interest**, and choose *CSV-Export*.

### BBVA

```python
BBVAImporter("Assets:ES:BBVA:Checking", "ES12345678901234567890", account_mapping="account_map.yaml", tags={"shared"})
```

* Supports both the old and the new column order of the Excel export.
* The account number is only used to name archived files, not to recognise statements.

### MyInvestor

```python
MyInvestor("Assets:ES:MyInvestor")
```

* Takes the currency of each transaction from the statement.
* Uses the value date (*Fecha de valor*) as transaction date.

### Revolut

```python
Revolut("Assets:ES:Revolut", "EUR")
```

* Uses the completion date as transaction date.
* Supports several accounts by file name.

Revolut statements do not contain an account identifier, so statements of e.g. a personal and a joint account look the same.
To import both, give each importer its own `file_pattern` (a case-insensitive glob for the file name) and rename the downloaded files to match.
Files that match no pattern are skipped.

```python
importers = [
    Revolut("Assets:ES:Revolut", "EUR", file_pattern="revolut-personal*"),
    Revolut("Assets:ES:RevolutJoint", "EUR", file_pattern="revolut-joint*", tags={"joint"}),
]
```

### Degiro

```python
Degiro("Assets:DE:Degiro:Cash", "EUR")
```

* Imports the movements of the cash account. It does not book units or prices of securities.
* The narration combines product, description, ISIN and order ID.
* Skips rows without an amount, cash sweep transfers and the payout entries of the flatexDEGIRO cash account.
* Requires the German version of the statement.

## Account mapping

Importers with an `account_mapping` argument accept a YAML or JSON file that maps transactions to a counter account.
The key has to match the text in the statement exactly:

| Importer | Key |
|---|---|
| `SpkGiroImporter` | Payee, or the purpose (*Verwendungszweck*) if there is no payee |
| `SpkMasterCardImporter` | Transaction description (*Transaktionsbeschreibung*) |
| `BBVAImporter` | *Concepto* |

`account` is required, `payee` and `narration` are optional and replace the text from the statement:

```yaml
Simply juan bravo:
  account: Expenses:Food:Grocery
  payee: Simply
  narration: Supermarket
```

With `SpkGiroImporter`, `narration` currently replaces the payee instead of the narration.

Transactions without a mapping are imported with the bank-side posting only.

## Development

Run the regression tests:

```bash
pip install -e ".[dev]"
cd rubti_beancount_import && ./run_test.sh
```
