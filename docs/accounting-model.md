# LedgerLab accounting model

LedgerLab models customer account balances as liabilities. All amounts are integer minor units, and the first version supports CAD only.

- A credit increases a customer's displayed balance.
- A debit decreases a customer's displayed balance.
- A transfer posts one debit to the source account and one equal credit to the destination account.
- A reversal creates a new transaction with the sides and account roles compensated; it does not update the original journal entries.
- A seeded customer opening balance is a credit to the customer account, offset by a debit to the demo opening-balance control account. Opening transactions are balanced too.

The account's `balance_minor` is a projection updated in the same database transaction as journal entries. Reconciliation sums the journal entries for that account using the debit/credit convention and compares the result to the projection. A discrepancy is reported and never repaired by rewriting journal history.

The control account is an educational balancing account, not a claim that LedgerLab models real funding, assets, or external settlement. The demo has a single local identity, synthetic data, no bank integration, and no production authorization model.
