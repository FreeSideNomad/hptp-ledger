-- Recon (plan 9b) reads each account's postings booked on a day, and after a date, by index.
-- One more B-tree entry per posting insert; the controller's performance runs measure it.
CREATE INDEX IF NOT EXISTS ledger_entry_account_booking ON ledger_entry (account_id, booking_date);
