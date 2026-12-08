//! Test support: the outbox is emptied in the transaction that writes it, so tests read a copy.

/// Creates `test.outbox` (the columns of `outbox`) and a trigger that copies every inserted
/// outbox row into it. For test databases only: production keeps no copy.
pub const CAPTURE_OUTBOX: &str = "
CREATE SCHEMA test;
CREATE TABLE test.outbox (LIKE public.outbox);
CREATE FUNCTION test.capture_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO test.outbox SELECT (NEW).*;
    RETURN NEW;
END $$;
CREATE TRIGGER capture_outbox AFTER INSERT ON public.outbox
    FOR EACH ROW EXECUTE FUNCTION test.capture_outbox();
";

/// Install [`CAPTURE_OUTBOX`] in a migrated test database.
pub async fn capture_outbox(c: &tokio_postgres::Client) -> Result<(), tokio_postgres::Error> {
    c.batch_execute(CAPTURE_OUTBOX).await
}
