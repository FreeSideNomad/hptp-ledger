// MongoDB's users, created once on an empty data directory (the image's initdb step, as the
// root user): the read store's, which owns the database `readstore`, and contract 5's reader,
// which may only `find` in `accounts` and `postings` (reconciliation and the harness's V6).
const rs = db.getSiblingDB('readstore');
rs.createUser({
  user: 'readstore',
  pwd: process.env.READSTORE_MONGO_PASSWORD,
  roles: [{ role: 'readWrite', db: 'readstore' }, { role: 'dbAdmin', db: 'readstore' }],
});
rs.createRole({
  role: 'contract5_reader',
  privileges: [
    { resource: { db: 'readstore', collection: 'accounts' }, actions: ['find'] },
    { resource: { db: 'readstore', collection: 'postings' }, actions: ['find'] },
  ],
  roles: [],
});
rs.createUser({
  user: 'recon',
  pwd: process.env.RECON_MONGO_PASSWORD,
  roles: ['contract5_reader'],
});
