# Rotating keys

Vecto holds two long-lived encryption keys. Both can be rotated without losing data,
and without an outage, by keeping the old key as a decrypt-only "previous" key until
nothing depends on it.

| Key (env) | Protects | Previous keys (env) |
|---|---|---|
| `DJANGO_CRYPTOGRAPHY_KEY` | `EncryptedCharField` values: the Patreon creator access and refresh tokens on `Network` | `DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS` |
| `DB_BACKUP_KEY` | The encrypted database backups in R2 | `DB_BACKUP_KEY_PREVIOUS` |

Both previous-key variables are comma-separated, newest first. They are only ever used
to decrypt; anything new is always encrypted with the current key. Keys must not
contain commas.

Never just *replace* a key. Without its previous copy, field values written with the
old key read as empty, and backups made with it can't be opened.

## Field encryption (`DJANGO_CRYPTOGRAPHY_KEY`)

How it works (`pod_manager/crypto.py`, `EncryptedCharField` in `pod_manager/models.py`):

- Each key string becomes a Fernet key as it always has (SHA-256 of the string,
  URL-safe base64), so existing values keep decrypting with the same string.
- Reads use `MultiFernet([current, *previous])`; writes use the current key only.
- `manage.py rotate_encryption_keys` (also in the Admin Console, under Maintenance)
  finds every `EncryptedCharField` and re-encrypts each stored value with the
  current key (`MultiFernet.rotate()`).
  - It previews by default and needs `--apply` to change anything.
  - It is idempotent: values already on the current key are skipped.
  - It is safe to interrupt: each value is its own compare-and-swap `UPDATE`.
  - It never touches a value no configured key can decrypt.
  - It reports per field how many values are on the current key, on a previous
    key, or undecryptable. Undecryptable values are listed by model, field and
    primary key, never by value.

**When no key decrypts a value**, it is logged loudly (model and field only, at most
hourly per process) and read as an empty string. It is not raised as an error,
because these fields live on `Network`, which every request loads, so raising would
turn one lost key into a site-wide outage. Read as empty, the integration simply
looks disconnected and can be reconnected. Unlike before, the stored ciphertext is
**kept**: saving the network writes it back unchanged, so adding the missing key to
`DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS` later recovers it. (Assigning a new value, or
`None`, still replaces it.) For the same reason, Django admin no longer shows or
edits these fields.

## Backup encryption (`DB_BACKUP_KEY`)

The backup format is unchanged and has no key ID. A restore tries `DB_BACKUP_KEY`
first, then each `DB_BACKUP_KEY_PREVIOUS` in turn. A wrong key fails on the first
chunk, so the right key is found at once. Damage found after the first chunk is
reported as damage and is not retried with other keys. `restore_database_backup`
prints which key opened the backup, by setting name only. New backups always use
`DB_BACKUP_KEY`.

Keep a previous backup key for as long as any backup made with it is retained. With
the default retention (14 daily, 13 weekly, 12 monthly) that is about a year after
the rotation, or until you delete those backups. Keep a copy of every backup key
off the server, as with the current one.

## Operator steps (homelab: OpenBao `stacks/vecto`, file `vecto.env`)

The keys live in OpenBao under `stacks/vecto` and are rendered into `vecto.env`.
Change them in OpenBao first and re-render; never edit only the file.

### Field key

1. Generate a new key:
   `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`
   Keep it off-server too.
2. In OpenBao `stacks/vecto`:
   - set `DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS` to the **current** `DJANGO_CRYPTOGRAPHY_KEY`
     value (prepend it if the variable already holds keys);
   - set `DJANGO_CRYPTOGRAPHY_KEY` to the new key.
3. Re-render `vecto.env` and restart **every** Vecto container: web, all Celery
   workers, beat, and the bot. Every process must know both keys before any of them
   writes with the new one.
4. Admin Console → `rotate_encryption_keys`: preview, then `--apply`.
5. Check that it reports `Still needing a previous key: 0` and no undecryptable values.
6. Remove `DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS` from OpenBao, re-render, and restart.
   Keep the old key in the password manager for a while in case an old database
   backup is restored. Values in a restored backup are still on the old key: add it
   back as previous and run the command again.

### Backup key

1. `python manage.py backup_database --generate-key` prints a new key. Keep it
   off-server.
2. In OpenBao `stacks/vecto`:
   - prepend the **current** `DB_BACKUP_KEY` value to `DB_BACKUP_KEY_PREVIOUS`;
   - set `DB_BACKUP_KEY` to the new key.
3. Re-render `vecto.env` and restart the Celery workers and beat. The backup task
   runs in Celery, and `restore_database_backup` runs wherever it is invoked.
4. Take a backup (Admin Console → `backup_database`), then test-restore the newest
   one (`restore_database_backup --latest --out /tmp/check.dump`). It should say
   `Decrypted with DB_BACKUP_KEY`. Optionally restore an older backup by `--key` to
   confirm it says `DB_BACKUP_KEY_PREVIOUS #1`.
5. Remove the old key from `DB_BACKUP_KEY_PREVIOUS` only once no retained backup
   was made with it (about a year with the default retention).

### Order when rotating both

They are independent; do the field key first (steps 1 to 6), then the backup key.
A backup taken between the two steps holds field values already on the new field
key, so it's best to do both on the same day and take a fresh backup at the end.
