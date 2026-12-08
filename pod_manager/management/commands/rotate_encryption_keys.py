"""Re-encrypt every EncryptedCharField value with the current CRYPTOGRAPHY_KEY.

    python manage.py rotate_encryption_keys            # preview: counts per field and key
    python manage.py rotate_encryption_keys --apply    # re-encrypt values still on a previous key

Run it after moving the old key into DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS and setting a new
DJANGO_CRYPTOGRAPHY_KEY (docs/key-rotation.md). Once a run reports nothing left on a previous
key (and no undecryptable values you still want), the previous keys can be removed.

Safe to interrupt and to re-run (idempotent): each value is rewritten in its own statement
with MultiFernet.rotate(), only if it still holds the ciphertext that was read (so a value
changed meanwhile is left alone), and values already on the current key are skipped. A value
no configured key decrypts is never touched: it is reported (model, field, primary key; never
the value) so the missing key can be found.
"""
import logging

from django.apps import apps
from django.core.management.base import BaseCommand
from django.db import connection

from pod_manager import crypto
from pod_manager.admin_console.summary import emit_summary
from pod_manager.models import EncryptedCharField

logger = logging.getLogger(__name__)


def encrypted_fields():
    """Every (model, field) that is an EncryptedCharField, in a stable order."""
    found = []
    for model in apps.get_models():
        for field in model._meta.concrete_fields:
            if isinstance(field, EncryptedCharField):
                found.append((model, field))
    return sorted(found, key=lambda mf: (mf[0]._meta.label, mf[1].name))


def _rotate_value(multi, stored: str) -> str:
    """Decrypt with any configured key, re-encrypt with the current one."""
    return multi.rotate(stored.encode()).decode()


class Command(BaseCommand):
    help = "Re-encrypt EncryptedCharField values with the current CRYPTOGRAPHY_KEY (preview by default)."

    def add_arguments(self, parser):
        parser.add_argument('--apply', action='store_true',
                            help='Re-encrypt values still on a previous key (default is a preview that only reports).')

    def handle(self, *args, **options):
        apply = options['apply']
        qn = connection.ops.quote_name
        _, previous = crypto.key_strings()
        multi = crypto.multi_fernet()
        self.stdout.write(f"Keys: current + {len(previous)} previous (DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS).")

        totals = {'current': 0, 'previous': 0, 'rotated': 0, 'changed_meanwhile': 0, 'undecryptable': 0}
        undecryptable = []
        for model, field in encrypted_fields():
            label = f"{model._meta.label}.{field.name}"
            table, col, pk_col = model._meta.db_table, field.column, model._meta.pk.column
            with connection.cursor() as cur:
                cur.execute(f"SELECT {qn(pk_col)}, {qn(col)} FROM {qn(table)} "
                            f"WHERE {qn(col)} IS NOT NULL AND {qn(col)} <> '' ORDER BY {qn(pk_col)}")
                rows = cur.fetchall()
            counts = {'current': 0, 'previous': 0, 'rotated': 0, 'undecryptable': 0}
            for pk, stored in rows:
                index = crypto.which_key(stored.encode())
                if index == 0:
                    counts['current'] += 1
                    continue
                if index is None:
                    counts['undecryptable'] += 1
                    undecryptable.append(f"{label} pk={pk}")
                    logger.error("rotate_encryption_keys: %s pk=%s cannot be decrypted with any configured key; "
                                 "left unchanged.", label, pk)
                    continue
                counts['previous'] += 1
                if not apply:
                    continue
                new = _rotate_value(multi, stored)
                with connection.cursor() as cur:   # one statement per value: interrupt-safe
                    cur.execute(f"UPDATE {qn(table)} SET {qn(col)} = %s WHERE {qn(pk_col)} = %s AND {qn(col)} = %s",
                                [new, pk, stored])
                    if cur.rowcount == 1:
                        counts['rotated'] += 1
                    else:
                        totals['changed_meanwhile'] += 1
            for k in counts:
                totals[k] += counts[k]
            self.stdout.write(f"{label}: {len(rows)} value(s): {counts['current']} on the current key, "
                              f"{counts['previous']} on a previous key"
                              + (f" ({counts['rotated']} re-encrypted)" if apply else "")
                              + f", {counts['undecryptable']} undecryptable.")

        remaining = totals['previous'] - totals['rotated']
        if apply:
            self.stdout.write(self.style.SUCCESS(f"Re-encrypted {totals['rotated']} value(s) with the current key."))
        else:
            self.stdout.write(f"Would re-encrypt {totals['previous']} value(s). Re-run with --apply to do it.")
        self.stdout.write(f"Still needing a previous key: {remaining}.")
        if totals['changed_meanwhile']:
            self.stdout.write(self.style.WARNING(
                f"{totals['changed_meanwhile']} value(s) changed while this ran and were left alone; run it again."))
        if undecryptable:
            self.stderr.write(self.style.ERROR(
                f"{len(undecryptable)} value(s) cannot be decrypted with any configured key and were left unchanged: "
                + ", ".join(undecryptable)
                + ". Add the key that wrote them to DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS, or reconnect the integration."))
        if apply and remaining == 0 and not undecryptable and not totals['changed_meanwhile']:
            self.stdout.write("Nothing depends on a previous key any more: DJANGO_CRYPTOGRAPHY_KEY_PREVIOUS can be removed.")

        emit_summary(self.stdout, {
            "applied": apply,
            "current": totals['current'] + totals['rotated'] if apply else totals['current'],
            "rotated": totals['rotated'],
            "still_previous": remaining,
            "undecryptable": totals['undecryptable'],
            "changed_meanwhile": totals['changed_meanwhile'],
        })
