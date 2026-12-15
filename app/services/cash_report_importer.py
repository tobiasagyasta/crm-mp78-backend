import csv
from datetime import datetime
from decimal import Decimal, InvalidOperation
from io import StringIO

from app.extensions import db
from app.models.cash_reports import CashReport
from app.models.pukis import Pukis


PUKIS_TYPES = {
    'Pukis Produksi': ('produksi', 'jumbo'),
    'Pukis Terjual Total Jumbo': ('terjual', 'jumbo'),
    'Pukis Retur': ('retur', 'jumbo'),
    'Pukis Free': ('free', 'jumbo'),
    'Pukis Produksi KLASIK': ('produksi', 'klasik'),
    'Pukis Terjual Total KLASIK': ('terjual', 'klasik'),
    'Pukis Retur KLASIK': ('retur', 'klasik'),
    'Pukis Free KLASIK': ('free', 'klasik'),
}
CASH_TYPES = {'penerimaan': 'income', 'pengeluaran': 'expense'}


def import_cash_report_bytes(file_bytes, outlet_code, brand_name, issues):
    if not outlet_code or not brand_name:
        raise ValueError('outlet_code and brand_name are required for cash imports')

    reader = csv.reader(StringIO(file_bytes.decode('utf-8-sig')))
    next(reader, None)
    processed = duplicates = inserted = 0
    for number, row in enumerate(reader, 2):
        processed += 1
        if len(row) < 5:
            issues.record(number, 'MISSING_COLUMNS', 'Not enough columns', row)
            continue
        kind = row[2].strip()
        if kind not in PUKIS_TYPES and kind.lower() not in CASH_TYPES:
            issues.record(number, 'UNKNOWN_TYPE', f'Unknown type: {kind}', row)
            continue
        try:
            date = datetime.strptime(row[0].strip(), '%d %b %Y')
            amount = Decimal(row[4].strip().replace('.', '').replace(',', ''))
            if not amount.is_finite():
                raise ValueError('Invalid amount')
        except (ValueError, InvalidOperation) as exc:
            issues.record(number, 'PARSE_ERROR', f'Invalid date or amount: {exc}', row)
            continue

        key = dict(tanggal=date, outlet_code=outlet_code)
        if kind in PUKIS_TYPES:
            inventory, product = PUKIS_TYPES[kind]
            key.update(brand_name=brand_name, pukis_inventory_type=inventory, pukis_product_type=product)
            model, values = Pukis, dict(amount=amount)
        else:
            key.update(total=amount)
            model, values = CashReport, dict(brand_name=brand_name, type=CASH_TYPES[kind.lower()], details=row[3].strip())
        if model.query.filter_by(**key).first():
            duplicates += 1
            continue
        db.session.add(model(**key, **values))
        inserted += 1

    return {
        'total_rows': processed, 'processed_rows': processed, 'inserted_rows': inserted,
        'skipped_rows': processed - inserted, 'duplicate_rows': duplicates,
        'non_duplicate_skipped_rows': processed - inserted - duplicates, 'failed_rows': 0,
    }
