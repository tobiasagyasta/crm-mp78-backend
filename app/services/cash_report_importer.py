import csv
import re
from collections import Counter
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
STOCK_TYPES = {key.casefold(): value for key, value in PUKIS_TYPES.items()}
SUMMARY_TYPES = {
    'sisa cash', 'setor tunai', 'total box yang diberikan', 'pukis sisa',
    'pukis sisa klasik', 'sisa donat keamarin', 'sisa donat kemarin',
    'donat / bomboloni produksi', 'donat terjual total', 'donat retur', 'donat sisa',
}
HEADERS = {
    'Tanggal': ('tanggal', 'date'), 'Keterangan 1': ('keterangan 1', 'type'),
    'Keterangan 2': ('keterangan 2', 'details'), 'Total': ('total',),
}
BATCH_SIZE = 500


def _normalize(text):
    return ' '.join(text.casefold().split())


def _amount(text):
    # Accept either thousands separator, and at most two decimal places.
    text = re.sub(r'^([+-])\s+', r'\1', text)
    for group, fraction in ((',', '.'), ('.', ',')):
        pattern = rf'[+-]?(?:\d+|\d{{1,3}}(?:\{group}\d{{3}})+)(?:\{fraction}\d{{1,2}})?'
        if re.fullmatch(pattern, text):
            return Decimal(text.replace(group, '').replace(fraction, '.'))
    raise ValueError('Invalid amount')


def _store(model, records, fields, outlet_code, brand_name):
    """All records belong to one outlet/brand; lookup only the dates in this file."""
    dates = sorted({key[0] for key in records})
    columns = [getattr(model, field) for field in fields]
    existing = set()
    for i in range(0, len(dates), BATCH_SIZE):
        existing.update(db.session.query(*columns).filter(
            model.outlet_code == outlet_code, model.brand_name == brand_name,
            model.tanggal.in_(dates[i:i + BATCH_SIZE]),
        ).all())
    new = [values for key, values in records.items() if key not in existing]
    for i in range(0, len(new), BATCH_SIZE):
        db.session.bulk_insert_mappings(model, new[i:i + BATCH_SIZE])
    return len(new)


def import_cash_report_bytes(file_bytes, outlet_code, brand_name, issues):
    if not outlet_code or not brand_name:
        raise ValueError('outlet_code and brand_name are required for cash imports')

    text = file_bytes.decode('utf-8-sig')
    stream = StringIO(text, newline='')
    header_number, header_line = next(
        ((i, line) for i, line in enumerate(stream, 1) if line.strip()), (0, '')
    )
    delimiter = ';' if header_line.count(';') > header_line.count(',') else ','
    header = [_normalize(cell) for cell in next(csv.reader([header_line], delimiter=delimiter))]
    positions = {}
    for name, aliases in HEADERS.items():
        matches = [i for i, value in enumerate(header) if value in aliases]
        if len(matches) != 1:
            raise ValueError(f'Expected one {name} column in the cash report header')
        positions[name] = matches[0]

    cash, stock, date_cache = {}, {}, {}
    candidates = Counter()
    processed = ignored = 0
    reader = csv.reader(stream, delimiter=delimiter)
    while True:
        number = header_number + reader.line_num + 1
        row = next(reader, None)
        if row is None:
            break
        if not any(cell.strip() for cell in row):
            ignored += 1
            continue
        if len(row) <= max(positions.values()):
            processed += 1
            issues.record(number, 'MISSING_COLUMNS', 'Not enough columns', row)
            continue
        date_text, label, details, value = (row[i].strip() for i in positions.values())
        kind = _normalize(label)
        if kind in SUMMARY_TYPES:
            ignored += 1
            continue
        if kind not in STOCK_TYPES and kind not in CASH_TYPES:
            processed += 1
            issues.record(number, 'UNKNOWN_TYPE', f'Unknown type: {label}', row, field_name='Keterangan 1')
            continue
        if value in ('', '-', '–', '—'):
            ignored += 1
            continue
        processed += 1
        try:
            if date_text not in date_cache:
                date_cache[date_text] = datetime.strptime(date_text, '%d %b %Y')
            date = date_cache[date_text]
        except ValueError:
            issues.record(number, 'INVALID_DATE', f'Invalid date: {date_text}', row, field_name='Tanggal')
            continue
        try:
            amount = _amount(value)
            if abs(amount) >= (10**10 if kind in STOCK_TYPES else 10**8):
                raise ValueError('Amount exceeds column precision')
        except (ValueError, InvalidOperation) as exc:
            issues.record(number, 'INVALID_AMOUNT', f'{exc}: {value}', row, field_name='Total')
            continue

        values = dict(tanggal=date, outlet_code=outlet_code, brand_name=brand_name)
        if kind in STOCK_TYPES:
            inventory, product = STOCK_TYPES[kind]
            values.update(pukis_inventory_type=inventory, pukis_product_type=product, amount=amount)
            stock.setdefault((date, inventory, product), values)
            candidates['stock'] += 1
        else:
            if len(details) > 255:
                issues.record(number, 'INVALID_DETAILS', 'Details exceed 255 characters', row, field_name='Keterangan 2')
                continue
            values.update(type=CASH_TYPES[kind], details=details, total=amount)
            cash.setdefault((date, values['type'], details, amount), values)
            candidates['cash'] += 1

    cash_count = _store(CashReport, cash, ('tanggal', 'type', 'details', 'total'), outlet_code, brand_name)
    pukis_count = _store(Pukis, stock, ('tanggal', 'pukis_inventory_type', 'pukis_product_type'), outlet_code, brand_name)
    inserted = cash_count + pukis_count
    duplicates = sum(candidates.values()) - inserted
    return {
        'cash_count': cash_count, 'pukis_count': pukis_count, 'ignored_rows': ignored,
        'skipped_duplicates': candidates['cash'] - cash_count,
        'skipped_pukis_duplicates': candidates['stock'] - pukis_count,
        'total_rows': processed, 'processed_rows': processed, 'inserted_rows': inserted,
        'skipped_rows': processed - inserted, 'duplicate_rows': duplicates,
        'non_duplicate_skipped_rows': processed - inserted - duplicates, 'failed_rows': 0,
    }
