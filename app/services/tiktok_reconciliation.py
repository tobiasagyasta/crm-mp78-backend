from collections import defaultdict
from datetime import date, timedelta

from sqlalchemy import func

from app.extensions import db
from app.models.tiktok_disbursement import TiktokDisbursement
from app.models.tiktok_mutation import TikTokMutation
from app.models.tiktok_reports import TiktokReport


PAYOUT_OFFSET = timedelta(days=4)


def _payout_date(day):
    return day + PAYOUT_OFFSET if day <= date.max - PAYOUT_OFFSET else None


def _totals(key, amount):
    return db.session.query(key, func.count(), func.count(amount), func.sum(amount))


def _money(amount):
    return None if amount is None else format(amount, '.2f')


def _difference(left, right):
    return None if left is None or right is None else _money(left - right)


def daily_rows(start, end):
    sources = (
        ('outlet_rows', func.date(TiktokReport.settlement_time), TiktokReport.net_amount),
        ('disbursement_rows', TiktokDisbursement.order_payment_date, TiktokDisbursement.total_settlement_amount),
        ('bank_credits', TikTokMutation.tanggal, TikTokMutation.transaction_amount),
    )
    days = defaultdict(dict)
    for name, day, amount in sources:
        # The API range is in outlet settlement dates. Read payment and bank
        # dates four calendar days later, then key them back to settlement day.
        is_payout = name != 'outlet_rows'
        first, last = (_payout_date(start), _payout_date(end) or date.max) if is_payout else (start, end)
        if first is None:
            continue
        query = _totals(day, amount).filter(day.between(first, last)).group_by(day)
        for key, count, known, total in query:
            settlement_day = key - PAYOUT_OFFSET if is_payout else key
            days[str(settlement_day)][name] = (count, round(total, 2) if count == known else None)

    rows = []
    for day, values in sorted(days.items(), reverse=True):
        counts = {name: values.get(name, (0, None))[0] for name, _, _ in sources}
        outlet, disbursement, bank = (values.get(name, (0, None))[1] for name in counts)
        if None in (outlet, disbursement, bank):
            status = 'incomplete'
        else:
            status = 'matched' if outlet == disbursement == bank else 'mismatch'
        payout_day = _payout_date(date.fromisoformat(day))
        rows.append(dict(date=day, payout_date=payout_day.isoformat() if payout_day else None,
                         status=status, outlet_net=_money(outlet),
                         disbursement_total=_money(disbursement), bank_total=_money(bank),
                         outlet_minus_disbursement=_difference(outlet, disbursement),
                         disbursement_minus_bank=_difference(disbursement, bank), source_counts=counts))
    return rows


def day_detail(day):
    rows = daily_rows(day, day)
    if not rows:
        return None
    payout_day = _payout_date(day)
    code = func.nullif(func.trim(TiktokReport.outlet_code), '')
    outlet_net = _totals(code, TiktokReport.net_amount).filter(func.date(TiktokReport.settlement_time) == day)
    # Select H+4 payments, attributing by order ID across all report dates.
    payouts = (_totals(code, TiktokDisbursement.total_settlement_amount)
               .select_from(TiktokDisbursement)
               .outerjoin(TiktokReport, func.trim(TiktokDisbursement.item_order_id) == func.trim(TiktokReport.outlet_order_id))
               .filter(TiktokDisbursement.order_payment_date == payout_day))
    breakdown = defaultdict(dict)
    for field, query in [('outlet_net', outlet_net), ('disbursement_total', payouts)]:
        for outlet, count, known, amount in query.group_by(code):
            breakdown[outlet][field] = round(amount, 2) if count == known else None
    outlets = []
    for outlet in sorted(breakdown, key=lambda k: (k is None, k)):
        net = breakdown[outlet].get('outlet_net')
        payout = breakdown[outlet].get('disbursement_total')
        outlets.append(dict(outlet_code=outlet, outlet_net=_money(net),
                            disbursement_total=_money(payout), difference=_difference(net, payout)))
    credits = TikTokMutation.query.filter_by(tanggal=payout_day).order_by(TikTokMutation.id)
    return dict(day=rows[0], outlets=outlets, bank_credits=[
        dict(transaction_id=c.transaction_id, rekening_number=c.rekening_number,
             transaksi=c.transaksi, transaction_amount=_money(c.transaction_amount)) for c in credits
    ])
