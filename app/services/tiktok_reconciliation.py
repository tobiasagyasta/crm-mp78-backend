from collections import defaultdict

from sqlalchemy import func

from app.extensions import db
from app.models.tiktok_disbursement import TiktokDisbursement
from app.models.tiktok_mutation import TikTokMutation
from app.models.tiktok_reports import TiktokReport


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
        query = _totals(day, amount).filter(day.between(start, end)).group_by(day)
        for key, count, known, total in query:
            days[str(key)][name] = (count, round(total, 2) if count == known else None)

    rows = []
    for day, values in sorted(days.items(), reverse=True):
        counts = {name: values.get(name, (0, None))[0] for name, _, _ in sources}
        outlet, disbursement, bank = (values.get(name, (0, None))[1] for name in counts)
        if None in (outlet, disbursement, bank):
            status = 'incomplete'
        else:
            status = 'matched' if outlet == disbursement == bank else 'mismatch'
        rows.append(dict(date=day, status=status, outlet_net=_money(outlet),
                         disbursement_total=_money(disbursement), bank_total=_money(bank),
                         outlet_minus_disbursement=_difference(outlet, disbursement),
                         disbursement_minus_bank=_difference(disbursement, bank), source_counts=counts))
    return rows


def day_detail(day):
    rows = daily_rows(day, day)
    if not rows:
        return None
    code = func.nullif(func.trim(TiktokReport.outlet_code), '')
    outlet_net = _totals(code, TiktokReport.net_amount).filter(func.date(TiktokReport.settlement_time) == day)
    # Attribute across all report dates, but keep the payment on its own day.
    payouts = (_totals(code, TiktokDisbursement.total_settlement_amount)
               .select_from(TiktokDisbursement)
               .outerjoin(TiktokReport, func.trim(TiktokDisbursement.item_order_id) == func.trim(TiktokReport.outlet_order_id))
               .filter(TiktokDisbursement.order_payment_date == day))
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
    credits = TikTokMutation.query.filter_by(tanggal=day).order_by(TikTokMutation.id)
    return dict(day=rows[0], outlets=outlets, bank_credits=[
        dict(transaction_id=c.transaction_id, rekening_number=c.rekening_number,
             transaksi=c.transaksi, transaction_amount=_money(c.transaction_amount)) for c in credits
    ])
