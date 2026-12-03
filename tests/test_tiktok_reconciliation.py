from datetime import date, datetime, timedelta
from unittest import TestCase

from flask import Flask

from app.controllers.reports_controller import reports_bp
from app.extensions import db
from app.models.tiktok_disbursement import TiktokDisbursement
from app.models.tiktok_mutation import TikTokMutation
from app.models.tiktok_reports import TiktokReport


class TikTokReconciliationTest(TestCase):
    url = '/reports/tiktok-reconciliation/daily'
    day = date(2026, 11, 17)
    yesterday = datetime(2026, 11, 16, 23, 59)

    def setUp(self):
        app = Flask(__name__)
        app.config.update(TESTING=True, SQLALCHEMY_DATABASE_URI='sqlite://')
        db.init_app(app)
        app.register_blueprint(reports_bp)
        ctx = app.app_context()
        ctx.push()
        self.addCleanup(ctx.pop)
        for model in (TiktokReport, TiktokDisbursement, TikTokMutation):
            model.__table__.create(db.engine)
        self.client = app.test_client()

    def payout(self, item, amount, kind='Order'):
        return TiktokDisbursement(
            item_order_id=item, statement_no='1', statement_order_id='1', store_id='s', store_name='s',
            type=kind, order_creation_date=self.yesterday, order_payment_date=self.day + timedelta(days=4),
            total_settlement_amount=amount, total_commission=0, total_platform_fees=0,
            creator_commission=0, payment_amount=0, refund_amount=0, platform_incentive=0,
            platform_incentive_refunds=0)

    def report(self, item, outlet, when, amount):
        return TiktokReport(outlet_order_id=item, outlet_code=outlet, order_time=when,
                            settlement_time=when + timedelta(days=4), net_amount=amount)

    def credit(self, ref, amount):
        return TikTokMutation(transaction_id=ref, transaksi='TKPD TOKOPEDIA PT', rekening_number=ref,
                              transaction_type='CR', tanggal=self.day + timedelta(days=4), transaction_amount=amount)

    def test_summary_and_detail_keep_sources_independent(self):
        db.session.add_all([
            self.report(' old ', 'A', self.yesterday, None),
            self.report('today', 'B', datetime(2026, 11, 17, 23, 59), 100),
            self.payout('old', 80), self.payout('old', -10, 'Refund'), self.payout('missing', 30),
            self.credit('001', 80), self.credit('002', 20)])
        db.session.commit()
        url = self.url + '?start_date=2026-11-16&end_date=2026-11-17'
        days = self.client.get(url).get_json()['days']
        self.assertEqual([r['status'] for r in days], ['matched', 'incomplete'])
        self.assertIsNone(days[1]['outlet_net'])
        self.assertEqual(days[0]['source_counts'], dict(outlet_rows=1, disbursement_rows=3, bank_credits=2))
        self.assertEqual(self.client.get(url + '&status=incomplete').get_json()['days'], days[1:])
        detail = self.client.get(self.url + '/2026-11-17').get_json()
        self.assertEqual(detail['day'], days[0])
        self.assertEqual([(r['outlet_code'], r['outlet_net'], r['disbursement_total']) for r in detail['outlets']],
                         [('A', None, '70.00'), ('B', '100.00', None), (None, None, '30.00')])
        self.assertEqual([c['rekening_number'] for c in detail['bank_credits']], ['001', '002'])

    def test_zero_missing_and_mismatch(self):
        db.session.add_all([self.report('item', 'A', self.yesterday.replace(day=17), 0),
                            self.payout('item', 0)])
        db.session.commit()
        def summary():
            return self.client.get(self.url + '/2026-11-17').get_json()['day']
        self.assertEqual(summary()['status'], 'incomplete')
        self.assertIsNone(summary()['bank_total'])
        db.session.add(self.credit('1', 0))
        db.session.commit()
        self.assertEqual(summary()['status'], 'matched')
        db.session.add(self.credit('2', 3))
        db.session.commit()
        self.assertEqual(summary()['status'], 'mismatch')
        self.assertEqual(summary()['disbursement_minus_bank'], '-3.00')

    def test_h_plus_four_crosses_year_without_borrowing_adjacent_payments(self):
        self.day = date(2026, 12, 31)
        early = self.payout('other', 99)
        early.order_payment_date = date(2027, 1, 3)
        late = self.credit('late', 99)
        late.tanggal = date(2027, 1, 5)
        db.session.add_all([self.report('order', 'A', datetime(2026, 12, 31, 23), 50),
                            self.payout('order', 50), self.credit('on-time', 50), early, late])
        db.session.commit()
        days = self.client.get(self.url + '?start_date=2026-12-30&end_date=2027-01-01').get_json()['days']
        self.assertEqual([(r['date'], r['payout_date'], r['status']) for r in days], [
            ('2027-01-01', '2027-01-05', 'incomplete'), ('2026-12-31', '2027-01-04', 'matched'),
            ('2026-12-30', '2027-01-03', 'incomplete')])
        detail = self.client.get(self.url + '/2026-12-31').get_json()
        self.assertEqual(detail['day'], days[1])
        self.assertEqual(detail['outlets'], [dict(outlet_code='A', outlet_net='50.00',
                                                 disbursement_total='50.00', difference='0.00')])
        self.assertEqual([c['transaction_id'] for c in detail['bank_credits']], ['on-time'])

    def test_anggrek_net_uses_order_day_for_range_and_detail(self):
        outlet = 'ANGGREK_NELI__1'
        pairs = [(13, 17, 479889), (14, 18, 261928), (15, 19, 114125)]
        for order, payment, net in pairs:
            when = datetime(2026, 11, order, 19)
            item = f'order-{order}'
            payout = self.payout(item, net)
            payout.order_payment_date = date(2026, 11, payment)
            db.session.add_all([self.report(item, outlet, when, net), payout])
        db.session.commit()
        days = self.client.get(self.url + '?start_date=2026-11-13&end_date=2026-11-15').get_json()['days']
        self.assertEqual(len(days), 3)
        for row, (order, payment, net) in zip(days, reversed(pairs)):
            self.assertEqual((row['date'], row['payout_date']), (f'2026-11-{order}', f'2026-11-{payment}'))
            amount = f'{net}.00'
            self.assertEqual((row['outlet_net'], row['disbursement_total']), (amount, amount))
            detail = self.client.get(self.url + '/' + row['date']).get_json()
            self.assertEqual(detail['outlets'], [dict(outlet_code=outlet, outlet_net=amount,
                                                     disbursement_total=amount, difference='0.00')])

    def test_empty_and_invalid_requests(self):
        for suffix in ['', '?start_date=2026-11-17', '?start_date=2026-11-17&end_date=2026-11-16',
                       '?start_date=2026-11-17&end_date=2026-11-17&status=bad', '/2026-02-30']:
            self.assertEqual(self.client.get(self.url + suffix).status_code, 400)
        self.assertEqual(self.client.get(self.url + '/2026-11-17').status_code, 404)
        self.assertEqual(self.client.get(self.url + '?start_date=2026-11-17&end_date=2026-11-17').get_json(),
                         {'days': []})
