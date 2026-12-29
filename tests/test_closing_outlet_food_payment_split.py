from datetime import date
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from openpyxl import Workbook

from app.services.excel_export.sheets.closing_sheet import ClosingSheet


class ClosingOutletFoodPaymentSplitTest(TestCase):
    def make_sheet(self, code, brand):
        day = date(2026, 1, 1)
        totals = {
            'Gojek_Net': 1000,
            'Gojek_QRIS': 250,
            'Grab_Net': 1000,
            'Grab_Disbursement': 900,
            'GrabOVO_Net': 200,
            'UV': 0,
        }
        data = {
            'outlet': SimpleNamespace(outlet_code=code, brand=brand, outlet_name_gojek='Outlet'),
            'start_date': day,
            'end_date': day,
            'all_dates': [day],
            'daily_totals': {day: totals},
            'grand_totals': totals,
            'manual_entries': [],
        }
        sheet = ClosingSheet(Workbook(), data)
        with patch.object(sheet, '_is_closing_platform_disabled', return_value=False):
            sheet._write_main_table()
            sheet._write_grand_total_section()
        return sheet

    def test_split_applies_to_exact_outlets_regardless_of_brand(self):
        for code, brand, grab_header, grab_value in (
            ('MARTABAK 777 SINAR BULAN BTR_1', 'Martabak 777 Sinar Bulan', 'Grab (net)', 900),
            ('SUNTER__1', 'Martabak Surya Kencana', 'Grab (ac)', 844),
        ):
            with self.subTest(code=code):
                sheet = self.make_sheet(code, brand)
                col = sheet.grand_total_col_start
                rows = {sheet.ws.cell(row, col).value: row for row in range(5, sheet.ws.max_row + 1)}
                self.assertEqual(sheet.ws.cell(4, col + 1).value, 1840)
                self.assertEqual(sheet.ws.cell(4, col + 2).value, 56)
                self.assertEqual(sheet.ws.cell(4, col + 3).value, 1784)
                self.assertEqual(sheet.ws.cell(rows['Gojek (ac)'], col + 1).value, 940)
                self.assertEqual(sheet.ws.cell(rows['Grab'], col + 1).value, 900)
                self.assertEqual(sheet.ws.cell(rows['Grab Manag 8% (GrabFood)'], col + 2).value, 56)
                headers = [cell.value for cell in sheet.ws[4]]
                self.assertEqual(sheet.ws.cell(5, headers.index('Gojek (ac)') + 1).value, 940)
                self.assertEqual(sheet.ws.cell(5, headers.index(grab_header) + 1).value, grab_value)
                self.assertAlmostEqual(sheet._get_commission_rate_for_closing_header('Gojek_Mutation', 'main'), 0.08)
                self.assertAlmostEqual(sheet._get_commission_rate_for_closing_header('Grab_Net', 'main'), 0.08)

    def test_other_outlets_of_same_brands_keep_existing_rates(self):
        for brand in ('Martabak 777 Sinar Bulan', 'Martabak Surya Kencana'):
            with self.subTest(brand=brand):
                sheet = self.make_sheet('OTHER_OUTLET', brand)
                col = sheet.grand_total_col_start
                rows = {sheet.ws.cell(row, col).value: row for row in range(5, sheet.ws.max_row + 1)}
                self.assertEqual(sheet.ws.cell(4, col + 1).value, 1890)
                self.assertEqual(sheet.ws.cell(4, col + 2).value, 9)
                self.assertEqual(sheet.ws.cell(4, col + 3).value, 1881)
                self.assertIn('Gojek', rows)
                self.assertNotIn('Gojek (ac)', rows)
                self.assertAlmostEqual(sheet._get_commission_rate_for_closing_header('Gojek_Mutation', 'main'), 0.01)
                self.assertAlmostEqual(sheet._get_commission_rate_for_closing_header('Grab_Net', 'main'), 0.01)
