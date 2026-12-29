from decimal import Decimal, ROUND_HALF_UP

from openpyxl.styles import PatternFill
from openpyxl.utils import get_column_letter
from app.services.excel_export.base_sheet import BaseSheet
from app.services.excel_export import mpr_calculations as mpr_calc
from app.services.excel_export.utils.excel_utils import (
    HEADER_FONT, YELLOW_FILL, EMPTY_MUTATION_FILL, CENTER_ALIGN, GOJEK_FILL, GRAB_FILL, SHOPEE_FILL,
    SHOPEEPAY_FILL, TIKTOK_FILL, CASH_FILL, DATE_FILL, DIFFERENCE_FILL,
    THIN_BORDER, set_column_widths
)

class DailySheet(BaseSheet):
    NON_COMMISSION_BRANDS = {
        'Es Ce Hun Tiau & Bongko Wendy',
    }
    MPR_COMMISSION_RATE = 0.08
    MP78_MANAGEMENT_AC_HEADERS = {
        'Gojek Net (ac)',
        'Grab Net (ac)',
        'Shopee Net (ac)',
        'ShopeePay Net (ac)',
        'Tiktok Net (ac)',
        'Qpon Net (ac)',
        'Webshop Net (ac)',
    }
    MP78_ENABLED_AC_HEADERS = {
        'Gojek Net (ac)',
        'Grab Net (ac)',
        'Tiktok Net (ac)',
        'Qpon Net (ac)',
    }

    def __init__(self, workbook, data, sheet_name='Daily'):
        if workbook is None:
            self.wb = None
            self.sheet_name = sheet_name
            self.data = data
            self.ws = None
        else:
            super().__init__(workbook, sheet_name, data)

    def generate(self):
        self._write_title()
        self._write_headers()
        self._write_data()
        self._write_grand_total()
        self._set_column_widths()

    def _write_title(self):
        self.ws['A1'] = 'Sales Report'
        self.ws['A2'] = 'Period:'
        self.ws['B2'] = f"{self.data['start_date'].strftime('%Y-%m-%d')} to {self.data['end_date'].strftime('%Y-%m-%d')}"
        self.ws['A3'] = 'Outlet:'
        self.ws['B3'] = self.data['outlet'].outlet_name_gojek

    def _get_headers(self):
        user_role = self.data.get('user_role')
        outlet_brand = self.data['outlet'].brand

        base_headers = [
            'Date', 'GoFood', 'GO-PAY QRIS', 'Gojek Net', 'Gojek Mutation', 'Gojek Difference', 'Gojek Net (ac)',
            'GrabFood', 'GrabOVO', 'Grab Net (ac)', 'Shopee Net', 'Shopee Mutation', 'Shopee Difference',
            'ShopeePay Net', 'ShopeePay Mutation', 'ShopeePay Difference', 'ShopeePay Net (ac)',
            'Tiktok Net', 'Tiktok Settlement Time', 'Qpon Net', 'Qpon Mutation', 'Qpon Difference', 'Qpon Net (ac)', 'Webshop Net', 'UV'
        ]
        extra_headers = ['Cash Income (Admin)', 'Cash Expense (Admin)', 'Sisa Cash (Admin)', 'Minusan (Mutasi)']

        if mpr_calc.is_mpr_brand(outlet_brand):
            base_headers = [
                'Date',
                'GoFood', 'GO-PAY QRIS',
                'Gojek Net', 'Gojek Mutation', 'Gojek Difference', 'Gojek Net (ac)',
                'GrabFood', 'GrabOVO', 'Grab Net', 'Grab Net (ac)',
                'Shopee Net', 'Shopee Mutation', 'Shopee Difference', 'Shopee Net (ac)',
                'ShopeePay Net', 'ShopeePay Mutation', 'ShopeePay Difference', 'ShopeePay Net (ac)',
                'Tiktok Net', 'Tiktok Settlement Time', 'Tiktok Net (ac)',
                'Qpon Net', 'Qpon Mutation', 'Qpon Difference', 'Qpon Net (ac)',
                'Webshop Net', 'Webshop Net (ac)',
                'UV'
            ]

            if self._is_mpr_brand():
                gojek_ac_index = base_headers.index('Gojek Net (ac)')
                base_headers[gojek_ac_index] = 'Gojek Net Mutation (ac)'
                base_headers.insert(gojek_ac_index, 'Gofood Commission')
                base_headers.insert(gojek_ac_index + 2, 'GoFood x QRIS (ac)')

                grab_ac_index = base_headers.index('Grab Net (ac)')
                base_headers[grab_ac_index] = 'GrabFood x OVO (ac)'
                base_headers.insert(grab_ac_index, 'Grab Commission')

        if (
            user_role == "management"
            and not mpr_calc.is_mpr_brand(outlet_brand)
            and outlet_brand not in ["Pukis & Martabak Kota Baru", "Es Ce Hun Tiau & Bongko Wendy"]
        ):
            base_headers.insert(base_headers.index('GrabOVO') + 1, 'Grab Net')

        if outlet_brand == "Pukis & Martabak Kota Baru" or self._is_non_commission_brand():
            base_headers.insert(base_headers.index('GrabOVO') + 1, 'Grab Net')
            if 'Grab Net (ac)' in base_headers:
                base_headers.remove('Grab Net (ac)')
            base_headers += extra_headers

        if self._is_non_commission_brand():
            base_headers = [header for header in base_headers if '(ac)' not in header]

        if outlet_brand == 'MP78' and self._uses_mp78_management_ac():
            base_headers = self._add_mp78_management_ac_headers(base_headers)
            base_headers = [
                header for header in base_headers
                if (
                    header not in self.MP78_MANAGEMENT_AC_HEADERS
                    or header in self.MP78_ENABLED_AC_HEADERS
                )
            ]

        if mpr_calc.ENABLE_SHOPEE_COMMISSION and mpr_calc.is_mpr_brand(outlet_brand):
            for anchor, header in [
                ('Shopee Difference', 'Shopee Net (ac)'),
                ('ShopeePay Difference', 'ShopeePay Net (ac)'),
            ]:
                if header not in base_headers:
                    base_headers.insert(base_headers.index(anchor) + 1, header)
        else:
            base_headers = [header for header in base_headers if header not in
                            ('Shopee Net (ac)', 'ShopeePay Net (ac)')]

        if 'Grab Net' not in base_headers:
            base_headers.insert(base_headers.index('GrabOVO') + 1, 'Grab Net')
        webshop_index = base_headers.index('Webshop Net')
        if 'Webshop Net (ac)' in base_headers:
            webshop_index = base_headers.index('Webshop Net (ac)')
        base_headers.insert(webshop_index + 1, 'Maxim Net')
        base_headers.insert(base_headers.index('Grab Net') + 1, 'Grab Pencairan')
        base_headers.insert(base_headers.index('Grab Pencairan') + 1, 'Grab Mutation')
        base_headers.insert(base_headers.index('Grab Mutation') + 1, 'Grab Difference')
        base_headers.insert(base_headers.index('Tiktok Net') + 1, 'Tiktok Pencairan')
        if self._uses_food_payment_split() and not self._is_mpr_brand():
            gojek_index = (base_headers.index('Gojek Net (ac)')
                           if 'Gojek Net (ac)' in base_headers
                           else base_headers.index('Gojek Difference') + 1)
            if 'Gojek Net (ac)' in base_headers:
                base_headers.pop(gojek_index)
            base_headers[gojek_index:gojek_index] = [
                'Gofood Commission', 'Gojek Net Mutation (ac)', 'GoFood x QRIS (ac)',
            ]
            grab_index = (base_headers.index('Grab Net (ac)')
                          if 'Grab Net (ac)' in base_headers
                          else base_headers.index('Grab Difference') + 1)
            if 'Grab Net (ac)' in base_headers:
                base_headers.pop(grab_index)
            base_headers[grab_index:grab_index] = [
                'Grab Commission', 'GrabFood x OVO (ac)',
            ]
        return base_headers

    def _add_mp78_management_ac_headers(self, headers):
        header_positions = [
            ('Shopee Difference', 'Shopee Net (ac)'),
            ('Tiktok Net', 'Tiktok Net (ac)'),
            ('Qpon Net', 'Qpon Net (ac)'),
            ('Webshop Net', 'Webshop Net (ac)'),
        ]

        for anchor, header in header_positions:
            if header not in headers and anchor in headers:
                headers.insert(headers.index(anchor) + 1, header)

        return headers

    def _get_value_with_mutation_fallback(self, totals, mutation_key, net_key):
        return mpr_calc.value_with_mutation_fallback(totals, mutation_key, net_key)

    def _get_mpr_adjusted_value(self, totals, net_key, mutation_key=None):
        display_value = (
            self._get_value_with_mutation_fallback(totals, mutation_key, net_key)
            if mutation_key else totals.get(net_key, 0)
        )
        return display_value - (self.MPR_COMMISSION_RATE * display_value)

    def _is_mpr_brand(self):
        return mpr_calc.is_mpr_brand(self.data['outlet'].brand)

    def _uses_food_payment_split(self):
        return mpr_calc.uses_food_payment_split(self.data['outlet'])

    def _is_non_commission_brand(self):
        return self.data['outlet'].brand in self.NON_COMMISSION_BRANDS

    def _is_mp78_brand(self):
        return mpr_calc.is_mp78_brand(self.data['outlet'].brand)

    def _uses_mp78_management_ac(self):
        return self._is_mp78_brand() and mpr_calc.ENABLE_MP78_MANAGEMENT_AC

    def _get_gofood_value(self, totals):
        return mpr_calc.gofood_value(totals)

    def _get_gofood_ac_value(self, totals):
        return mpr_calc.gofood_value(totals, self._is_mpr_brand())

    def _get_gojek_qris_value(self, totals):
        return mpr_calc.gojek_qris_value(totals)

    def _get_gojek_qris_ac_value(self, totals):
        return mpr_calc.gojek_qris_value(totals, self._is_mpr_brand())

    def _get_gojek_net_value(self, totals):
        return mpr_calc.gojek_net_value(totals)

    def _get_gojek_net_ac_value(self, totals):
        if self._is_mpr_brand():
            return mpr_calc.mpr_ac_value_for_header(totals, 'Gojek_Mutation')

        if self._uses_mp78_management_ac():
            return mpr_calc.mp78_ac_value_for_header(totals, 'Gojek_Mutation')

        return mpr_calc.management_net_ac_value(totals, 'Gojek_Net', 'Gojek_Mutation')

    def _get_grabfood_value(self, totals):
        return mpr_calc.grabfood_value(totals)

    def _get_grabfood_ac_value(self, totals):
        return mpr_calc.grabfood_value(totals, self._is_mpr_brand())

    def _get_grab_ovo_value(self, totals):
        return mpr_calc.grab_ovo_value(totals)

    def _get_grab_ovo_ac_value(self, totals):
        return mpr_calc.grab_ovo_value(totals, self._is_mpr_brand())

    def _get_grab_net_value(self, totals):
        return mpr_calc.grab_net_value(totals)

    @staticmethod
    def _grab_difference(totals):
        payout, mutation = totals.get('Grab_Disbursement'), totals.get('Grab_Mutation')
        return None if payout is None or mutation is None else mutation - payout

    def _grab_difference_total(self):
        differences = (self._grab_difference(totals) for totals in self.data['daily_totals'].values())
        matched = [difference for difference in differences if difference is not None]
        return sum(matched) if matched else None

    def _get_shopee_net_value(self, totals):
        return totals.get('Shopee_Net', 0)

    def _get_shopee_net_ac_value(self, totals):
        return mpr_calc.shopee_sheet_value(totals, 'Shopee', self.data['outlet'].brand)

    def _get_shopeepay_net_value(self, totals):
        return totals.get('ShopeePay_Net', 0)

    def _get_shopeepay_net_ac_value(self, totals):
        return mpr_calc.shopee_sheet_value(totals, 'ShopeePay', self.data['outlet'].brand)

    def _get_grab_net_ac_value(self, totals):
        if self._is_mpr_brand():
            return mpr_calc.mpr_ac_value_for_header(totals, 'Grab_Net')
        if self._uses_food_payment_split():
            return mpr_calc.grab_net_ac_value(totals, self._get_split_grab_commission_rate())

        return mpr_calc.grab_payout_after_commission(totals, mpr_calc.non_mpr_grab_rate(self.data['outlet'].brand))

    def _get_split_grab_commission_rate(self):
        return (mpr_calc.MPR_GRAB_MANAGEMENT_COMMISSION_RATE if self._is_mpr_brand()
                else mpr_calc.non_mpr_grab_rate(self.data['outlet'].brand))

    def _get_split_gojek_commission_rate(self):
        return (self.MPR_COMMISSION_RATE if self._is_mpr_brand()
                else mpr_calc.MANAGEMENT_COMMISSION_RATE)

    def _get_gofood_commission_value(self, totals):
        return self._get_gofood_value(totals) * self._get_split_gojek_commission_rate()

    def _get_gojek_net_mutation_ac_value(self, totals):
        value = self._get_value_with_mutation_fallback(totals, 'Gojek_Mutation', 'Gojek_Net')
        return value * (1 - self._get_split_gojek_commission_rate())

    def _get_gofood_gojek_qris_ac_value(self, totals):
        return (self._get_gofood_value(totals) * (1 - self._get_split_gojek_commission_rate())) + self._get_gojek_qris_value(totals)

    def _get_grabfood_commission_value(self, totals):
        return mpr_calc.grab_payout_commission(totals, self._get_split_grab_commission_rate())

    def _get_grabfood_ovo_ac_value(self, totals):
        return mpr_calc.grab_net_ac_value(totals, self._get_split_grab_commission_rate())

    def _get_standard_net_ac_value(self, totals, net_key):
        if net_key == 'Tiktok_Net':
            return mpr_calc.tiktok_net_ac_value_for_brand(totals, self.data['outlet'].brand)

        if net_key == 'Qpon_Net':
            return mpr_calc.qpon_net_ac_value(totals, net_key)

        if self._uses_mp78_management_ac():
            return mpr_calc.mp78_ac_value_for_header(totals, net_key)

        mutation_key = net_key.replace('_Net', '_Mutation')
        return self._get_mpr_adjusted_value(totals, net_key, mutation_key)

    def _get_tiktok_settlement_time_value(self, totals):
        settlement_times = totals.get('Tiktok_Settlement_Time')
        if not settlement_times:
            return None

        return ', '.join(
            settlement_time.strftime('%Y-%m-%d')
            for settlement_time in sorted(settlement_times)
        )

    def _set_column_widths(self):
        widths = {
            get_column_letter(col): 15
            for col in range(1, self.ws.max_column + 1)
        }
        widths['A'] = 12
        set_column_widths(self.ws, widths)

    def _write_headers(self):
        headers = self._get_headers()
        header_colors = {
            'Date': DATE_FILL, 'GoFood': GOJEK_FILL, 'GO-PAY QRIS': GOJEK_FILL,
            'Gojek Net': GOJEK_FILL,
            'Gojek Difference': DIFFERENCE_FILL, 'GrabFood': GRAB_FILL, 'GrabOVO': GRAB_FILL,
            'Grab Net': GRAB_FILL, 'Grab Net (ac)': GRAB_FILL, 'Grab Pencairan': GRAB_FILL,
            'Grab Difference': DIFFERENCE_FILL,
            'Gojek Net (ac)': GOJEK_FILL, 'Grab Net (ac)': GRAB_FILL,
            'Gofood Commission': GOJEK_FILL, 'Gojek Net Mutation (ac)': GOJEK_FILL,
            'GoFood x QRIS (ac)': GOJEK_FILL, 'Grab Commission': GRAB_FILL,
            'GrabFood x OVO (ac)': GRAB_FILL,
            'Shopee Net (ac)': SHOPEE_FILL, 'ShopeePay Net (ac)': SHOPEEPAY_FILL,
            'Tiktok Net (ac)': TIKTOK_FILL, 'Qpon Net (ac)': TIKTOK_FILL,
            'Webshop Net (ac)': TIKTOK_FILL,
            'Shopee Net': SHOPEE_FILL, 'Shopee Difference': DIFFERENCE_FILL,
            'ShopeePay Net': SHOPEEPAY_FILL, 'ShopeePay Difference': DIFFERENCE_FILL,
            'Tiktok Net': TIKTOK_FILL, 'Tiktok Pencairan': TIKTOK_FILL, 'Tiktok Settlement Time': TIKTOK_FILL,
            'Qpon Net': TIKTOK_FILL, 'Qpon Difference': DIFFERENCE_FILL,
            'Webshop Net': TIKTOK_FILL,
            'Maxim Net': TIKTOK_FILL,
            'UV': PatternFill(start_color='35F0F0', end_color='35F0F0', fill_type='solid'),
            'Cash Income (Admin)': CASH_FILL, 'Cash Expense (Admin)': CASH_FILL, 'Sisa Cash (Admin)': CASH_FILL
        }

        for col, header in enumerate(headers, 1):
            cell = self.ws.cell(row=5, column=col)
            cell.value = header
            cell.font = HEADER_FONT
            cell.fill = header_colors.get(header, YELLOW_FILL)
            cell.alignment = CENTER_ALIGN

    def _write_data(self):
        headers = self._get_headers()
        all_dates = self.data['all_dates']
        daily_totals = self.data['daily_totals']
        minusan_by_date = self.data['minusan_by_date']
        current_row = 6
        header_value_map = self._get_daily_value_map()

        for date in all_dates:
            totals = daily_totals.get(date, {})
            minusan_total = minusan_by_date.get(date, 0)
            row_data = [
                header_value_map[header](totals, date, minusan_total) if header in header_value_map else None
                for header in headers
            ]

            for col, value in enumerate(row_data, 1):
                cell = self.ws.cell(row=current_row, column=col, value=value)
                if isinstance(value, (int, float)) and col > 1:
                    cell.number_format = '#,##0'

                if headers[col-1].endswith(' Mutation'):
                    cell.fill = EMPTY_MUTATION_FILL if value is None else YELLOW_FILL

                if headers[col-1].endswith(' Difference'):
                    self._format_difference(cell, highlight=True)
            current_row += 1

    @staticmethod
    def _format_difference(cell, *, highlight=False):
        if cell.value is None:
            return
        displayed = Decimal(str(cell.value)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
        if not displayed:
            cell.number_format = '#,##0;#,##0;0'  # Suppress the minus sign on a rounded zero.
            return
        places = max(0, -displayed.normalize().as_tuple().exponent)
        cell.number_format = '#,##0' + ('.' + '0' * places if places else '')
        if highlight:
            color = 'C6EFCE' if displayed > 0 else 'FFC7CE'
            cell.fill = PatternFill(start_color=color, end_color=color, fill_type='solid')

    def _write_grand_total(self):
        headers = self._get_headers()
        grand_totals = self.data['grand_totals']
        all_dates = self.data['all_dates']
        minusan_by_date = self.data['minusan_by_date']
        grand_total_row = self.ws.max_row + 1
        grand_total_value_map = self._get_grand_total_value_map(grand_totals, all_dates, minusan_by_date)

        row_data = [
            grand_total_value_map[header]() if header in grand_total_value_map else None
            for header in headers
        ]

        for col, value in enumerate(row_data, 1):
            cell = self.ws.cell(row=grand_total_row, column=col, value=value)
            cell.font = HEADER_FONT
            cell.fill = YELLOW_FILL
            cell.alignment = CENTER_ALIGN
            if isinstance(value, (int, float)):
                cell.number_format = '#,##0'
            if headers[col-1].endswith(' Difference'):
                self._format_difference(cell)

    def _write_admin_crosscheck_rows(self):
        headers = self._get_headers()
        crosscheck_headers = self._get_admin_crosscheck_headers(headers)
        if not crosscheck_headers:
            return

        grand_totals = self.data['grand_totals']
        all_dates = self.data['all_dates']
        minusan_by_date = self.data['minusan_by_date']
        grand_total_value_map = self._get_grand_total_value_map(grand_totals, all_dates, minusan_by_date)
        label_row = self.ws.max_row + 3
        header_row = label_row + 1
        admin_input_row = header_row + 1
        computed_total_row = header_row + 2

        self.ws.cell(row=label_row, column=1, value='Admin Crosscheck')

        for col, header in enumerate(crosscheck_headers, 1):
            header_cell = self.ws.cell(row=header_row, column=col, value=header)
            header_cell.alignment = CENTER_ALIGN

            input_cell = self.ws.cell(row=admin_input_row, column=col, value=None)
            input_cell.alignment = CENTER_ALIGN

            value = grand_total_value_map[header]() if header in grand_total_value_map else None
            total_cell = self.ws.cell(row=computed_total_row, column=col, value=value)
            total_cell.alignment = CENTER_ALIGN
            if isinstance(value, (int, float)):
                total_cell.number_format = '#,##0'

        for row in self.ws.iter_rows(
            min_row=header_row,
            max_row=computed_total_row,
            min_col=1,
            max_col=len(crosscheck_headers),
        ):
            for cell in row:
                cell.border = THIN_BORDER

    def _get_admin_crosscheck_headers(self, headers):
        return [
            header for header in headers
            if 'Net' in header and '(ac)' not in header and header != 'Sisa Cash (Admin)'
        ]

    def _get_daily_value_map(self):
        return {
            'Date': lambda totals, date, minusan_total: date,
            'GoFood': lambda totals, date, minusan_total: self._get_gofood_value(totals),
            'GO-PAY QRIS': lambda totals, date, minusan_total: self._get_gojek_qris_value(totals),
            'Gojek Net': lambda totals, date, minusan_total: self._get_gojek_net_value(totals),
            'Gojek Mutation': lambda totals, date, minusan_total: totals.get('Gojek_Mutation'),
            'Gojek Net (ac)': lambda totals, date, minusan_total: self._get_gojek_net_ac_value(totals),
            'Gofood Commission': lambda totals, date, minusan_total: self._get_gofood_commission_value(totals),
            'Gojek Net Mutation (ac)': lambda totals, date, minusan_total: self._get_gojek_net_mutation_ac_value(totals),
            'GoFood x QRIS (ac)': lambda totals, date, minusan_total: self._get_gofood_gojek_qris_ac_value(totals),
            'Gojek Difference': lambda totals, date, minusan_total: totals.get('Gojek_Difference', 0),
            'GrabFood': lambda totals, date, minusan_total: self._get_grabfood_value(totals),
            'GrabOVO': lambda totals, date, minusan_total: self._get_grab_ovo_value(totals),
            'Grab Net': lambda totals, date, minusan_total: self._get_grab_net_value(totals),
            'Grab Pencairan': lambda totals, date, minusan_total: totals.get('Grab_Disbursement'),
            'Grab Mutation': lambda totals, date, minusan_total: totals.get('Grab_Mutation'),
            'Grab Difference': lambda totals, date, minusan_total: self._grab_difference(totals),
            'Grab Net (ac)': lambda totals, date, minusan_total: self._get_grab_net_ac_value(totals),
            'Grab Commission': lambda totals, date, minusan_total: self._get_grabfood_commission_value(totals),
            'GrabFood x OVO (ac)': lambda totals, date, minusan_total: self._get_grabfood_ovo_ac_value(totals),
            'Shopee Net': lambda totals, date, minusan_total: self._get_shopee_net_value(totals),
            'Shopee Mutation': lambda totals, date, minusan_total: totals.get('Shopee_Mutation'),
            'Shopee Net (ac)': lambda totals, date, minusan_total: self._get_shopee_net_ac_value(totals),
            'Shopee Difference': lambda totals, date, minusan_total: totals.get('Shopee_Difference', 0),
            'ShopeePay Net': lambda totals, date, minusan_total: self._get_shopeepay_net_value(totals),
            'ShopeePay Mutation': lambda totals, date, minusan_total: totals.get('ShopeePay_Mutation'),
            'ShopeePay Net (ac)': lambda totals, date, minusan_total: self._get_shopeepay_net_ac_value(totals),
            'ShopeePay Difference': lambda totals, date, minusan_total: totals.get('ShopeePay_Difference', 0),
            'Tiktok Net': lambda totals, date, minusan_total: totals.get('Tiktok_Net', 0),
            'Tiktok Pencairan': lambda totals, date, minusan_total: totals.get('Tiktok_Disbursement'),
            'Tiktok Settlement Time': lambda totals, date, minusan_total: self._get_tiktok_settlement_time_value(totals),
            'Tiktok Net (ac)': lambda totals, date, minusan_total: self._get_standard_net_ac_value(totals, 'Tiktok_Net'),
            'Qpon Net': lambda totals, date, minusan_total: totals.get('Qpon_Net', 0),
            'Qpon Mutation': lambda totals, date, minusan_total: totals.get('Qpon_Mutation'),
            'Qpon Difference': lambda totals, date, minusan_total: totals.get('Qpon_Difference'),
            'Qpon Net (ac)': lambda totals, date, minusan_total: self._get_standard_net_ac_value(totals, 'Qpon_Net'),
            'Webshop Net': lambda totals, date, minusan_total: totals.get('Webshop_Net', 0),
            'Maxim Net': lambda totals, date, minusan_total: totals.get('Maxim_Net', 0),
            'Webshop Net (ac)': lambda totals, date, minusan_total: self._get_standard_net_ac_value(totals, 'Webshop_Net'),
            'UV': lambda totals, date, minusan_total: totals.get('UV', 0),
            'Cash Income (Admin)': lambda totals, date, minusan_total: totals.get('Cash_Income', 0),
            'Cash Expense (Admin)': lambda totals, date, minusan_total: totals.get('Cash_Expense', 0),
            'Sisa Cash (Admin)': lambda totals, date, minusan_total: totals.get('Cash_Income', 0) - totals.get('Cash_Expense', 0),
            'Minusan (Mutasi)': lambda totals, date, minusan_total: minusan_total,
        }

    def _get_grand_total_value_map(self, grand_totals, all_dates, minusan_by_date):
        return {
            'Date': lambda: 'Grand Total',
            'GoFood': lambda: self._get_gofood_value(grand_totals),
            'GO-PAY QRIS': lambda: self._get_gojek_qris_value(grand_totals),
            'Gojek Net': lambda: self._get_gojek_net_value(grand_totals),
            'Gojek Mutation': lambda: grand_totals.get('Gojek_Mutation', 0),
            'Gojek Net (ac)': lambda: self._get_gojek_net_ac_value(grand_totals),
            'Gofood Commission': lambda: self._get_gofood_commission_value(grand_totals),
            'Gojek Net Mutation (ac)': lambda: self._get_gojek_net_mutation_ac_value(grand_totals),
            'GoFood x QRIS (ac)': lambda: self._get_gofood_gojek_qris_ac_value(grand_totals),
            'Gojek Difference': lambda: grand_totals.get('Gojek_Difference', 0),
            'GrabFood': lambda: self._get_grabfood_value(grand_totals),
            'GrabOVO': lambda: self._get_grab_ovo_value(grand_totals),
            'Grab Net': lambda: self._get_grab_net_value(grand_totals),
            'Grab Pencairan': lambda: grand_totals.get('Grab_Disbursement'),
            'Grab Mutation': lambda: grand_totals.get('Grab_Mutation'),
            'Grab Difference': self._grab_difference_total,
            'Grab Net (ac)': lambda: self._get_grab_net_ac_value(grand_totals),
            'Grab Commission': lambda: self._get_grabfood_commission_value(grand_totals),
            'GrabFood x OVO (ac)': lambda: self._get_grabfood_ovo_ac_value(grand_totals),
            'Shopee Net': lambda: self._get_shopee_net_value(grand_totals),
            'Shopee Mutation': lambda: grand_totals.get('Shopee_Mutation', 0),
            'Shopee Net (ac)': lambda: self._get_shopee_net_ac_value(grand_totals),
            'Shopee Difference': lambda: grand_totals.get('Shopee_Difference', 0),
            'ShopeePay Net': lambda: self._get_shopeepay_net_value(grand_totals),
            'ShopeePay Mutation': lambda: grand_totals.get('ShopeePay_Mutation', 0),
            'ShopeePay Net (ac)': lambda: self._get_shopeepay_net_ac_value(grand_totals),
            'ShopeePay Difference': lambda: grand_totals.get('ShopeePay_Difference', 0),
            'Tiktok Net': lambda: grand_totals.get('Tiktok_Net', 0),
            'Tiktok Pencairan': lambda: grand_totals.get('Tiktok_Disbursement'),
            'Tiktok Settlement Time': lambda: None,
            'Tiktok Net (ac)': lambda: self._get_standard_net_ac_value(grand_totals, 'Tiktok_Net'),
            'Qpon Net': lambda: grand_totals.get('Qpon_Net', 0),
            'Qpon Mutation': lambda: grand_totals.get('Qpon_Mutation', 0),
            'Qpon Difference': lambda: grand_totals.get('Qpon_Difference', 0),
            'Qpon Net (ac)': lambda: self._get_standard_net_ac_value(grand_totals, 'Qpon_Net'),
            'Webshop Net': lambda: grand_totals.get('Webshop_Net', 0),
            'Maxim Net': lambda: grand_totals.get('Maxim_Net', 0),
            'Webshop Net (ac)': lambda: self._get_standard_net_ac_value(grand_totals, 'Webshop_Net'),
            'UV': lambda: grand_totals.get('UV', 0),
            'Cash Income (Admin)': lambda: grand_totals.get('Cash_Income', 0),
            'Cash Expense (Admin)': lambda: grand_totals.get('Cash_Expense', 0),
            'Sisa Cash (Admin)': lambda: grand_totals.get('Cash_Difference', 0),
            'Minusan (Mutasi)': lambda: sum(minusan_by_date.get(date, 0) for date in all_dates),
        }

    def build_preview(self):
        headers = self._get_headers()
        daily_value_map = self._get_daily_value_map()
        rows = []

        for date in self.data['all_dates']:
            totals = self.data['daily_totals'].get(date, {})
            minusan_total = self.data['minusan_by_date'].get(date, 0)
            rows.append([
                self._serialize_preview_value(daily_value_map[header](totals, date, minusan_total))
                if header in daily_value_map else None
                for header in headers
            ])

        grand_total_map = self._get_grand_total_value_map(
            self.data['grand_totals'],
            self.data['all_dates'],
            self.data['minusan_by_date'],
        )
        totals = {
            header: self._serialize_preview_value(grand_total_map[header]())
            for header in headers
            if header in grand_total_map
        }

        return {
            'key': 'daily',
            'title': self.sheet_name,
            'columns': headers,
            'rows': rows,
            'totals': totals,
        }

    def _serialize_preview_value(self, value):
        if hasattr(value, 'isoformat'):
            return value.isoformat()
        return value
