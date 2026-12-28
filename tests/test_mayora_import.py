from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from flask import Flask

from app.extensions import db
from app.models.expense_category import ExpenseCategory
from app.models.income_category import IncomeCategory
from app.models.manual_entry import ManualEntry
from app.services.manual_entry_import_service import import_manual_entries_from_mayora_csv_content


DOCS = Path(__file__).resolve().parents[1] / "docs"


class MayoraImportTest(TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config.update(SQLALCHEMY_DATABASE_URI="sqlite://", TESTING=True)
        db.init_app(app)
        self.context = app.app_context()
        self.context.push()
        ExpenseCategory.__table__.create(db.engine)
        IncomeCategory.__table__.create(db.engine)
        ManualEntry.__table__.create(db.engine)
        outlets = {
            name: SimpleNamespace(
                outlet_code=code, brand="MP78", closing_date="26-25"
            )
            for name, code in [
                ("martabak pecenongan 78, survana suter", "SUR"),
                ("martabak pecenongan 78, benhil", "BEN"),
                ("martabak pecenongan 78, wiyung", "WIY"),
                ("martabak pecenongan 78, borobudur", "BOR"),
            ]
        }
        self.outlets = patch(
            "app.services.manual_entry_import_service._load_outlets_by_gojek_name",
            return_value=(outlets, set()),
        )
        self.outlets.start()

    def tearDown(self):
        self.outlets.stop()
        db.session.remove()
        ManualEntry.__table__.drop(db.engine)
        IncomeCategory.__table__.drop(db.engine)
        ExpenseCategory.__table__.drop(db.engine)
        self.context.pop()

    def test_new_sample_uses_tgl_and_skips_empty_products_and_total(self):
        content = (DOCS / "tagihan-mayora-newest.csv").read_text(encoding="utf-8-sig")
        result = import_manual_entries_from_mayora_csv_content(content, date(2026, 12, 28))
        self.assertEqual(result["rows_in_csv"], 14)
        self.assertEqual(result["processed_rows"], 3)
        self.assertEqual(result["skipped_total_rows"], 1)
        self.assertEqual(result["fallback_calendar_ranges"], 0)
        self.assertEqual(result["created_entries"], 6)
        self.assertIn("Martabak pecenongan 78, citra 2", result["missing_outlet_names"])
        entries = ManualEntry.query.all()
        self.assertEqual(
            {(e.outlet_code, e.description, e.amount, e.start_date, e.end_date) for e in entries},
            {
                ("SUR", "Le mineral", Decimal("100914"), date(2026, 12, 3), date(2026, 12, 3)),
                ("BEN", "Le mineral", Decimal("100914"), date(2026, 12, 15), date(2026, 12, 15)),
                ("BEN", "Teh pucuk", Decimal("131403"), date(2026, 12, 15), date(2026, 12, 15)),
                ("WIY", "Le mineral", Decimal("100914"), date(2026, 11, 27), date(2026, 11, 27)),
                ("WIY", "Teh pucuk", Decimal("131403"), date(2026, 11, 27), date(2026, 11, 27)),
                ("WIY", "Kopiko 78", Decimal("168264"), date(2026, 11, 27), date(2026, 11, 27)),
            },
        )
        again = import_manual_entries_from_mayora_csv_content(content, date(2026, 12, 28))
        self.assertEqual(again["created_entries"], 0)
        self.assertEqual(again["skipped_duplicates"], 6)

    def test_old_sample_still_uses_outlet_closing_range(self):
        content = (DOCS / "tagihan_mayora.csv").read_text(encoding="utf-8-sig")
        result = import_manual_entries_from_mayora_csv_content(content, date(2026, 12, 28))
        self.assertEqual(result["created_entries"], 4)
        self.assertEqual(result["skipped_total_rows"], 1)
        self.assertEqual(result["rows_in_csv"], 13)
        self.assertTrue(all(
            entry.start_date == date(2026, 12, 26)
            and entry.end_date == date(2027, 1, 25)
            for entry in ManualEntry.query.all()
        ))

    def test_year_rollover_and_invalid_tgl(self):
        header = ",Tagihan Mayora,,\nTGL,OUTLET NAME (GOJEK),LE MINERAL\n"
        row = '31-Dec,"Martabak Pecenongan 78, Benhil"," 100,914 "\n'
        result = import_manual_entries_from_mayora_csv_content(
            header + row, date(2027, 1, 10)
        )
        self.assertEqual(result["created_entries"], 1)
        self.assertEqual(ManualEntry.query.one().start_date, date(2026, 12, 31))
        for invalid in ["", "31-Feb", "not-a-date"]:
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "TGL.*CSV row 3"):
                    import_manual_entries_from_mayora_csv_content(
                        header + row.replace("31-Dec", invalid), date(2027, 1, 10)
                    )
        self.assertEqual(ManualEntry.query.count(), 1)
