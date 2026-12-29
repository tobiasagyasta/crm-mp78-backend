import csv
import importlib.util
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/tiktok_orders_codes/add_codes.py"
spec = importlib.util.spec_from_file_location("add_tiktok_codes", SCRIPT)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8-sig") as file:
        csv.writer(file).writerows(rows)


def read_csv(path):
    with path.open("r", newline="", encoding="utf-8-sig") as file:
        return list(csv.reader(file))


class TikTokCodesScriptTests(unittest.TestCase):
    def test_fills_raw_report_and_preserves_existing_codes(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "orders.csv"
            destination = Path(folder) / "output.csv"
            rows = [
                ["Total", "42"],
                ["Breakdown", "Item order ID", "Redemption location", "Order source", ""],
                [],
                ["", "123", "  Martabak   MPR, Galaxy ", "STANDARD", ""],
                ["", "124", "Unknown", "STANDARD", ""],
                ["", "125", "Martabak MPR, Galaxy", "STANDARD", "previous-code"],
                ["", "126", "Ambiguous Outlet", "STANDARD", ""],
            ]
            write_csv(source, rows)
            stats = module.fill_report(
                source, destination, {"martabak mpr, galaxy": "mpr-glx"}, {"ambiguous outlet"}
            )
            self.assertEqual(stats, {"filled": 1, "existing": 1, "unmatched": 1, "ambiguous": 1, "manual": 0})
            self.assertEqual(read_csv(source), rows)
            result = read_csv(destination)
            self.assertEqual(result[1][-1], "TikTok Code")
            self.assertEqual(result[3][-1], "mpr-glx")
            self.assertEqual(result[4][-1], "")
            self.assertEqual(result[5][-1], "previous-code")
            self.assertEqual(result[6][-1], "")

    def test_appends_code_column_if_absent(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "orders.csv"
            destination = Path(folder) / "output.csv"
            write_csv(source, [
                ["Breakdown", "Redemption location", "Order source"],
                ["", "Martabak MPR, Galaxy", "STANDARD"],
            ])
            stats = module.fill_report(source, destination, {"martabak mpr, galaxy": "mpr-glx"}, set())
            self.assertEqual(stats["filled"], 1)
            self.assertEqual(read_csv(destination), [
                ["Breakdown", "Redemption location", "Order source", "TikTok Code"],
                ["", "Martabak MPR, Galaxy", "STANDARD", "mpr-glx"],
            ])

    def test_ambiguous_names_are_not_assigned(self):
        outlets = [
            {"outlet_code_tiktok_webshop": code, "outlet_name_gojek": name, "outlet_name_grab": None,
             "outlet_name_webshop": None, "outlet_name_qpon": None}
            for code, name in (("a", "Same"), ("b", "same"))
        ]
        lookup, ambiguous = module.build_lookup(outlets)
        self.assertNotIn("same", lookup)
        self.assertEqual(ambiguous, {"same"})

    def test_rejects_rows_with_data_after_code_column(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "orders.csv"
            destination = Path(folder) / "output.csv"
            write_csv(source, [
                ["Breakdown", "Redemption location", "Order source", "TikTok Code"],
                ["", "Outlet", "STANDARD", "", "unexpected"],
            ])
            with self.assertRaisesRegex(ValueError, "beyond"):
                module.fill_report(source, destination, {"outlet": "code"}, set())
            self.assertFalse(destination.exists())

    def test_review_shows_suggestions_and_manual_code_applies(self):
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            source = folder / "orders.csv"
            review = folder / "matching_review.csv"
            destination = folder / "filled.csv"
            write_csv(source, [
                ["Breakdown", "Redemption location", "Order source"],
                ["", "Galaxy Branch", "STANDARD"],
                ["", "Galaxy Branch", "STANDARD"],
                ["", "Shared Outlet", "STANDARD"],
            ])
            issues = []
            stats = module.fill_report(source, destination, {}, {"shared outlet"}, issues=issues)
            self.assertEqual(stats["unmatched"], 2)
            self.assertEqual(stats["ambiguous"], 1)
            module.write_review(review, issues, {
                "galaxy": ["MP78_GALAXY (mpr-glx)"],
                "shared outlet": ["OUTLET_A (code-a)", "OUTLET_B (code-b)"],
            })
            with review.open(encoding="utf-8-sig", newline="") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["rows"], "2")
            self.assertIn("mpr-glx", rows[0]["possible_matches"])
            self.assertIn("code-b", rows[1]["possible_matches"])
            rows[0]["manual_tiktok_code"] = "mpr-glx"
            rows[1]["manual_tiktok_code"] = "code-b"
            with review.open("w", encoding="utf-8-sig", newline="") as file:
                writer = csv.DictWriter(file, fieldnames=module.REVIEW_HEADERS)
                writer.writeheader()
                writer.writerows(rows)
            manual = module.load_manual_matches(review, {"mpr-glx", "code-b"})
            stats = module.fill_report(source, destination, {}, {"shared outlet"}, manual_matches=manual)
            self.assertEqual(stats["manual"], 3)
            self.assertEqual([row[-1] for row in read_csv(destination)[1:]], ["mpr-glx", "mpr-glx", "code-b"])

    def test_invalid_manual_codes_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            review = Path(folder) / "review.csv"
            write_csv(review, [
                ["redemption_location", "manual_tiktok_code"],
                ["Outlet", "not-in-db"],
            ])
            with self.assertRaisesRegex(ValueError, "invalid outlet code"):
                module.load_manual_matches(review, {"valid-code"})

    def test_folder_scan_ignores_exported_outlet_list(self):
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            report = folder / "orders.csv"
            write_csv(report, [["Breakdown", "Redemption location"], ["", "Outlet"]])
            write_csv(folder / "outlet_tiktok_codes.csv", [
                ["id", "outlet_code"], ["1", "MP78"]
            ])
            self.assertEqual(module.report_files(folder), [report])


if __name__ == "__main__":
    unittest.main()
