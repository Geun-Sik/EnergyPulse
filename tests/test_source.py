import tempfile, pathlib, unittest
from app.source import HEADER, normalise
class SourceTest(unittest.TestCase):
    def fixture(self,rows):
        p=pathlib.Path(self.temp.name)/"source.csv"
        p.write_bytes((",".join(HEADER)+"\n"+"\n".join(rows)).encode("cp949"))
        return p
    def setUp(self):self.temp=tempfile.TemporaryDirectory()
    def tearDown(self):self.temp.cleanup()
    def test_duplicate_and_gap(self):
        r="20260101000000,100,60,70,40,66,10,16";s="20260101001000,100,70,75,30,42,9,12"
        rows,report=normalise(self.fixture([r,r,s]))
        self.assertEqual(len(rows),2);self.assertEqual(report["duplicate_rows"],1);self.assertEqual(report["missing_intervals"],1)
    def test_conflict(self):
        r="20260101000000,100,60,70,40,66,10,16"
        with self.assertRaises(ValueError):normalise(self.fixture([r,r.replace(",60,",",61,")]))
    def test_cadence(self):
        with self.assertRaises(ValueError):normalise(self.fixture(["20260101000200,100,60,70,40,66,10,16"]))
if __name__=="__main__":unittest.main()