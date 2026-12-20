import importlib.util,json,tempfile,unittest,zipfile,hashlib
from pathlib import Path
SPEC=importlib.util.spec_from_file_location('release_assets',Path(__file__).resolve().parents[1]/'delivery/assets.py')
a=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(a)
class ReleaseAssetsTests(unittest.TestCase):
    def package(self,root):
        p=root/'data.zip';m=root/'manifest.json';b=b'trusted data'
        files=[dict(path='data/a.txt',size=len(b),sha256=hashlib.sha256(b).hexdigest())]
        with zipfile.ZipFile(p,'w') as z:z.writestr('data/a.txt',b);z.writestr('MANIFEST.json',json.dumps(dict(files=files)))
        m.write_text(json.dumps(dict(package_sha256=a.digest(p),files=files)))
        return p,m
    def test_verified_extraction_and_repeat(self):
        with tempfile.TemporaryDirectory() as folder:
            r=Path(folder);p,m=self.package(r);a.unpack(p,m,r/'out');a.unpack(p,m,r/'out')
            self.assertEqual((r/'out/data/a.txt').read_bytes(),b'trusted data')
    def test_tampered_package_rejected_before_extraction(self):
        with tempfile.TemporaryDirectory() as folder:
            r=Path(folder);p,m=self.package(r);p.write_bytes(p.read_bytes()+b'x')
            with self.assertRaisesRegex(ValueError,'SHA-256'):a.unpack(p,m,r/'out')
            self.assertFalse((r/'out').exists())
    def test_changed_existing_extraction_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            r=Path(folder);p,m=self.package(r);a.unpack(p,m,r/'out');f=r/'out/data/a.txt';f.write_text('local change')
            with self.assertRaisesRegex(ValueError,'differs'):a.unpack(p,m,r/'out')
            self.assertEqual(f.read_text(),'local change')
    def test_unsafe_names_rejected(self):
        for name in ('../escape','/absolute','C:/escape','a\\b'):
            with self.subTest(name=name),self.assertRaises(ValueError):a.checked_name(name)
    def test_copy_refuses_different_existing_file(self):
        with tempfile.TemporaryDirectory() as folder:
            r=Path(folder);s=r/'source';d=r/'target';s.write_text('new');d.write_text('keep')
            with self.assertRaises(ValueError):a.copy_identical_or_new(s,d)
            self.assertEqual(d.read_text(),'keep')

    def test_long_model_member_path(self):
        temporary = tempfile.TemporaryDirectory(prefix='bmi-release-long-')
        temporary.name = str(a.native_path(temporary.name))
        with temporary as folder:
            root=Path(folder);p=root/'long.zip';m=root/'manifest.json';name='models/'+('x'*110)+'/'+('y'*110)+'.parquet';b=b'model bytes'
            files=[dict(path=name,size=len(b),sha256=hashlib.sha256(b).hexdigest())]
            with zipfile.ZipFile(p,'w') as z:z.writestr(name,b);z.writestr('MANIFEST.json',json.dumps(dict(files=files)))
            m.write_text(json.dumps(dict(package_sha256=a.digest(p),files=files)))
            a.unpack(p,m,root/'out')
            self.assertEqual((a.native_path(root/'out')/name).read_bytes(),b)
