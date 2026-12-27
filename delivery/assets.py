"""Content-addressed release assets. No pickle is loaded before manifest verification."""
import hashlib
import json
import os
import shutil
import stat
import uuid
import zipfile
from pathlib import Path, PurePosixPath


def native_path(path):
    path = Path(path).resolve()
    # Extended Windows paths keep the verified model tree intact in long clone paths.
    if os.name == "nt" and not str(path).startswith("\\\\?\\"):
        return Path("\\\\?\\" + str(path))
    return path


def digest(path):
    value=hashlib.sha256()
    with native_path(path).open('rb') as source:
        for block in iter(lambda:source.read(1024*1024),b''):value.update(block)
    return value.hexdigest()


def checked_name(name):
    path=PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or '\\' in name or ':' in name or not path.parts:
        raise ValueError('Unsafe package member: '+name)
    return path


def verify(package, manifest):
    meta=json.loads(Path(manifest).read_text(encoding='utf-8-sig'))
    if digest(package)!=meta['package_sha256']:raise ValueError('Package SHA-256 mismatch')
    expected={r['path']:r for r in meta['files']}
    with zipfile.ZipFile(package) as source:
        names=source.namelist()
        if len(names)!=len(set(names)) or set(names)!=set(expected)|{'MANIFEST.json'}:
            raise ValueError('Duplicate, missing or unexpected package members')
        inner=json.loads(source.read('MANIFEST.json'))
        if inner['files']!=meta['files']:raise ValueError('Internal/external manifests differ')
        for info in source.infolist():
            checked_name(info.filename)
            if stat.S_ISLNK(info.external_attr>>16):raise ValueError('Symlink in package')
            if info.filename=='MANIFEST.json':continue
            row=expected[info.filename]
            value=hashlib.sha256()
            with source.open(info) as member:
                for block in iter(lambda:member.read(1024*1024),b''):value.update(block)
            if info.file_size!=row['size'] or value.hexdigest()!=row['sha256']:
                raise ValueError('Member SHA-256/size mismatch: '+info.filename)
    return meta


def unpack(package, manifest, destination):
    meta=verify(package,manifest)
    destination=native_path(destination)
    if destination.exists():
        for row in meta['files']:
            path=destination/row['path']
            if not path.is_file() or digest(path)!=row['sha256']:raise ValueError('Existing extraction differs: '+row['path'])
        return meta
    stage=destination.with_name(destination.name+'-staging-'+uuid.uuid4().hex)
    stage.mkdir(parents=True)
    with zipfile.ZipFile(package) as source:
        for info in source.infolist():
            path=stage/str(checked_name(info.filename))
            path.parent.mkdir(parents=True,exist_ok=True)
            with source.open(info) as src,path.open('xb') as out:shutil.copyfileobj(src,out)
    stage.rename(destination)
    return meta


def copy_identical_or_new(source,destination):
    source,destination=Path(source),Path(destination)
    if destination.exists():
        if digest(source)!=digest(destination):raise ValueError('Refusing to replace different file: '+str(destination))
        return
    destination.parent.mkdir(parents=True,exist_ok=True)
    with source.open('rb') as src,destination.open('xb') as out:shutil.copyfileobj(src,out)


def verify_models(root):
    """Every versioned model file must match models/manifest.json before it is loaded."""
    folder=Path(root)/'models';expected=json.loads((folder/'manifest.json').read_text(encoding='utf-8'))['files']
    for name,sha in expected.items():
        if digest(folder/str(checked_name(name)))!=sha:raise ValueError('Tracked model file differs from its manifest: '+name)
    return len(expected)


def install_history(extracted,root):
    for source in (Path(extracted)/'historical').rglob('*'):
        if source.is_file():copy_identical_or_new(source,Path(root)/'data/raw/binance/spot/klines/1m/monthly'/source.relative_to(Path(extracted)/'historical'))
    for archive in (Path(root)/'data/raw/binance/spot/klines/1m/monthly').rglob('*.zip'):
        expected=archive.with_suffix(archive.suffix+'.CHECKSUM').read_text().split()[0].lower()
        if digest(archive)!=expected:raise ValueError('Official archive checksum mismatch')
        with zipfile.ZipFile(archive) as z:
            member=archive.stem+'.csv'
            if z.namelist()!=[member]:raise ValueError('Unexpected official CSV member')
            target=archive.with_suffix('.csv')
            if target.exists():
                h=hashlib.sha256()
                with z.open(member) as src:
                    for b in iter(lambda:src.read(1024*1024),b''):h.update(b)
                if digest(target)!=h.hexdigest():raise ValueError('Existing CSV differs from official ZIP')
            else:
                with z.open(member) as src,target.open('xb') as out:shutil.copyfileobj(src,out)
