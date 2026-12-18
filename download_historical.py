"""Download GDELT 2.0 event exports for a historical UTC date range (inclusive)."""
import argparse
import csv
import io
import json
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
import requests

BASE_URL = 'https://data.gdeltproject.org/gdeltv2/'
ROOT = Path(__file__).resolve().parent


def download(stamp, retries):
    name = stamp + '.export.CSV'
    target = ROOT / 'data' / 'historical' / stamp[:8] / name
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.is_file() and target.stat().st_size > 0:
        return stamp, 'skipped', ''
    temp = target.with_suffix('.CSV.part')
    for attempt in range(1, retries + 1):
        try:
            with requests.get(BASE_URL + name + '.zip', timeout=(15, 90)) as response:
                response.raise_for_status()
                with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                    # Reading the entire member also verifies its ZIP CRC.
                    data = archive.read(name)
            if not data.strip():
                raise ValueError('Empty export')
            first = data.splitlines()[0]
            if len(first.split(b'\t')) != 61:
                raise ValueError('Unexpected column count in first record')
            temp.write_bytes(data)
            temp.replace(target)
            return stamp, 'downloaded', ''
        except (requests.RequestException, OSError, ValueError, zipfile.BadZipFile, KeyError) as exc:
            temp.unlink(missing_ok=True)
            error = str(exc)
            if attempt < retries:
                time.sleep(min(2 ** attempt, 15))
    return stamp, 'failed', error


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--start', default='20261016')
    p.add_argument('--end', default='20261114')
    p.add_argument('--workers', type=int, default=4)
    p.add_argument('--retries', type=int, default=3)
    args = p.parse_args()
    start = datetime.strptime(args.start, '%Y%m%d')
    end = datetime.strptime(args.end, '%Y%m%d')
    if end < start or not 1 <= args.workers <= 8 or args.retries < 1:
        p.error('Require start <= end, 1-8 workers and at least one attempt')
    days = (end - start).days + 1
    stamps = [(start + timedelta(minutes=15*i)).strftime('%Y%m%d%H%M%S') for i in range(days*96)]
    counts = dict(downloaded=0, skipped=0, failed=0)
    failures = []
    started = time.monotonic()
    print(f'UTC dates: {args.start} to {args.end}; expected files: {len(stamps)}; workers: {args.workers}', flush=True)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(download, stamp, args.retries) for stamp in stamps]
        for i, future in enumerate(as_completed(futures), 1):
            stamp, status, error = future.result()
            counts[status] += 1
            if status == 'failed':
                failures.append((stamp, error))
            print(f'[{i}/{len(stamps)}] {status}: {stamp} {error}', flush=True)
    missing = [s for s in stamps if not (f := ROOT / 'data' / 'historical' / s[:8] / (s + '.export.CSV')).is_file() or f.stat().st_size == 0]
    report_dir = ROOT / 'results' / 'historical_download' / f'{args.start}_{args.end}'
    report_dir.mkdir(parents=True, exist_ok=True)
    with (report_dir / 'failed_files.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['timestamp', 'error'])
        writer.writerows(sorted(failures))
    summary = dict(start=args.start, end=args.end, expected=len(stamps), **counts, available=len(stamps)-len(missing), missing=len(missing), elapsed_seconds=round(time.monotonic()-started, 2))
    (report_dir / 'summary.json').write_text(json.dumps(summary, indent=2), encoding='utf-8')
    print('\n--- DOWNLOAD SUMMARY ---\n' + json.dumps(summary, indent=2))
    print('Report:', report_dir)
    return int(bool(missing))


if __name__ == '__main__':
    raise SystemExit(main())
