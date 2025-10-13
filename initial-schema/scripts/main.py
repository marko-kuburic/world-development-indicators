import argparse
import os
from pathlib import Path
import pandas as pd
import itertools

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data"
WDI_COUNTRY_CSV = str(DATA_DIR / "WDICountry.csv")
WDI_CSV = str(DATA_DIR / "WDICSV.csv")


def transform_countries(path):
    df = pd.read_csv(path, dtype=str)
    code_col = next((c for c in df.columns if c.lower().replace(' ', '') in ('countrycode', 'iso3', 'iso')), None)
    name_col = next((c for c in df.columns if c.lower() in ('short name', 'country name', 'long name', 'table name')), None)
    region_col = next((c for c in df.columns if 'region' in c.lower()), None)
    income_col = next((c for c in df.columns if 'income' in c.lower()), None)

    docs = []
    for _, r in df.iterrows():
        code = r.get(code_col) if code_col else None
        if not code or str(code).strip() == '':
            continue
        
        # Get values and check for NaN/empty strings
        region_val = r.get(region_col) if region_col else None
        income_val = r.get(income_col) if income_col else None
        
        # Skip if region or income_group is missing/empty
        # Check for NaN, None, empty string, or 'nan' text
        if region_val is None or (isinstance(region_val, float) and pd.isna(region_val)) or str(region_val).strip() in ('', 'nan', 'NaN', 'NULL'):
            continue
        if income_val is None or (isinstance(income_val, float) and pd.isna(income_val)) or str(income_val).strip() in ('', 'nan', 'NaN', 'NULL'):
            continue
            
        docs.append({
            'country_code': code,
            'country_name': r.get(name_col) if name_col else None,
            'region': str(region_val).strip(),
            'income_group': str(income_val).strip(),
        })
    return docs


def transform_indicators(path, year_start=1960, year_end=2018, sample_size=0, valid_country_codes=None):
    # Stream-transform: read in chunks and yield cleaned docs to avoid loading entire file into memory
    import re
    # read first chunk to detect id and year columns
    chunk_iter = pd.read_csv(path, dtype=str, low_memory=False, chunksize=2000)
    first_chunk = next(chunk_iter)

    country_name_col = next((c for c in first_chunk.columns if c.lower() in ('country name', 'short name', 'table name', 'country')), None)
    country_code_col = next((c for c in first_chunk.columns if c.lower().replace(' ', '') in ('countrycode', 'iso3', 'iso')), None)
    indicator_name_col = next((c for c in first_chunk.columns if c.lower() in ('indicator name', 'indicatorname', 'series name', 'description')), None)
    indicator_code_col = next((c for c in first_chunk.columns if c.lower().replace(' ', '') in ('indicatorcode', 'seriescode', 'seriescode')), None)

    def detect_year_cols(cols):
        yrs = [c for c in cols if c.isdigit() and year_start <= int(c) <= year_end]
        if yrs:
            return yrs
        def clean_year(col):
            m = re.search(r'(19\d{2}|20\d{2})', col)
            return int(m.group(0)) if m else None
        yrs = [c for c in cols if clean_year(c) and year_start <= clean_year(c) <= year_end]
        return yrs

    year_cols = detect_year_cols(first_chunk.columns)
    if not year_cols:
        raise RuntimeError('No year columns found in WDI CSV')

    def process_frame(frame):
        id_vars = [v for v in [country_name_col, country_code_col, indicator_name_col, indicator_code_col] if v]
        
        # Filter to valid countries if list provided
        if valid_country_codes and country_code_col:
            frame = frame[frame[country_code_col].isin(valid_country_codes)]
        
        long = frame.melt(id_vars=id_vars, value_vars=year_cols, var_name='Year', value_name='Value')
        long['Year'] = long['Year'].astype(str).str.extract(r'(19\d{2}|20\d{2})')[0]
        long['Year'] = pd.to_numeric(long['Year'], errors='coerce')
        long['Value'] = long['Value'].astype(str).str.replace(',','')
        long['Value'] = pd.to_numeric(long['Value'], errors='coerce')
        long = long.dropna(subset=['Value', 'Year'])
        for _, r in long.iterrows():
            doc = {
                'country_code': r.get(country_code_col) if country_code_col else None,
                'country_name': r.get(country_name_col) if country_name_col else None,
                'indicator_name': r.get(indicator_name_col) if indicator_name_col else None,
                'indicator_code': r.get(indicator_code_col) if indicator_code_col else None,
                'year': int(r['Year']),
                'value': float(r['Value'])
            }
            if (doc['country_code'] or doc['country_name']) and doc['indicator_code'] and doc['value'] is not None:
                yield doc
            elif doc['value'] is not None and doc['year']:
                yield doc

    # process first chunk
    count = 0
    for d in process_frame(first_chunk):
        yield d
        count += 1
        if sample_size and count >= sample_size:
            return

    # process remaining chunks
    for chunk in chunk_iter:
        for d in process_frame(chunk):
            yield d
            count += 1
            if sample_size and count >= sample_size:
                return


def write_preview_log(countries, indicators, preview=5):
    logs_dir = ROOT / 'logs'
    logs_dir.mkdir(parents=True, exist_ok=True)
    out_lines = []
    out_lines.append('Countries sample:')
    for d in countries[:preview]:
        out_lines.append(str(d))
    out_lines.append('\nIndicators sample (after cleaning):')
    # 'indicators' here is expected to be a list of preview items
    for d in indicators[:preview]:
        out_lines.append(str(d))
    (logs_dir / 'preview.txt').write_text('\n'.join(out_lines))


def parse_args():
    p = argparse.ArgumentParser(description='Transform WDI CSVs to MongoDB-ready documents')
    p.add_argument('--dry-run', action='store_true', help='Do not write to MongoDB')
    p.add_argument('--sample-size', type=int, default=20, help='Limit number of indicator rows to insert (0 = all)')
    p.add_argument('--preview', type=int, default=5, help='Number of sample docs to print')
    p.add_argument('--batch-size', type=int, default=10000, help='MongoDB batch insert size')
    return p.parse_args()


def main():
    args = parse_args()

    print('Loading countries...', flush=True)
    countries = transform_countries(WDI_COUNTRY_CSV)
    print('Countries found:', len(countries), flush=True)

    # Get valid country codes for filtering indicators
    valid_country_codes = set([c['country_code'] for c in countries])
    print(f'Valid country codes: {len(valid_country_codes)}', flush=True)

    print('Loading and transforming indicators (wide->long)...', flush=True)
    # transform_indicators yields a generator to stream results; collect a small
    # preview without exhausting the stream and then continue inserting.
    indicators_iter = transform_indicators(WDI_CSV, sample_size=args.sample_size, valid_country_codes=valid_country_codes)

    # collect preview items
    preview_buf = []
    if args.preview and args.preview > 0:
        for _ in range(args.preview):
            try:
                preview_buf.append(next(indicators_iter))
            except StopIteration:
                break

    print(f'Collected {len(preview_buf)} indicator preview items (streaming).', flush=True)

    print('\n-- Countries sample --', flush=True)
    for d in countries[:args.preview]:
        print(d, flush=True)

    print('\n-- Indicators sample (after cleaning) --', flush=True)
    for d in preview_buf:
        print(d, flush=True)

    # always write preview to logs so it's available after container runs
    write_preview_log(countries, preview_buf, preview=args.preview)

    if args.dry_run:
        print('\nDRY RUN: nothing written to MongoDB', flush=True)
        return

    mongo_uri = os.environ.get('MONGO_URI', 'mongodb://localhost:27017/')
    from pymongo import MongoClient
    client = MongoClient(mongo_uri)
    db = client['wdi']

    print('\nInserting countries...', flush=True)
    db.countries.delete_many({})
    if countries:
        db.countries.insert_many(countries)

    print('Inserting indicators in batches...', flush=True)
    db.indicators.delete_many({})
    batch = []
    total_inserted = 0
    # chain the preview buffer back onto the remaining iterator so we insert
    # all documents (previewed ones first)
    chained = itertools.chain(preview_buf, indicators_iter)
    for doc in chained:
        batch.append(doc)
        if len(batch) >= args.batch_size:
            db.indicators.insert_many(batch)
            total_inserted += len(batch)
            print(f'Inserted batch of {len(batch)} indicators (total so far: {total_inserted})', flush=True)
            batch = []
    if batch:
        db.indicators.insert_many(batch)
        total_inserted += len(batch)
        print(f'Inserted final batch of {len(batch)} indicators (total: {total_inserted})', flush=True)

    print(f'Total indicators inserted: {total_inserted}', flush=True)

    print('Done.', flush=True)


if __name__ == '__main__':
    main()


