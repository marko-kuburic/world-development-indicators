#!/usr/bin/env python3
"""
Simple Optimization Pipeline for World Development Indicators

1. Load data using initial schema approach
2. Run unoptimized queries from initial-schema folder
3. Create optimized indexes
4. Run optimized queries from optimised-schema folder
5. Compare performance
"""

import os
import sys
import json
import re
import pandas as pd
from pathlib import Path
from datetime import datetime
from pymongo import MongoClient
import matplotlib.pyplot as plt
import seaborn as sns

ROOT = Path(__file__).resolve().parents[2]

class SimpleOptimizationPipeline:
    def __init__(self, mongo_uri='mongodb://mongo:27017/'):
        self.client = MongoClient(mongo_uri)
        self.db = self.client['wdi_optimized']
        self.optimized_folder = ROOT / 'optimised-schema'
        self.results = {
            'unoptimized': {},
            'optimized': {},
            'improvements': {}
        }
    
    def load_data_simple(self):
        """Load data using simple initial schema approach"""
        print("🔄 Loading WDI data using simple approach...")
        
        # Clear existing data
        self.db.countries.delete_many({})
        self.db.indicators.delete_many({})
        
        # 1) Load countries
        print("📊 Loading countries...")
        dc = pd.read_csv(ROOT / "data" / "WDICountry.csv")
        
        name_col = next((c for c in dc.columns if c.lower() in
                        ["country name","short name","long name","table name"]), "Country Name")
        
        countries = dc[["Country Code", name_col, "Region", "Income Group"]].rename(
            columns={name_col: "Country Name"}
        ).drop_duplicates()
        
        # Convert to documents - STRICT FILTERING (original approach)
        country_docs = []
        for _, row in countries.iterrows():
            # Only include countries with valid region and income group
            if pd.notna(row['Region']) and pd.notna(row['Income Group']):
                country_docs.append({
                    'country_code': row['Country Code'],
                    'country_name': row['Country Name'],
                    'region': row['Region'],
                    'income_group': row['Income Group']
                })
        
        if country_docs:
            self.db.countries.insert_many(country_docs)
            print(f"✅ Loaded {len(country_docs)} countries")
        
        # Get valid country codes for filtering indicators
        valid_country_codes = set([doc['country_code'] for doc in country_docs])
        print(f"📊 Valid country codes: {len(valid_country_codes)}")
        
        # 2) Load indicators
        print("📊 Loading indicators...")
        df = pd.read_csv(ROOT / "data" / "WDICSV.csv")
        
        # Filter to only include valid countries (exclude aggregates)
        df = df[df['Country Code'].isin(valid_country_codes)]
        print(f"📊 Filtered to {len(df)} rows for valid countries")
        
        # Detect year columns 1960-2018
        year_cols = [c for c in df.columns if re.fullmatch(r"\d{4}", str(c)) and 1960 <= int(c) <= 2018]
        
        id_cols = ["Country Name", "Country Code", "Indicator Name", "Indicator Code"]
        long_df = df.melt(id_vars=id_cols, value_vars=year_cols,
                         var_name="Year", value_name="Value")
        
        # Clean data
        long_df = long_df.dropna(subset=["Value"])
        long_df["Year"] = long_df["Year"].astype(int)
        long_df["Value"] = pd.to_numeric(long_df["Value"], errors="coerce")
        long_df = long_df.dropna(subset=["Value"])
        
        # Process data in chunks to show immediate progress
        print(f"📊 Processing {len(long_df)} indicator records in chunks...")
        
        batch_size = 10000
        total_inserted = 0
        
        # Process data in chunks to show immediate progress
        for i in range(0, len(long_df), batch_size):
            chunk = long_df.iloc[i:i + batch_size]
            
            # Convert chunk to documents
            chunk_docs = chunk.rename(columns={
                'Country Code': 'country_code',
                'Country Name': 'country_name', 
                'Indicator Name': 'indicator_name',
                'Indicator Code': 'indicator_code',
                'Year': 'year',
                'Value': 'value'
            }).to_dict('records')
            
            # Insert batch
            self.db.indicators.insert_many(chunk_docs)
            total_inserted += len(chunk_docs)
            
            # Show progress immediately
            progress = (i + len(chunk_docs)) / len(long_df) * 100
            print(f"📊 Processed chunk of {len(chunk_docs)} indicators (total: {total_inserted}/{len(long_df)} - {progress:.1f}%)")
        
        print(f"✅ Data loading complete: {total_inserted} indicators")
        return total_inserted
    
    def create_indexes(self):
        """Create optimized indexes"""
        print("🔧 Creating optimized indexes...")
        
        try:
            # Drop existing indexes (except _id)
            for collection_name in ['indicators', 'countries']:
                collection = self.db[collection_name]
                indexes = collection.list_indexes()
                for index in indexes:
                    if index['name'] != '_id_':
                        collection.drop_index(index['name'])
            
            # Create optimized indexes for indicators
            indicators = self.db.indicators
            
            # Primary compound indexes
            indicators.create_index([
                ("indicator_code", 1),
                ("year", 1),
                ("country_code", 1)
            ], name="indicator_year_country", background=True)
            
            indicators.create_index([
                ("country_code", 1),
                ("indicator_code", 1),
                ("year", 1)
            ], name="country_indicator_year", background=True)
            
            indicators.create_index([
                ("year", 1),
                ("indicator_code", 1)
            ], name="year_indicator", background=True)
            
            # Single field indexes
            indicators.create_index("indicator_code", name="indicator_code", background=True)
            indicators.create_index("country_code", name="country_code", background=True)
            indicators.create_index("year", name="year", background=True)
            
            # Countries indexes
            countries = self.db.countries
            countries.create_index("country_code", name="country_code", background=True)
            countries.create_index("region", name="region", background=True)
            countries.create_index("income_group", name="income_group", background=True)
            
            print("✅ Optimized indexes created successfully")
            
        except Exception as e:
            print(f"❌ Error creating indexes: {e}")
            raise
    
    def run_queries(self, query_folder, test_name):
        """Run queries from specified folder and measure performance"""
        print(f"🧪 Running {test_name} queries...")
        
        results = {}
        query_results = {}  # Store actual query results
        
        for query_file in ['IN_25_2021.js']:
            query_path = ROOT / query_folder / "queries" / query_file
            if not query_path.exists():
                print(f"❌ Query file not found: {query_path}")
                continue
            
            print(f"  📁 {query_file}")
            
            with open(query_path, 'r') as f:
                content = f.read()
            
            # Extract aggregation pipelines
            agg_re = re.compile(r'aggregate\(\s*(\[.*?\])\s*\)', re.DOTALL)
            matches = agg_re.findall(content)
            
            if not matches:
                print(f"    ❌ No aggregation pipelines found")
                continue
            
            file_results = {}
            file_query_results = {}
            
            for i, match in enumerate(matches, start=1):
                try:
                    # Convert JS to JSON
                    js_text = self.js_to_json(match)
                    pipeline = json.loads(js_text)
                    
                    # Run explain
                    cmd = {"aggregate": "indicators", "pipeline": pipeline, "cursor": {}}
                    explain = self.db.command("explain", cmd, verbosity='executionStats')
                    
                    # Extract stats
                    stats = self.extract_execution_stats(explain)
                    
                    file_results[f"query_{i}"] = {
                        'totalDocsExamined': stats.get('totalDocsExamined', 0),
                        'executionTimeMillis': stats.get('executionTimeMillis', 0),
                        'indexUsed': stats.get('indexUsed', False)
                    }
                    
                    # Run actual query to get results
                    try:
                        actual_results = list(self.db.indicators.aggregate(pipeline))
                        file_query_results[f"query_{i}"] = actual_results
                        print(f"    Query {i}: {stats.get('totalDocsExamined', 0):,} docs, {stats.get('executionTimeMillis', 0)}ms, {len(actual_results)} results")
                    except Exception as result_error:
                        print(f"    Query {i}: {stats.get('totalDocsExamined', 0):,} docs, {stats.get('executionTimeMillis', 0)}ms, ERROR: {result_error}")
                        file_query_results[f"query_{i}"] = {'error': str(result_error)}
                    
                except Exception as e:
                    print(f"    ❌ Error running query {i}: {e}")
                    file_results[f"query_{i}"] = {'error': str(e)}
                    file_query_results[f"query_{i}"] = {'error': str(e)}
            
            results[query_file.replace('.js', '')] = file_results
            query_results[query_file.replace('.js', '')] = file_query_results
        
        # Save query results to files
        self.save_query_results(query_results, test_name)
        
        return results
    
    def save_query_results(self, query_results, test_name):
        """Save actual query results to JSON files for comparison"""
        results_dir = ROOT / "optimised-schema" / "query_results"
        results_dir.mkdir(exist_ok=True)
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        for file_name, queries in query_results.items():
            output_file = results_dir / f"{file_name}_{test_name}_{timestamp}.json"
            
            # Convert ObjectId to string for JSON serialization
            def convert_for_json(obj):
                if isinstance(obj, dict):
                    return {k: convert_for_json(v) for k, v in obj.items()}
                elif isinstance(obj, list):
                    return [convert_for_json(item) for item in obj]
                elif hasattr(obj, '__dict__'):
                    return str(obj)  # Convert ObjectId and other MongoDB types
                else:
                    return obj
            
            serializable_results = convert_for_json(queries)
            
            with open(output_file, 'w') as f:
                json.dump(serializable_results, f, indent=2, default=str)
            
            print(f"💾 Query results saved to: {output_file}")
    
    def js_to_json(self, js_text):
        """Convert JS to JSON"""
        # Remove comments
        js_text = re.sub(r'//.*', '', js_text)
        js_text = re.sub(r'/\*.*?\*/', '', js_text, flags=re.DOTALL)
        
        # Quote unquoted keys
        def _quote_keys(match):
            prefix = match.group(1)
            key = match.group(2)
            return f'{prefix}"{key}":'
        
        js_text = re.sub(r'([\{,\s])(\$?[_A-Za-z][_A-Za-z0-9]*)\s*:', _quote_keys, js_text)
        js_text = js_text.replace("'", '"')
        
        return js_text
    
    def extract_execution_stats(self, explain):
        """Extract execution statistics"""
        def find_stats(obj):
            if isinstance(obj, dict):
                if 'totalDocsExamined' in obj or 'executionTimeMillis' in obj:
                    return obj
                for v in obj.values():
                    res = find_stats(v)
                    if res:
                        return res
            elif isinstance(obj, list):
                for item in obj:
                    res = find_stats(item)
                    if res:
                        return res
            return None
        
        stats = find_stats(explain) or {}
        
        # Check if index was used
        index_used = False
        if 'stages' in explain:
            for stage in explain['stages']:
                stage_data = list(stage.values())[0]
                if isinstance(stage_data, dict) and 'indexName' in stage_data:
                    index_used = True
                    break
        
        return {
            'totalDocsExamined': stats.get('totalDocsExamined', 0),
            'executionTimeMillis': stats.get('executionTimeMillis', 0),
            'indexUsed': index_used
        }
    
    def calculate_improvements(self):
        """Calculate performance improvements"""
        print("📈 Calculating performance improvements...")
        
        improvements = {}
        
        for file_name in ['IN_25_2021', 'IN_5_2021']:
            if file_name in self.results['unoptimized'] and file_name in self.results['optimized']:
                file_improvements = {}
                
                unopt = self.results['unoptimized'][file_name]
                opt = self.results['optimized'][file_name]
                
                for query_key in unopt:
                    if query_key in opt and 'error' not in unopt[query_key] and 'error' not in opt[query_key]:
                        unopt_docs = unopt[query_key]['totalDocsExamined']
                        opt_docs = opt[query_key]['totalDocsExamined']
                        unopt_time = unopt[query_key]['executionTimeMillis']
                        opt_time = opt[query_key]['executionTimeMillis']
                        
                        docs_reduction = ((unopt_docs - opt_docs) / unopt_docs * 100) if unopt_docs > 0 else 0
                        time_improvement = ((unopt_time - opt_time) / unopt_time * 100) if unopt_time > 0 else 0
                        
                        file_improvements[query_key] = {
                            'docs_reduction_percent': round(docs_reduction, 2),
                            'time_improvement_percent': round(time_improvement, 2),
                            'speedup_factor': round(unopt_time / opt_time, 2) if opt_time > 0 else float('inf')
                        }
                
                improvements[file_name] = file_improvements
        
        self.results['improvements'] = improvements
        return improvements
    
    def generate_report(self):
        """Generate performance comparison report"""
        print("\n" + "="*80)
        print("📊 OPTIMIZATION PERFORMANCE REPORT")
        print("="*80)
        
        total_unopt_docs = 0
        total_opt_docs = 0
        total_unopt_time = 0
        total_opt_time = 0
        
        for file_name in ['IN_25_2021', 'IN_5_2021']:
            if file_name in self.results['unoptimized'] and file_name in self.results['optimized']:
                print(f"\n📁 {file_name}")
                print("-" * 50)
                
                unopt = self.results['unoptimized'][file_name]
                opt = self.results['optimized'][file_name]
                
                for query_key in sorted(unopt.keys()):
                    if query_key in opt and 'error' not in unopt[query_key] and 'error' not in opt[query_key]:
                        unopt_docs = unopt[query_key]['totalDocsExamined']
                        opt_docs = opt[query_key]['totalDocsExamined']
                        unopt_time = unopt[query_key]['executionTimeMillis']
                        opt_time = opt[query_key]['executionTimeMillis']
                        
                        total_unopt_docs += unopt_docs
                        total_opt_docs += opt_docs
                        total_unopt_time += unopt_time
                        total_opt_time += opt_time
                        
                        docs_reduction = ((unopt_docs - opt_docs) / unopt_docs * 100) if unopt_docs > 0 else 0
                        time_improvement = ((unopt_time - opt_time) / unopt_time * 100) if unopt_time > 0 else 0
                        speedup = unopt_time / opt_time if opt_time > 0 else float('inf')
                        
                        print(f"  {query_key}:")
                        print(f"    Documents: {unopt_docs:,} → {opt_docs:,} ({docs_reduction:.1f}% reduction)")
                        print(f"    Time: {unopt_time}ms → {opt_time}ms ({time_improvement:.1f}% improvement)")
                        print(f"    Speedup: {speedup:.1f}x faster")
                        print()
        
        # Overall summary
        print("\n" + "="*80)
        print("📈 OVERALL SUMMARY")
        print("="*80)
        
        overall_docs_reduction = ((total_unopt_docs - total_opt_docs) / total_unopt_docs * 100) if total_unopt_docs > 0 else 0
        overall_time_improvement = ((total_unopt_time - total_opt_time) / total_unopt_time * 100) if total_unopt_time > 0 else 0
        overall_speedup = total_unopt_time / total_opt_time if total_opt_time > 0 else float('inf')
        
        print(f"Total Documents Examined:")
        print(f"  Unoptimized: {total_unopt_docs:,}")
        print(f"  Optimized:   {total_opt_docs:,}")
        print(f"  Reduction:   {overall_docs_reduction:.1f}%")
        print()
        print(f"Total Execution Time:")
        print(f"  Unoptimized: {total_unopt_time:,}ms ({total_unopt_time/1000:.1f}s)")
        print(f"  Optimized:   {total_opt_time:,}ms ({total_opt_time/1000:.1f}s)")
        print(f"  Improvement: {overall_time_improvement:.1f}%")
        print(f"  Speedup:     {overall_speedup:.1f}x faster")
        print()
        
        # Save results
        results_file = ROOT / "optimised-schema" / "optimization_results.json"
        with open(results_file, 'w') as f:
            json.dump(self.results, f, indent=2)
        print(f"💾 Results saved to: {results_file}")
    
    def compare_query_results(self):
        """Compare query results between unoptimized and optimized versions"""
        print("\n" + "="*80)
        print("🔍 QUERY RESULTS COMPARISON")
        print("="*80)
        
        results_dir = ROOT / "optimised-schema" / "query_results"
        
        # Find the latest result files
        unopt_files = list(results_dir.glob("*_UNOPTIMIZED_*.json"))
        opt_files = list(results_dir.glob("*_OPTIMIZED_*.json"))
        
        if not unopt_files or not opt_files:
            print("❌ No query result files found!")
            return
        
        # Sort by timestamp to get latest (extract timestamp from filename)
        def extract_timestamp(filename):
            # Extract timestamp from filename like "IN_25_2021_UNOPTIMIZED_20250928_223208.json"
            parts = filename.name.split('_')
            if len(parts) >= 5:
                return parts[-2] + '_' + parts[-1].replace('.json', '')  # 20250928_223208
            return filename.name
        
        unopt_files.sort(key=extract_timestamp, reverse=True)  # Latest first
        opt_files.sort(key=extract_timestamp, reverse=True)    # Latest first
        
        total_matches = 0
        total_queries = 0
        
        # Compare IN_25_2021 results
        in25_unopt = next((f for f in unopt_files if "IN_25_2021" in f.name), None)
        in25_opt = next((f for f in opt_files if "IN_25_2021" in f.name), None)
        
        if in25_unopt and in25_opt:
            matches, total = self._compare_file_results(in25_unopt, in25_opt, "IN_25_2021")
            total_matches += matches
            total_queries += total
        
        # Compare IN_5_2021 results
        in5_unopt = next((f for f in unopt_files if "IN_5_2021" in f.name), None)
        in5_opt = next((f for f in opt_files if "IN_5_2021" in f.name), None)
        
        if in5_unopt and in5_opt:
            matches, total = self._compare_file_results(in5_unopt, in5_opt, "IN_5_2021")
            total_matches += matches
            total_queries += total
        
        print(f"\n{'='*80}")
        print(f"📋 OVERALL SUMMARY: {total_matches}/{total_queries} queries match")
        print(f"Success rate: {(total_matches/total_queries*100):.1f}%")
        print("="*80)
    
    def _compare_file_results(self, unopt_file, opt_file, file_name):
        """Compare results between two files"""
        print(f"\n📊 {file_name} COMPARISON:")
        print(f"   Unoptimized: {unopt_file.name}")
        print(f"   Optimized: {opt_file.name}")
        print("-" * 60)
        
        unopt_results = self._load_json_file(unopt_file)
        opt_results = self._load_json_file(opt_file)
        
        matches = 0
        total = 0
        
        for query_key in unopt_results:
            if query_key in opt_results:
                total += 1
                print(f"\n🔍 {query_key.upper()}:")
                
                unopt_data = unopt_results[query_key]
                opt_data = opt_results[query_key]
                
                # Check exact match first
                if unopt_data == opt_data:
                    print("   ✅ EXACT MATCH")
                    matches += 1
                    continue
                
                # Check normalized match (ignoring order)
                unopt_normalized = self._normalize_for_comparison(unopt_data)
                opt_normalized = self._normalize_for_comparison(opt_data)
                
                if unopt_normalized == opt_normalized:
                    print("   ✅ SAME DATA, DIFFERENT ORDER")
                    matches += 1
                else:
                    print("   ❌ DIFFERENT DATA")
                    print(f"      Unoptimized: {len(unopt_data)} results")
                    print(f"      Optimized: {len(opt_data)} results")
                    
                    # Show first result for debugging
                    if len(unopt_data) > 0:
                        print(f"      Sample unoptimized: {unopt_data[0]}")
                    if len(opt_data) > 0:
                        print(f"      Sample optimized: {opt_data[0]}")
            else:
                print(f"\n❌ {query_key.upper()}: Missing in optimized results")
        
        return matches, total
    
    def _load_json_file(self, file_path):
        """Load JSON file"""
        with open(file_path, 'r') as f:
            return json.load(f)
    
    def _normalize_for_comparison(self, data):
        """Normalize data for comparison by converting to comparable format"""
        if isinstance(data, list):
            normalized_items = [self._normalize_for_comparison(item) for item in data]
            return sorted(normalized_items, key=str)
        elif isinstance(data, dict):
            normalized_dict = {k: self._normalize_for_comparison(v) for k, v in data.items()}
            return dict(sorted(normalized_dict.items()))
        elif isinstance(data, float) and data != data:  # Check for NaN
            return "NaN"
        else:
            return data
    
    def create_performance_chart(self):
        """Create performance comparison charts showing unoptimized vs optimized query performance"""
        try:
            # Load optimization results
            results_file = self.optimized_folder / 'optimization_results.json'
            if not results_file.exists():
                print("⚠️  No optimization results found. Skipping chart generation.")
                return
            
            with open(results_file, 'r') as f:
                results = json.load(f)
            
            # Extract query performance data from the actual structure
            unopt_times = []
            opt_times = []
            unopt_docs = []
            opt_docs = []
            query_names = []
            speedup_factors = []
            
            # Get data from unoptimized and optimized sections
            unoptimized_data = results.get('unoptimized', {})
            optimized_data = results.get('optimized', {})
            improvements_data = results.get('improvements', {})
            
            # Process each file (e.g., IN_25_2021)
            for file_name in unoptimized_data.keys():
                if file_name in optimized_data:
                    unopt_file_data = unoptimized_data[file_name]
                    opt_file_data = optimized_data[file_name]
                    improv_file_data = improvements_data.get(file_name, {})
                    
                    # Process each query in the file
                    for query_name in sorted(unopt_file_data.keys()):
                        if query_name in opt_file_data:
                            unopt_time = unopt_file_data[query_name].get('executionTimeMillis', 0) / 1000  # Convert to seconds
                            opt_time = opt_file_data[query_name].get('executionTimeMillis', 0) / 1000      # Convert to seconds
                            unopt_doc_count = unopt_file_data[query_name].get('totalDocsExamined', 0)
                            opt_doc_count = opt_file_data[query_name].get('totalDocsExamined', 0)
                            speedup = improv_file_data.get(query_name, {}).get('speedup_factor', 1)
                            
                            unopt_times.append(unopt_time)
                            opt_times.append(opt_time)
                            unopt_docs.append(unopt_doc_count)
                            opt_docs.append(opt_doc_count)
                            speedup_factors.append(speedup)
                            
                            # Create display name - Upit 1, Upit 2, etc.
                            query_number = query_name.replace('query_', 'Upit ')
                            query_names.append(query_number)
            
            if not query_names:
                print("⚠️  No valid performance data found. Skipping chart generation.")
                return
            
            # Set up the plot style
            plt.style.use('default')
            
            # Create figure with two subplots
            fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12, 10))
            
            # Colors matching the images
            v1_color = '#87CEEB'  # Light blue for v1 (unoptimized)
            v2_color = '#4682B4'  # Steel blue for v2 (optimized)
            
            # Chart 1: Execution Time
            x = range(len(query_names))
            width = 0.35
            
            bars1_time = ax1.bar([i - width/2 for i in x], unopt_times, width, 
                                label='v1', color=v1_color, alpha=0.8)
            bars2_time = ax1.bar([i + width/2 for i in x], opt_times, width, 
                                label='v2', color=v2_color, alpha=0.8)
            
            ax1.set_xlabel('', fontsize=12)
            ax1.set_ylabel('', fontsize=10)
            ax1.set_title('Vreme trajanja upita u [s]\nIN_25_2021', fontsize=14, fontweight='bold', pad=20)
            ax1.set_xticks(x)
            ax1.set_xticklabels(query_names, fontsize=10)
            ax1.legend(fontsize=10, loc='upper right')
            ax1.grid(True, alpha=0.3, axis='y')
            ax1.set_axisbelow(True)
            
            # Set y-axis limits for time chart
            max_time = max(max(unopt_times), max(opt_times))
            ax1.set_ylim(0, max_time * 1.1)
            
            # Format y-axis to show seconds with 's' suffix
            ax1.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, p: f'{x:.0f}s' if x >= 1 else f'{x:.1f}s'))
            
            # Chart 2: Document Count (using log scale for better visibility)
            bars1_docs = ax2.bar([i - width/2 for i in x], unopt_docs, width, 
                                label='v1', color=v1_color, alpha=0.8)
            bars2_docs = ax2.bar([i + width/2 for i in x], opt_docs, width, 
                                label='v2', color=v2_color, alpha=0.8)
            
            ax2.set_xlabel('', fontsize=12)
            ax2.set_ylabel('', fontsize=10)
            ax2.set_title('Broj dokumenata koji učestvuju u upitima\nIN_25_2021', fontsize=14, fontweight='bold', pad=20)
            ax2.set_xticks(x)
            ax2.set_xticklabels(query_names, fontsize=10)
            ax2.legend(fontsize=10, loc='upper right')
            ax2.grid(True, alpha=0.3, axis='y')
            ax2.set_axisbelow(True)
            ax2.set_yscale('log')  # Use logarithmic scale for better visibility of the huge difference
            
            # Set y-axis limits for document chart  
            max_docs = max(max(unopt_docs), max(opt_docs))
            min_docs = min(opt_docs) if opt_docs and min(opt_docs) > 0 else 1
            ax2.set_ylim(min_docs * 0.5, max_docs * 2)
            
            # Adjust layout
            plt.tight_layout()
            
            # Save the charts
            time_chart_path = self.optimized_folder / 'time_statistics_IN_25_2021.png'
            docs_chart_path = self.optimized_folder / 'document_statistics_IN_25_2021.png'
            
            # Save time chart
            fig_time, ax_time = plt.subplots(figsize=(12, 6))
            bars1_time_solo = ax_time.bar([i - width/2 for i in x], unopt_times, width, 
                                         label='v1', color=v1_color, alpha=0.8)
            bars2_time_solo = ax_time.bar([i + width/2 for i in x], opt_times, width, 
                                         label='v2', color=v2_color, alpha=0.8)
            
            ax_time.set_xlabel('', fontsize=12)
            ax_time.set_ylabel('', fontsize=10)
            ax_time.set_title('Vreme trajanja upita u [s]\nIN_25_2021', fontsize=14, fontweight='bold', pad=20)
            ax_time.set_xticks(x)
            ax_time.set_xticklabels(query_names, fontsize=10)
            ax_time.legend(fontsize=10, loc='upper right')
            ax_time.grid(True, alpha=0.3, axis='y')
            ax_time.set_axisbelow(True)
            ax_time.set_ylim(0, max_time * 1.1)
            
            # Format y-axis to show seconds with 's' suffix
            ax_time.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, p: f'{x:.0f}s' if x >= 1 else f'{x:.1f}s'))
            
            plt.tight_layout()
            plt.savefig(time_chart_path, dpi=300, bbox_inches='tight', 
                       facecolor='white', edgecolor='none')
            plt.close(fig_time)
            
            # Save document chart
            fig_docs, ax_docs = plt.subplots(figsize=(12, 6))
            bars1_docs_solo = ax_docs.bar([i - width/2 for i in x], unopt_docs, width, 
                                         label='v1', color=v1_color, alpha=0.8)
            bars2_docs_solo = ax_docs.bar([i + width/2 for i in x], opt_docs, width, 
                                         label='v2', color=v2_color, alpha=0.8)
            
            ax_docs.set_xlabel('', fontsize=12)
            ax_docs.set_ylabel('', fontsize=10)
            ax_docs.set_title('Broj dokumenata koji učestvuju u upitima\nIN_25_2021', fontsize=14, fontweight='bold', pad=20)
            ax_docs.set_xticks(x)
            ax_docs.set_xticklabels(query_names, fontsize=10)
            ax_docs.legend(fontsize=10, loc='upper right')
            ax_docs.grid(True, alpha=0.3, axis='y')
            ax_docs.set_axisbelow(True)
            ax_docs.set_yscale('log')  # Use logarithmic scale
            ax_docs.set_ylim(min_docs * 0.5, max_docs * 2)
            
            plt.tight_layout()
            plt.savefig(docs_chart_path, dpi=300, bbox_inches='tight', 
                       facecolor='white', edgecolor='none')
            plt.close(fig_docs)
            
            # Calculate overall statistics
            total_unopt_time = sum(unopt_times)
            total_opt_time = sum(opt_times)
            avg_speedup = sum(speedup_factors) / len(speedup_factors) if speedup_factors else 1
            overall_speedup = total_unopt_time / total_opt_time if total_opt_time > 0 else 0
            
            print(f"\n📊 Performance charts created successfully for IN_25_2021!")
            print(f"   ⏱️  Time Statistics: {time_chart_path}")
            print(f"   📊 Document Statistics: {docs_chart_path}")
            print(f"    Overall Speedup: {overall_speedup:.1f}x faster")
            print(f"   📈 Average Speedup: {avg_speedup:.1f}x per query")
            
        except Exception as e:
            print(f"❌ Error creating performance chart: {e}")
            import traceback
            traceback.print_exc()
        finally:
            plt.close('all')
    
    def export_query_results_for_metabase(self):
        """Export query results in format suitable for Metabase visualization"""
        try:
            print("📊 Exporting query results for Metabase visualization...")
            
            # Create metabase_data folder
            metabase_folder = self.optimized_folder / 'metabase_data'
            metabase_folder.mkdir(exist_ok=True)
            
            # Execute optimized queries and save results as CSV for Metabase
            queries = {
                'gdp_by_income_group': {
                    'pipeline': [
                        { "$match": { "indicator_code": "NY.GDP.PCAP.CD", "year": { "$gte": 2000, "$lte": 2018 } } },
                        { "$group": { "_id": { "country_code": "$country_code", "country_name": "$country_name" }, "avg_gdp_per_capita": { "$avg": "$value" } } },
                        { "$lookup": { "from": "countries", "localField": "_id.country_code", "foreignField": "country_code", "as": "country_info" } },
                        { "$unwind": "$country_info" },
                        { "$match": { "country_info.income_group": { "$not": { "$type": "double" } } } },
                        { "$project": { "_id": 0, "country_name": "$_id.country_name", "country_code": "$_id.country_code", "income_group": "$country_info.income_group", "avg_gdp_per_capita": { "$round": ["$avg_gdp_per_capita", 2] } } },
                        { "$sort": { "income_group": 1, "avg_gdp_per_capita": -1 } }
                    ]
                },
                'co2_reduction': {
                    'pipeline': [
                        { "$match": { "indicator_code": "EN.GHG.CO2.PC.CE.AR5", "year": { "$in": [1990, 2018] } } },
                        { "$group": { "_id": { "country_code": "$country_code", "country_name": "$country_name", "year": "$year" }, "value": { "$first": "$value" } } },
                        { "$group": { "_id": { "country_code": "$_id.country_code", "country_name": "$_id.country_name" }, "values": { "$push": { "year": "$_id.year", "value": "$value" } } } },
                        { "$match": { "values": { "$size": 2 } } },
                        { "$project": { "_id": 0, "country_name": "$_id.country_name", "country_code": "$_id.country_code", "co2_1990": { "$arrayElemAt": [{ "$filter": { "input": "$values", "cond": { "$eq": ["$$this.year", 1990] } } }, 0] }, "co2_2018": { "$arrayElemAt": [{ "$filter": { "input": "$values", "cond": { "$eq": ["$$this.year", 2018] } } }, 0] } } },
                        { "$addFields": { "co2_1990_value": "$co2_1990.value", "co2_2018_value": "$co2_2018.value" } },
                        { "$match": { "co2_1990_value": { "$gt": 0 }, "co2_2018_value": { "$ne": None } } },
                        { "$addFields": { "percentage_reduction": { "$multiply": [{ "$divide": [{ "$subtract": ["$co2_1990_value", "$co2_2018_value"] }, "$co2_1990_value"] }, 100] } } },
                        { "$lookup": { "from": "countries", "localField": "country_code", "foreignField": "country_code", "as": "country_info" } },
                        { "$unwind": "$country_info" },
                        { "$project": { "country_name": 1, "region": "$country_info.region", "co2_1990": { "$round": ["$co2_1990_value", 2] }, "co2_2018": { "$round": ["$co2_2018_value", 2] }, "percentage_reduction": { "$round": ["$percentage_reduction", 2] } } },
                        { "$sort": { "percentage_reduction": -1 } }
                    ]
                },
                'life_expectancy': {
                    'pipeline': [
                        { "$match": { "indicator_code": "SP.DYN.LE00.IN" } },
                        { "$group": { "_id": { "country_code": "$country_code", "country_name": "$country_name" }, "max_life_expectancy": { "$max": "$value" } } },
                        { "$sort": { "max_life_expectancy": -1 } },
                        { "$limit": 10 },
                        { "$project": { "_id": 0, "country_name": "$_id.country_name", "max_life_expectancy": { "$round": ["$max_life_expectancy", 2] } } }
                    ]
                },
                'female_labor': {
                    'pipeline': [
                        { "$match": { "indicator_code": "SL.TLF.CACT.FE.ZS", "year": { "$gte": 2000, "$lte": 2018 } } },
                        { "$group": { "_id": { "country_code": "$country_code", "country_name": "$country_name" }, "avg_female_labor": { "$avg": "$value" } } },
                        { "$lookup": { "from": "countries", "localField": "_id.country_code", "foreignField": "country_code", "as": "country_info" } },
                        { "$unwind": "$country_info" },
                        { "$match": { "country_info.region": { "$not": { "$type": "double" } } } },
                        { "$project": { "_id": 0, "country_name": "$_id.country_name", "region": "$country_info.region", "avg_female_labor_participation": { "$round": ["$avg_female_labor", 2] } } },
                        { "$sort": { "region": 1, "avg_female_labor_participation": -1 } }
                    ]
                },
                'gdp_growth': {
                    'pipeline': [
                        { "$match": { "indicator_code": "NY.GDP.MKTP.KD.ZG", "year": { "$gte": 2010, "$lte": 2020 } } },
                        { "$lookup": { "from": "countries", "localField": "country_code", "foreignField": "country_code", "as": "country_info" } },
                        { "$unwind": "$country_info" },
                        { "$match": { "country_info.income_group": { "$not": { "$type": "double" } } } },
                        { "$group": { "_id": { "income_group": "$country_info.income_group", "year": "$year" }, "avg_gdp_growth": { "$avg": "$value" } } },
                        { "$project": { "_id": 0, "income_group": "$_id.income_group", "year": "$_id.year", "avg_gdp_growth": { "$round": ["$avg_gdp_growth", 2] } } },
                        { "$sort": { "year": 1, "income_group": 1 } }
                    ]
                }
            }
            
            # Execute each query and save results
            for query_name, query_info in queries.items():
                print(f"   Executing {query_name}...")
                results = list(self.db.indicators.aggregate(query_info['pipeline']))
                
                if results:
                    # Save as JSON
                    json_path = metabase_folder / f'{query_name}.json'
                    with open(json_path, 'w') as f:
                        json.dump(results, f, indent=2, default=str)
                    
                    # Save as CSV for Metabase
                    csv_path = metabase_folder / f'{query_name}.csv'
                    df = pd.DataFrame(results)
                    df.to_csv(csv_path, index=False)
                    
                    print(f"   ✅ {query_name}: {len(results)} records saved")
                else:
                    print(f"   ⚠️  {query_name}: No results found")
            
            print(f"\n📁 Metabase data exported to: {metabase_folder}")
            print("🔗 Import these CSV files into Metabase for visualization")
            
        except Exception as e:
            print(f"❌ Error exporting data for Metabase: {e}")
            import traceback
            traceback.print_exc()
    
    def run_pipeline(self):
        """Run the complete optimization pipeline"""
        print("🚀 Starting Simple Optimization Pipeline")
        print("="*50)
        
        try:
            # Step 1: Load data
            self.load_data_simple()
            
            # Step 2: Run unoptimized queries
            print("\n" + "="*50)
            self.results['unoptimized'] = self.run_queries('initial-schema', 'UNOPTIMIZED')
            
            # Step 3: Create indexes
            print("\n" + "="*50)
            self.create_indexes()
            
            # Step 4: Run optimized queries
            print("\n" + "="*50)
            self.results['optimized'] = self.run_queries('optimised-schema', 'OPTIMIZED')
            
            # Step 5: Calculate improvements and generate report
            print("\n" + "="*50)
            self.calculate_improvements()
            self.generate_report()
            
            # Step 6: Compare query results
            print("\n" + "="*50)
            self.compare_query_results()
            
            # Step 7: Create performance chart
            print("\n" + "="*50)
            print("📊 Creating performance visualization...")
            self.create_performance_chart()
            
            # Step 8: Export data for Metabase
            print("\n" + "="*50)
            print("📊 Preparing data for Metabase...")
            self.export_query_results_for_metabase()
            
            print("\n✅ Optimization pipeline completed successfully!")
            
        except Exception as e:
            print(f"\n❌ Pipeline failed: {e}")
            raise
        finally:
            self.client.close()

def main():
    import argparse
    parser = argparse.ArgumentParser(description='Run simple optimization pipeline')
    parser.add_argument('--mongo-uri', default='mongodb://mongo:27017/', help='MongoDB connection URI')
    
    args = parser.parse_args()
    
    pipeline = SimpleOptimizationPipeline(args.mongo_uri)
    pipeline.run_pipeline()

if __name__ == '__main__':
    main()