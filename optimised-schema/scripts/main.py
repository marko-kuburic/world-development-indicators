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
        
        # Convert to documents
        country_docs = []
        for _, row in countries.iterrows():
            # Skip aggregate groups - must have valid region AND income_group
            region_val = row['Region']
            income_val = row['Income Group']
            
            # Check for missing/empty values (NaN, None, empty string)
            if region_val is None or (isinstance(region_val, float) and pd.isna(region_val)) or str(region_val).strip() in ('', 'nan', 'NaN', 'NULL'):
                continue
            if income_val is None or (isinstance(income_val, float) and pd.isna(income_val)) or str(income_val).strip() in ('', 'nan', 'NaN', 'NULL'):
                continue
            
            country_docs.append({
                'country_code': row['Country Code'],
                'country_name': row['Country Name'],
                'region': str(region_val).strip(),
                'income_group': str(income_val).strip()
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
        """Create a performance comparison chart showing unoptimized vs optimized query times"""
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
                            opt_time = opt_file_data[query_name].get('executionTimeMillis', 0) / 1000
                            speedup = improv_file_data.get(query_name, {}).get('speedup_factor', 1)
                            
                            unopt_times.append(unopt_time)
                            opt_times.append(opt_time)
                            speedup_factors.append(speedup)
                            
                            # Create display name
                            display_name = f"{file_name.replace('_', ' ')}\n{query_name.replace('_', ' ')}"
                            if len(display_name) > 25:
                                display_name = f"{query_name.replace('_', ' ')}"
                            query_names.append(display_name)
            
            if not query_names:
                print("⚠️  No valid performance data found. Skipping chart generation.")
                return
            
            # Set up the plot style
            plt.style.use('default')
            sns.set_palette("husl")
            
            # Create figure and axis
            fig, ax = plt.subplots(figsize=(14, 8))
            
            # Set positions for bars
            x = range(len(query_names))
            width = 0.35
            
            # Create bars with nice colors
            bars1 = ax.bar([i - width/2 for i in x], unopt_times, width, 
                          label='Unoptimized', color='#FF6B6B', alpha=0.8, edgecolor='darkred', linewidth=1)
            bars2 = ax.bar([i + width/2 for i in x], opt_times, width, 
                          label='Optimized', color='#4ECDC4', alpha=0.8, edgecolor='darkgreen', linewidth=1)
            
            # Customize the chart
            ax.set_xlabel('Query', fontsize=14, fontweight='bold')
            ax.set_ylabel('Execution Time (seconds)', fontsize=14, fontweight='bold')
            ax.set_title('MongoDB Query Performance Comparison\nUnoptimized vs Optimized Execution Times', 
                        fontsize=16, fontweight='bold', pad=20)
            ax.set_xticks(x)
            ax.set_xticklabels(query_names, rotation=45, ha='right', fontsize=10)
            ax.legend(fontsize=12, loc='upper right')
            
            # Add value labels on bars
            def add_value_labels(bars, times, speedups=None):
                for i, (bar, time) in enumerate(zip(bars, times)):
                    height = bar.get_height()
                    if height > 0:
                        if time >= 0.01:
                            label = f'{time:.2f}s'
                        else:
                            label = f'{time*1000:.0f}ms'
                        
                        # Add speedup info for optimized bars
                        if speedups and i < len(speedups):
                            label += f'\n({speedups[i]:.0f}x faster)'
                        
                        ax.annotate(label,
                                   xy=(bar.get_x() + bar.get_width() / 2, height),
                                   xytext=(0, 3),  # 3 points vertical offset
                                   textcoords="offset points",
                                   ha='center', va='bottom',
                                   fontsize=9, fontweight='bold')
            
            add_value_labels(bars1, unopt_times)
            add_value_labels(bars2, opt_times, speedup_factors)
            
            # Add grid for better readability
            ax.grid(True, alpha=0.3, axis='y', linestyle='--')
            ax.set_axisbelow(True)
            
            # Calculate and display overall improvement
            total_unopt = sum(unopt_times)
            total_opt = sum(opt_times)
            avg_speedup = sum(speedup_factors) / len(speedup_factors) if speedup_factors else 1
            
            if total_opt > 0:
                overall_speedup = total_unopt / total_opt
                improvement = ((total_unopt - total_opt) / total_unopt) * 100
                
                # Add improvement text box
                textstr = (f'Overall Performance:\n'
                          f'• Total Speedup: {overall_speedup:.1f}x\n'
                          f'• Avg Speedup: {avg_speedup:.1f}x\n'
                          f'• Time Reduction: {improvement:.1f}%')
                
                props = dict(boxstyle='round,pad=0.5', facecolor='lightblue', alpha=0.8, edgecolor='navy')
                ax.text(0.02, 0.98, textstr, transform=ax.transAxes, fontsize=11,
                       verticalalignment='top', bbox=props, fontweight='bold')
            
            # Adjust layout to prevent label cutoff
            plt.tight_layout()
            
            # Save the chart
            chart_path = self.optimized_folder / 'performance_chart.png'
            plt.savefig(chart_path, dpi=300, bbox_inches='tight', 
                       facecolor='white', edgecolor='none')
            
            # Also save as PDF
            pdf_path = self.optimized_folder / 'performance_chart.pdf'
            plt.savefig(pdf_path, bbox_inches='tight', 
                       facecolor='white', edgecolor='none')
            
            print(f"\n📊 Performance chart created successfully!")
            print(f"   📈 PNG: {chart_path}")
            print(f"   📋 PDF: {pdf_path}")
            print(f"   🚀 Average speedup: {avg_speedup:.1f}x faster")
            
            # Show the plot (this will open in a new window)
            plt.show()
            
        except Exception as e:
            print(f"❌ Error creating performance chart: {e}")
        finally:
            plt.close()
    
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