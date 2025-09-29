# World Development Indicators (WDI) Database Optimization

This project demonstrates MongoDB query optimization techniques using the World Development Indicators dataset. It compares unoptimized queries (full collection scans) with optimized queries using proper indexing strategies.

## 🚀 Quick Start

### Prerequisites
- Docker and Docker Compose
- Git

### Running the Project

1. **Clone the repository:**
   ```bash
   git clone <repository-url>
   cd world-development-indicators
   ```

2. **Start MongoDB services:**
   ```bash
   docker-compose up -d mongo mongo-express
   ```

3. **Run the optimization pipeline:**
   ```bash
   docker-compose run --rm app python optimised-schema/scripts/main.py
   ```

4. **View results:**
   The pipeline will automatically:
   - Load 7.8M+ indicator records from CSV files
   - Run unoptimized queries (full collection scans)
   - Create optimized indexes
   - Run optimized queries
   - Generate a performance comparison report
   - Save results to `optimised-schema/optimization_results.json`

4. **Access MongoDB (optional):**
   - MongoDB: `localhost:27017`
   - Mongo Express (web UI): `http://localhost:8081`

## 📊 What This Project Does

### Data Loading
- Loads World Development Indicators data from CSV files
- Processes ~7.9 million indicator records
- Creates countries and indicators collections

### Query Optimization Comparison
- **Unoptimized Queries**: Force full collection scans to establish baseline performance
- **Optimized Queries**: Use proper indexing and query structure for maximum efficiency

### Performance Metrics
- Documents examined (reduction from ~7.9M to thousands)
- Execution time (typically 100-3000x speedup)
- Memory usage optimization

## 📁 Project Structure

```
├── data/                          # WDI CSV data files
│   ├── WDICountry.csv            # Country metadata
│   ├── WDICSV.csv               # Main indicator data
│   └── ...
├── initial-schema/               # Unoptimized queries and scripts
│   ├── queries/                 # Truly unoptimized MongoDB queries
│   └── scripts/                 # Data loading and testing scripts
├── optimised-schema/             # Optimized queries and scripts
│   ├── queries/                 # Optimized MongoDB queries
│   ├── scripts/                 # Optimization pipeline
│   └── optimization_results.json # Performance results
├── docker-compose.yml           # Main Docker configuration
├── Dockerfile                   # Application container
└── requirements.txt             # Python dependencies
```

## 🔧 Technical Details

### Query Types Tested
1. **GDP per capita analysis** by income groups
2. **CO2 emissions trends** over time periods
3. **Life expectancy** maximum values
4. **Economic indicators** correlation analysis
5. **Regional development** patterns

### Optimization Techniques
- **Compound Indexes**: `{indicator_code: 1, year: 1, country_code: 1}`
- **Query Structure**: Early filtering with `$match` stages
- **Aggregation Pipelines**: Optimized stage ordering
- **Index Usage**: Leveraging MongoDB's query planner

### Performance Results
Typical improvements:
- **99.9% reduction** in documents examined
- **100-3000x speedup** in execution time
- **Sub-second response** for complex analytical queries

## 🛠️ Development

### Running Individual Components

**Run the complete optimization pipeline:**
```bash
docker-compose run --rm app python optimised-schema/scripts/main.py
```

**Run with sample data (faster testing):**
```bash
docker-compose run --rm app python optimised-schema/scripts/main.py --sample-size 1000
```

**Run from host system (if MongoDB is accessible):**
```bash
python optimised-schema/scripts/main.py --mongo-uri "mongodb://localhost:27017/"
```

### Customizing Queries

1. **Unoptimized queries**: Edit files in `initial-schema/queries/`
2. **Optimized queries**: Edit files in `optimised-schema/queries/`
3. **Add new indicators**: Modify the data loading scripts

### Database Access

**Connect to MongoDB:**
```bash
docker exec -it wdi-mongo mongosh
```

**View collections:**
```javascript
use wdi_optimized
show collections
db.indicators.count()
```

## 📈 Sample Results

```
📊 OPTIMIZATION PERFORMANCE REPORT
================================================================================

📁 IN_25_2021
--------------------------------------------------
  query_1: 7,890,591 → 4,906 docs (99.9% reduction)
          18,100ms → 30ms (603.3x faster)
  
  query_2: 7,890,591 → 502 docs (100.0% reduction)
          39,794ms → 18ms (2,210.8x faster)
  
  query_3: 7,890,591 → 15,601 docs (99.8% reduction)
          11,323ms → 40ms (283.1x faster)

OVERALL: 548.3x speedup, 99.9% document reduction
```

## 🐛 Troubleshooting

**Data loading issues:**
- Ensure CSV files are in the `data/` directory
- Check Docker container logs: `docker-compose logs app`

**Query errors:**
- Verify MongoDB is running: `docker-compose ps`
- Check query syntax in MongoDB shell

**Performance issues:**
- Monitor system resources during data loading
- Adjust batch sizes in loading scripts if needed

## 📝 License

This project is for educational purposes demonstrating MongoDB optimization techniques.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Add your optimizations
4. Submit a pull request

---

**Note**: This project uses the World Development Indicators dataset from the World Bank for educational purposes.