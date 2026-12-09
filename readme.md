## Superstore Data Warehouse Pipeline

A Python and MySQL project that transforms the Sample Superstore dataset into a dimensional data warehouse.

### Tech Stack
- Python (Pandas)
- MySQL
- MySQL Connector
- Python Dotenv
- MySQL Workbench

### Data Warehouse Schema

The warehouse follows a Star Schema consisting of:

- **Fact_Sales** – Sales transactions and measures.
- **Dim_Customer** – Customer information.
- **Dim_Product** – Product information.
- **Dim_Location** – Geographical information.
- **Dim_Date** – Order and shipping dates.

![Warehouse Schema](Schema.png)

### Data Quality Checks
- Required column validation
- Missing value detection
- Duplicate Row ID detection
- Date validation
- Numeric validation
- Customer consistency
- Foreign key validation
- Fact table validation

The pipeline stops if a quality check fails.

### Execution

Install dependencies:

```bash
pip install -r requirements.txt
```

Configure MySQL credentials in a local `.env` file, then run:

```bash
python main.py
```

### Results

| Metric | Records |
|---|---:|
| Source records | 9,994 |
| Fact sales | 9,994 |
| Customers | 793 |
| Products | 1,894 |
| Locations | 632 |
| Dates | 1,434 |

All quality checks passed during execution. A separate duplicate Row ID test successfully triggered pipeline failure.
