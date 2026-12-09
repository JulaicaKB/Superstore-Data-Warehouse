import pandas as pd
import mysql.connector
import os
import logging
from pathlib import Path
from dotenv import load_dotenv

dirr=Path(__file__).resolve().parent

load_dotenv(dirr/".env")

data_file=dirr/"data"/"Sample-Superstore.csv"
log_file=dirr/"logs"/"pipeline.log"

log_file.parent.mkdir(parents=True, exist_ok=True)

logging.basicConfig(filename=log_file,level=logging.INFO,format="%(asctime)s - %(levelname)s - %(message)s")
con=None
cursor=None

def run_quality_tests(df):
    print("\nRunning data quality tests...")
    required_col=["Row ID", "Order ID", "Order Date", "Ship Date","Customer ID", "Customer Name", "Segment",
        "Country", "City", "State", "Postal Code", "Region","Product ID", "Category", "Sub-Category",
        "Product Name", "Sales", "Quantity", "Discount", "Profit"]
    #Test 1:Required columns
    missing_col=set(required_col) - set(df.columns)

    if missing_col:
        raise ValueError(f"Missing columns: {missing_col}")
    print("PASS: Required columns")

    # Test 2: Missing values
    if df[required_col].isnull().any().any():
        raise ValueError("Missing values detected!")
    print("PASS: Missing value check")

    # Test 3: Duplicate transaction IDs
    if df["Row ID"].duplicated().any():
        raise ValueError("Duplicate Row IDs detected!")
    print("PASS: Duplicate Row ID check")

    # Test 4: Valid dates
    df["Order Date"] = pd.to_datetime(df["Order Date"], errors="coerce")
    df["Ship Date"] = pd.to_datetime(df["Ship Date"], errors="coerce")
    if df["Order Date"].isnull().any() or df["Ship Date"].isnull().any():
        raise ValueError("Invalid dates detected!")
    if (df["Order Date"] > df["Ship Date"]).any():
        raise ValueError("Order date occurs after ship date!")
    print("PASS: Date validation")

    # Test 5: Valid numeric values
    if (df["Quantity"]<= 0).any():
        raise ValueError("Invalid quantity detected!")
    if (df["Sales"]< 0).any():
        raise ValueError("Negative sales detected!")
    if ((df["Discount"] <0) | (df["Discount"] > 1)).any():
        raise ValueError("Invalid discount detected!")
    print("PASS: Numeric validation")

    # Test 6: Customer ID consistency
    customer_conflicts=(df.groupby("Customer ID")[["Customer Name", "Segment"]].nunique().gt(1).any(axis=1))
    if customer_conflicts.any():
        raise ValueError("Conflicting customer details detected!")
    print("PASS: Customer consistency")
    print("All data quality tests passed!")

try:
    #Reading source data
    df=pd.read_csv(data_file)
    #Removimg BOM and whitespace from column names
    df.columns=[col.replace("\ufeff", "").strip()
        for col in df.columns]

    print("Source records:", len(df))
    #Running quality checks BEFORE publishing
    run_quality_tests(df)

    #Customer dimension
    dim_customer=( df[["Customer ID", "Customer Name", "Segment"]].drop_duplicates().sort_values("Customer ID").reset_index(drop=True))
    dim_customer.insert(0, "customer_key",range(1, len(dim_customer) + 1))
    dim_customer=dim_customer.rename(columns={"Customer ID": "customer_id","Customer Name": "customer_name","Segment": "segment"})

    #Product dimension
    product_columns=["Product ID", "Product Name", "Category", "Sub-Category"]

    dim_product=(df[product_columns].drop_duplicates().sort_values(product_columns).reset_index(drop=True))
    dim_product.insert(0, "product_key",range(1, len(dim_product) + 1))
    dim_product=dim_product.rename(columns={"Product ID": "product_id","Product Name": "product_name","Category": "category","Sub-Category": "sub_category"})

    #Location dimension
    location_columns=["Country", "Region", "State", "City", "Postal Code"]

    dim_location=(df[location_columns].drop_duplicates().sort_values(location_columns).reset_index(drop=True))
    dim_location.insert(0, "location_key",range(1, len(dim_location) + 1))
    dim_location=dim_location.rename(columns={"Country": "country","Region": "region","State": "state","City": "city","Postal Code": "postal_code"})

    #Date dimension
    all_dates=pd.concat([df["Order Date"],df["Ship Date"]]).drop_duplicates().sort_values()
    dim_date=pd.DataFrame({"calendar_date": all_dates})
    dim_date["date_key"]=(dim_date["calendar_date"].dt.strftime("%Y%m%d").astype(int))
    dim_date["day"]=dim_date["calendar_date"].dt.day
    dim_date["month"]=dim_date["calendar_date"].dt.month
    dim_date["quarter"]=dim_date["calendar_date"].dt.quarter
    dim_date["year"]=dim_date["calendar_date"].dt.year

    #Building fact table

    fact_sales=df[["Row ID", "Order ID", "Ship Mode","Customer ID", "Product ID", "Product Name",
        "Category", "Sub-Category","Country", "Region", "State", "City", "Postal Code","Order Date", "Ship Date",
        "Sales", "Quantity", "Discount", "Profit"]].copy()

    fact_sales=fact_sales.rename(columns={"Row ID": "row_id","Order ID": "order_id","Ship Mode": "ship_mode",
        "Customer ID": "customer_id","Product ID": "product_id","Product Name": "product_name","Category": "category","Sub-Category": "sub_category",
        "Country": "country","Region": "region","State": "state","City": "city","Postal Code": "postal_code","Order Date": "order_date",
        "Ship Date": "ship_date","Sales": "sales","Quantity": "quantity","Discount": "discount","Profit": "profit"})

    #Adding customer keys
    fact_sales=fact_sales.merge(dim_customer[["customer_id", "customer_key"]],on="customer_id",how="left",validate="many_to_one")

    #Adding product keys
    fact_sales=fact_sales.merge(dim_product[["product_id", "product_name", "category","sub_category", "product_key"]],on=["product_id", "product_name", "category", "sub_category"],how="left",validate="many_to_one")

    #Adding location keys
    fact_sales=fact_sales.merge(dim_location[["country", "region", "state", "city","postal_code", "location_key"]],on=["country", "region", "state", "city", "postal_code"],how="left",validate="many_to_one")

    #Adding order date key
    date_lookup=dim_date[["calendar_date", "date_key"]]
    fact_sales=fact_sales.merge(date_lookup,left_on="order_date",right_on="calendar_date",how="left",validate="many_to_one")
    fact_sales=fact_sales.rename(columns={"date_key": "order_date_key"})
    fact_sales = fact_sales.drop(columns=["calendar_date"])

    #Adding ship date key
    fact_sales=fact_sales.merge(date_lookup,left_on="ship_date",right_on="calendar_date",how="left",validate="many_to_one")
    fact_sales=fact_sales.rename(columns={"date_key": "ship_date_key"})
    fact_sales=fact_sales.drop(columns=["calendar_date"])
    foreign_keys=["customer_key","product_key","location_key","order_date_key","ship_date_key"]
    if fact_sales[foreign_keys].isnull().any().any():
        raise ValueError("Foreign key validation failed!")
    if fact_sales["row_id"].duplicated().any():
        raise ValueError("Duplicate fact records detected!")
    print("PASS: Foreign key validation")
    print("PASS: Fact table validation")

    #Keeping only warehouse fact columns
    fact_sales=fact_sales[["row_id", "order_id", "ship_mode","customer_key", "product_key", "location_key",
        "order_date_key", "ship_date_key","sales", "quantity", "discount", "profit"]]

    con=mysql.connector.connect(host=os.getenv("Db_host"),user=os.getenv("Db_user"),password=os.getenv("Db_PW"))
    cursor=con.cursor()
    cursor.execute("create database if not exists superstore_warehouse")
    cursor.execute("use superstore_warehouse")
    print("MySQL connection established.")

    cursor.execute("""create table if not exists Dim_Customer(customer_key int primary key,customer_id varchar(30) not null,
            customer_name varchar(150),segment varchar(50),unique(customer_id))""")

    cursor.execute("""create table if not exists Dim_Product (product_key int primary key,product_id varchar(50) not null,
            product_name varchar(255) not null,category varchar(100),sub_category varchar(100))""")

    cursor.execute("""create table if not exists Dim_Location (location_key int primary key,country varchar(100),
            region varchar(100),state varchar(100),city varchar(100),postal_code varchar(20))""")

    cursor.execute("""create table if not exists Dim_Date (date_key int primary key,calendar_date date not null unique,day int,
            month int,quarter int,year int)""")

    cursor.execute("""create table if not exists Fact_Sales (
        row_id bigint primary key,
        order_id varchar(30),
        ship_mode varchar(50),
        customer_key int,
        product_key int,
        location_key int,
        order_date_key int,
        ship_date_key int,
        sales decimal(15,2),
        quantity int,
        discount decimal(5,2),
        profit decimal(15,2),
        foreign key (customer_key)
            references Dim_Customer(customer_key),
        foreign key (product_key)
            references Dim_Product(product_key),
        foreign key (location_key)
            references Dim_Location(location_key),
        foreign key (order_date_key)
            references Dim_Date(date_key),
        foreign key (ship_date_key)
            references Dim_Date(date_key))""")

    #Deleting old data in foreign-key-safe order
    cursor.execute("delete from Fact_Sales")
    cursor.execute("delete from Dim_Customer")
    cursor.execute("delete from Dim_Product")
    cursor.execute("delete from Dim_Location")
    cursor.execute("delete from Dim_Date")

    #Inserting dimensions
    cursor.executemany("""insert into Dim_Customer values (%s, %s, %s, %s)""", list(dim_customer.itertuples(index=False, name=None)))
    cursor.executemany("""insert into Dim_Product values (%s, %s, %s, %s, %s)""", list(dim_product.itertuples(index=False, name=None)))
    cursor.executemany("""insert into Dim_Location values (%s, %s, %s, %s, %s, %s)""", list(dim_location.itertuples(index=False, name=None)))
    cursor.executemany("""insert into Dim_Date values (%s, %s, %s, %s, %s, %s)""", [(int(row.date_key),row.calendar_date.date(),int(row.day),int(row.month),int(row.quarter),int(row.year))
        for row in dim_date.itertuples(index=False)])

    #Inserting fact records
    cursor.executemany("""insert into Fact_Sales values (%s, %s, %s, %s, %s, %s,%s, %s, %s, %s, %s, %s)""", list(fact_sales.itertuples(index=False, name=None)))

    #Verifyiing publication
    cursor.execute("select count(*) from Fact_Sales")
    pub_count=cursor.fetchone()[0]
    if pub_count!=len(df):
        raise RuntimeError("Published record count does not match source!")
    con.commit()
    print("\nWarehouse published successfully.")
    print("Source records:", len(df))
    print("Fact records:", pub_count)
    print("Customers:", len(dim_customer))
    print("Products:", len(dim_product))
    print("Locations:", len(dim_location))
    print("Dates:", len(dim_date))

    logging.info("SUCCESS | Source: %s | Published: %s",len(df), pub_count)

except Exception as e:
    if con is not None and con.is_connected():
        con.rollback()
    print("\nPipeline failed:", e)
    logging.exception("Pipeline execution failed")

finally:
    if cursor is not None:
        cursor.close()
    if con is not None and con.is_connected():
        con.close()
    print("Database connection closed.")