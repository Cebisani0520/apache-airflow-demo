#!/usr/bin/env python3
# This is a minimal script that reads from raw_sample.csv and applies transformations
# Used for testing the Airflow pipeline without Spark dependencies

import csv
import os

print("Starting simple data transformation job")

# Input file path
input_file = "/opt/airflow/data/raw_sample_large.csv"
print(f"Reading data from {input_file}")

# Create output directory
output_dir = "/tmp/transformed.csv"
os.makedirs(output_dir, exist_ok=True)

# Check if input file exists
if not os.path.exists(input_file):
    print(f"Error: Input file {input_file} does not exist")
    exit(1)

# Read input data
input_data = []
with open(input_file, 'r', newline='') as f:
    reader = csv.reader(f)
    for row in reader:
        input_data.append(row)

print(f"Read {len(input_data)} rows from {input_file}")

# Apply transformations while respecting the database schema
transformed_data = []
header = input_data[0]  # Keep the original header
transformed_data.append(header)

print(f"Processing data with schema: {header}")

for row in input_data[1:]:
    name, email, signup_date, score = row
    
    # Example transformation 1: Convert names to title case
    name = name.title()
    
    # Example transformation 2: Normalize email to lowercase
    email = email.lower()
    
    # Example transformation 3: Double the score (just as an example transformation)
    # Convert to float, double it, then back to string
    try:
        score_float = float(score)
        # Cap the score at 25 to demonstrate a business rule
        score_float = min(score_float * 2, 25.0)
        score = str(score_float)
    except ValueError:
        # Keep original if not a valid number
        pass
        
    # Create transformed row with the same schema
    transformed_row = [name, email, signup_date, score]
    transformed_data.append(transformed_row)
    
    # Print for debugging
    print(f"Transformed row: {name}, {email}, {signup_date}, {score}")

# Write to CSV file
output_file = os.path.join(output_dir, "part-00000.csv")
print(f"Writing {len(transformed_data)} rows to {output_file}")

with open(output_file, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerows(transformed_data)

print(f"Data transformed and written successfully to {output_file}")
