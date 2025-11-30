# ~/airflow/dags/etl_functions.py
import os
import pandas as pd
from collections import Counter
import json
import logging

# 1–2: Load and show first 10 rows
def extract():
    file_path = "/mnt/c/Users/Administrator/airflow/dags/netflix_titles.csv"
    if not os.path.exists(file_path):
        raise FileNotFoundError("netflix_titles.csv not found!")
    df = pd.read_csv(file_path)
    logging.info(f"Extracted {len(df)} rows")
    print(df.head(10))
    return df

# 3–10: Full cleaning pipeline
def transform(df):
    logging.info(f"Before transform: {len(df)} rows")
    
    # 4. Remove rows where title is missing
    df = df.dropna(subset=['title'])
    
    # 5. Lowercase titles
    df['title'] = df['title'].str.lower()
    
    # 6. Optional: filter only movies
    # df = df[df['type'] == 'Movie']
    
    # 12. Drop rows with missing country
    df = df.dropna(subset=['country'])
    
    # 8. Remove duplicates
    df = df.drop_duplicates(subset=['title'])
    
    # 9. Keep only needed columns
    df = df[['title', 'type', 'country', 'release_year']]
    
    # 31. Only keep release_year > 2015
    df = df[df['release_year'] > 2015]
    
    logging.info(f"After transform: {len(df)} rows")
    return df

# 13. Kenya movies only
def get_kenya_movies(df):
    return df[df['country'].str.contains('Kenya', case=False, na=False)]

# 14. Count Indian TV Shows
def count_indian_tv_shows(df):
    indian_shows = df[(df['country'].str.contains('India', case=False, na=False)) & 
                      (df['type'] == 'TV Show')]
    return len(indian_shows)

# 15 & 25 & 34: Save to CSV
def load(df, path="~/airflow/processed/cleaned_netflix.csv"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    full_path = os.path.expanduser(path)
    df.to_csv(full_path, index=False)
    logging.info(f"Saved cleaned data to {full_path}")
    return full_path

# 19. Summary stats
def get_summary(df):
    movies = len(df[df['type'] == 'Movie'])
    shows = len(df[df['type'] == 'TV Show'])
    return {"total_movies": movies, "total_shows": shows}

# 20 & 32. Top 5 countries + save JSON
def save_top_countries(df, path="~/airflow/processed/top_countries.json"):
    top = Counter(df['country']).most_common(5)
    result = [{"country": c, "count": n} for c, n in top]
    full_path = os.path.expanduser(path)
    os.makedirs(os.path.dirname(full_path), exist_ok=True)
    with open(full_path, 'w') as f:
        json.dump(result, f, indent=2)
    logging.info(f"Top countries saved to {full_path}")

# 39. Top 10 directors (if you add director column later)
def top_directors(df_full):
    directors = df_full['director'].dropna()
    top10 = Counter([d.strip() for dirs in directors for d in dirs.split(',')]).most_common(10)
    return top10