import csv
import os
from bs4 import BeautifulSoup

# Load the local HTML file
with open("data/rim_ligue1_2026.html") as f:
    content = f.read()

soup = BeautifulSoup(content, 'html.parser')

# Find all match containers
parent_divs = soup.find_all('div', class_='event__match event__match--withRowLink event__match--twoLine')
extracted_data = []

for div in parent_divs:
    # 1. Extraction
    datetimeDIV = div.find('div', class_="event__time")
    home_teamDIV = div.find('div', class_="wcl-participant_bctDY event__homeParticipant")
    away_teamDIV = div.find('div', class_="wcl-participant_bctDY event__awayParticipant")
    home_goalsDIV = div.find('span', class_="event__score--home")
    away_goalsDIV = div.find('span', class_="event__score--away")
    
    # Get raw values
    raw_date = datetimeDIV.get_text(strip=True) if datetimeDIV else ""
    # We use .find('span') or just .text depending on how deep the name is buried
    home_team = home_teamDIV.find('span').get_text(strip=True) if home_teamDIV and home_teamDIV.find('span') else "Unknown"
    away_team = away_teamDIV.find('span').get_text(strip=True) if away_teamDIV and away_teamDIV.find('span') else "Unknown"
    home_goals = home_goalsDIV.get_text(strip=True) if home_goalsDIV else None
    away_goals = away_goalsDIV.get_text(strip=True) if away_goalsDIV else None

    # 2. Fix the Date (The 2025/2026 logic)
    # Input example: '25.04. 16:30' or '31.12.2025'
    clean_date = raw_date.split(' ')[0] # Remove the time '16:30'
    
    if len(clean_date) <= 6: # It's in DD.MM. format
        day_month = clean_date.strip('.')
        month = int(day_month.split('.')[1])
        # If month is Aug-Dec (8-12), it's 2025. Jan-July (1-7) it's 2026.
        year = "2025" if month >= 8 else "2026"
        final_date = f"{day_month}.{year}"
    else:
        final_date = clean_date # Already has the year

    # 3. Add to list
    extracted_data.append({
        'season': 'Championnat D1 2025/2026',
        'date': final_date,
        'home_team': home_team,
        'away_team': away_team,
        'home_goals': home_goals,
        'away_goals': away_goals
    })

# 4. Save to CSV
output_file = "data/scraped_rim_2026.csv"
keys = extracted_data[0].keys()

with open(output_file, 'w', newline='', encoding='utf-8') as f:
    dict_writer = csv.DictWriter(f, fieldnames=keys)
    dict_writer.writeheader()
    dict_writer.writerows(extracted_data)

print(f"Successfully scraped {len(extracted_data)} matches to {output_file}")