import sys
import csv
from collections import defaultdict
from urllib.parse import urlsplit


def normalize_site(site):
    site = site.strip().lower()
    if "://" in site:
        parsed = urlsplit(site)
        host = parsed.hostname
    else:
        host = site.split("/", 1)[0]
    if host.startswith("www."):
        host = host[4:]
        
    return host.rstrip(".") # without url, /


def print_top5(date, counts):
    
    items = list(counts.items())
    items.sort(key=lambda x: (-x[1], x[0]))
    top5 = items[:5]

    for site, cnt in top5:
        print(f"{date}\t{site}\t{cnt}")


def mapper():
    reader = csv.reader(sys.stdin, delimiter=";")

    for row in reader:
        site_raw = row[0].strip()
        time = row[1].strip()
        
        site = normalize_site(site_raw)
        parts = time.split()
        date = parts[0]
        print(f"{date}\t{site}")


def reducer():
    current_date = None
    counts = defaultdict(int)

    for line in sys.stdin:
        line = line.rstrip("\n")
        parts = line.split("\t", 1)
        date, site = parts[0], parts[1]

        if current_date is None:
            current_date = date

        if date != current_date:
            print_top5(current_date, counts)
            current_date = date
            counts = defaultdict(int)

        counts[site] += 1

    print_top5(current_date, counts) # last date


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "mapper":
        mapper()
    elif mode == "reducer":
        reducer()
