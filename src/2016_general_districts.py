"""Sets the district of the U.S. House, State House and State Senate rows in the
2016 general precinct files, which had the number of the county or city instead.

The district of a candidate comes from 20161108__il__general__county.csv.  The
write-in rows have no name, but the statewide precinct file lists one contest
after another, so they belong to the contest of the named rows around them.
Between two contests, it is the one with a named candidate in the same precinct.
The files in counties/ have the same rows in the same order.

Only the district is changed, and nothing is written unless every row is settled.

Run from the root of the repository: python3 src/2016_general_districts.py
"""
import csv
import glob
import re
from itertools import groupby

COUNTY = '2016/20161108__il__general__county.csv'
PRECINCT = '2016/20161108__il__general__precinct.csv'
COUNTIES = '2016/counties/*.csv'

OFFICES = ('U.S. House', 'State House', 'State Senate')

# county, precinct and office, then the district, with or without quotes
DISTRICT = re.compile(r'((?:"[^"]*"|[^",]*),(?:"[^"]*"|[^",]*),"?(?:%s)"?,"?)(\d+)(?="?,)'
                      % '|'.join(map(re.escape, OFFICES)))


def letters(name):
    """Some nicknames have misplaced quotes: CHARLES C.J." BARICEVIC" """
    return re.sub('[^A-Z]', '', name.upper())


def read(path):
    """Returns the lines of the file, and the row of each line."""
    with open(path, encoding='utf-8', newline='') as f:
        lines = f.read().splitlines(keepends=True)
    rows = list(csv.DictReader(lines))
    if len(rows) != len(lines) - 1:
        raise SystemExit(f'{path}: a row is not on a line of its own')
    return lines, rows


def nearest(districts):
    """Returns the last known district at or before each position."""
    last, result = None, []
    for district in districts:
        last = district or last
        result.append(last)
    return result


def find_districts(rows, candidates):
    """Returns the district of each row, or None for the other offices."""
    named = [candidates.get((row['office'], letters(row['candidate']))) for row in rows]

    in_precinct = {}
    for row, district in zip(rows, named):
        if district:
            key = row['county'], row['precinct'], row['office']
            in_precinct.setdefault(key, set()).add(district)

    found = []
    for office, group in groupby(zip(rows, named), key=lambda pair: pair[0]['office']):
        group = list(group)
        known = [district for _, district in group]
        before = nearest(known)
        after = nearest(known[::-1])[::-1]
        for (row, district), previous, following in zip(group, before, after):
            if office in OFFICES and not district:
                if letters(row['candidate']) != 'WRITEIN':
                    raise SystemExit(f'not in {COUNTY}: {row}')
                options = {previous, following} - {None}
                if len(options) > 1:
                    options &= in_precinct.get((row['county'], row['precinct'], office), set())
                if len(options) != 1:
                    raise SystemExit(f'no single district: {row}')
                district = options.pop()
            found.append(district)
    return found


def set_districts(path, lines, rows, districts):
    """Returns the lines with the districts, and the number of rows changed."""
    result, changed = lines[:1], 0
    for line, row, district in zip(lines[1:], rows, districts):
        if district:
            match = DISTRICT.match(line)
            if not match or match.group(2) != row['district']:
                raise SystemExit(f'{path}: cannot read {line}')
            changed += district != row['district']
            line = match.group(1) + district + line[match.end():]
        result.append(line)
    return result, changed


def without_district(row):
    return tuple(value for column, value in row.items() if column != 'district')


def main():
    candidates = {}
    for row in read(COUNTY)[1]:
        if row['office'] in OFFICES:
            key = row['office'], letters(row['candidate'])
            if candidates.setdefault(key, row['district']) != row['district']:
                raise SystemExit(f'{COUNTY}: more than one district for {key}')

    lines, rows = read(PRECINCT)
    districts = find_districts(rows, candidates)
    output = {PRECINCT: set_districts(PRECINCT, lines, rows, districts)}

    # The statewide file has the U.S. House rows twice, the counties' files once.
    statewide, seen = {}, set()
    for office, group in groupby(zip(rows, districts), key=lambda pair: pair[0]['office']):
        if office in OFFICES and office not in seen:
            seen.add(office)
            for row, district in group:
                statewide.setdefault((row['county'], office), []).append((without_district(row), district))

    for path in sorted(glob.glob(COUNTIES)):
        lines, rows = read(path)
        districts = [None] * len(rows)
        for office in OFFICES:
            places = [i for i, row in enumerate(rows) if row['office'] == office]
            expected = statewide.pop((rows[0]['county'], office), [])
            if [without_district(rows[i]) for i in places] != [row for row, _ in expected]:
                raise SystemExit(f'{path}: {office} rows differ from {PRECINCT}')
            for i, (_, district) in zip(places, expected):
                districts[i] = district
        output[path] = set_districts(path, lines, rows, districts)
    if statewide:
        raise SystemExit(f'not in {COUNTIES}: {sorted(statewide)}')

    for path, (lines, changed) in output.items():
        if changed:
            with open(path, 'w', encoding='utf-8', newline='') as f:
                f.writelines(lines)
    print(f'{sum(changed for _, changed in output.values())} rows changed in '
          f'{sum(changed > 0 for _, changed in output.values())} files, '
          f'{output[PRECINCT][1]} of them in {PRECINCT}')


if __name__ == '__main__':
    main()
