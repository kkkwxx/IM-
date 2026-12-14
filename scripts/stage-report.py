"""Summarize IM_STAGE_TRACE=1 records for each measured wall-clock window."""
import collections
import datetime
import json
import math
import pathlib
import re
import sys


def timestamp(value):
    value = re.sub(r"\.\d+", lambda m: m[0][:7].ljust(7, '0'), value)
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def stats(values):
    values.sort()
    return dict(n=len(values), mean=round(sum(values)/len(values), 3),
                p50=values[math.ceil(.50*len(values))-1],
                p95=values[math.ceil(.95*len(values))-1],
                p99=values[math.ceil(.99*len(values))-1], maximum=values[-1])


def report(folder):
    windows = []
    for line in (folder / 'results.jsonl').read_text(encoding='utf-8-sig').splitlines():
        row = json.loads(line)
        if row.get('Kind') in ('group', 'direct'):
            start = timestamp(row['StartedUTC'])
            windows.append((row, start, start+row['WindowSeconds'], collections.defaultdict(list)))
    for process in ('logic', 'gateway-a', 'gateway-b'):
        with (folder / (process+'.log')).open(encoding='utf-8-sig') as log:
            for line in log:
                if '"msg":"timing"' not in line:
                    continue
                event = json.loads(line)
                at = timestamp(event['time'])
                for _, start, end, data in windows:
                    if start <= at < end:
                        data[process+'.'+event['stage']+'_ms'].append(event['us']/1000)
                        if 'backlog' in event:
                            data[process+'.backlog'].append(event['backlog'])
                        break
    for row, _, _, data in windows:
        if not data:
            raise ValueError('no timing records for measured window')
        yield dict(rate=row['Rate'], round=row['Round'], start=row['StartedUTC'],
                   stages={key: stats(values) for key, values in sorted(data.items())})


if __name__ == '__main__':
    for name in sys.argv[1:]:
        directory = pathlib.Path(name)
        results = list(report(directory))
        (directory / 'stages.json').write_text(json.dumps(results, indent=2)+'\n', encoding='utf8')
        for result in results:
            print(directory.name, result['rate'], 'msg/s, round', result['round'])
            for key, values in result['stages'].items():
                print(key, values)
