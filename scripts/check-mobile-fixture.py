"""Verify the fixed localhost catalog fixture using a disposable CA."""

import argparse
from decimal import Decimal
import json
import ssl
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ca', required=True)
    args = parser.parse_args()
    context = ssl.create_default_context(cafile=args.ca)
    origin = 'https://127.0.0.1:8791/mobile/v1'

    def get(path, query=None, auth=True):
        url = f'{origin}/{path}' + ('?' + urlencode(query) if query else '')
        identity = str(uuid4())
        headers = {'X-Request-ID': identity}
        if auth:
            headers['Authorization'] = 'Bearer parity-android-disposable-fixture-session-v1'
        request = Request(url, headers=headers)
        started = time.perf_counter()
        try:
            response = urlopen(request, context=context, timeout=5)
        except HTTPError as failure:
            response = failure
        with response:
            body = json.loads(response.read(65_537))
            assert body['version'] == 1 and body['request_id'] == identity
            return response.code, body['data'], (time.perf_counter() - started) * 1000

    status, state, _ = get('health')
    assert status == 200 and state['synthetic'] and state['catalog'] == 'current'
    assert state['history'] == 'unavailable' and state['execution'] == 'disabled'
    assert get('health', auth=False)[0] == 401
    status, search, _ = get('search', {'q': 'SYN-EQ'})
    assert status == 200 and search['generation'] == state['generation']
    cash = [x for x in search['rows'] if x['venue'] in ('FIXTURE-XA', 'FIXTURE-XB')]
    assert len(cash) == 2 and cash[0]['instrument'] == cash[1]['instrument'] and cash[0]['listing'] != cash[1]['listing']
    for row in cash:
        assert get('search', {'q': 'SYN-EQ', 'venue': row['venue_id']})[1]['rows'] == [row]
        assert get(f"instruments/{row['instrument']}", {'listing': row['listing']})[1]['row'] == row
        assert get(f"instruments/{row['instrument']}", {'listing': str(uuid4())})[0] == 404
    status, result, _ = get('search', {'q': 'currency-option', 'kind': 'option'})
    option = next(row for row in result['rows'] if row['symbol'] == 'SYN-CURRENCY-OPTION')
    assert status == 200 and Decimal(option['tick']) == Decimal('0.005') and option['currency'] == 'XYQ' and Decimal(option['strike']) == Decimal('100.25')
    cursor = get('search', {'q': 'Synthetic', 'limit': 1})[1]['cursor']
    assert cursor and get('search', {'q': 'Synthetic', 'limit': 1, 'cursor': cursor})[0] == 200
    assert get('search', {'q': 'currency-option', 'limit': 1, 'cursor': cursor})[0] == 409
    samples = sorted(get('search', {'q': 'Synthetic'})[2] for _ in range(25))
    print(json.dumps({'checked': ['authority', 'correlation', 'venue', 'identity', 'precision', 'cursor'],
                      'requests': len(samples), 'https_search_ms': [samples[12], samples[23], samples[-1]]}, indent=2))


if __name__ == '__main__':
    main()
