"""Overnight data readiness; no broker access and no freshness bypass.

A receipt is written only after the chained pipeline succeeds. It binds the
validated lake objects to the date, so a same-date stale score is not sufficient.
"""
import argparse
from datetime import date, datetime, timedelta
import json
import os

from pipeline_date import IST, resolve_trade_date


# This is a deliberately bounded, dated CM archive for the 2027 rollover,
# not a substitute for the live holiday API. Values are regular-session flags.
# Sources: NSE CM Market Activity Reports (archive, each dated and nonzero trades),
# https://www.nseindia.in/all-reports#cr_equity_archives, accessed 2027-01-01.
# Christmas: NSE/CMTR/71775 (2025-12-12); Saturday mock only: NSE/CMTR/78194
# (2026-12-24). Sunday is not a regular session. Do not infer earlier dates.
_ROLLOVER_2026_CM = {
    date(2026, 12, 24): True,
    date(2026, 12, 25): False,
    date(2026, 12, 26): False,
    date(2026, 12, 27): False,
    date(2026, 12, 28): True,
    date(2026, 12, 29): True,
    date(2026, 12, 30): True,
    date(2026, 12, 31): True,
}

# All 19 dates in the NSE/CMTR/78111 (2026-12-22) regular-market holiday
# circular, including weekend holidays, confirmed in the live CM response.
# Additional API holidays are honored. Any removal/correction requires review;
# never treat a truncated current-year response as a complete calendar.
_CM_2027_REQUIRED = frozenset(date.fromisoformat(value) for value in (
    '2027-01-26', '2027-03-06', '2027-03-10', '2027-03-22', '2027-03-26',
    '2027-04-14', '2027-04-15', '2027-04-19', '2027-05-01', '2027-05-17',
    '2027-06-16', '2027-08-15', '2027-09-04', '2027-10-02', '2027-10-09',
    '2027-10-29', '2027-10-30', '2027-11-14', '2027-12-25',
))


class ReadinessCalendar:
    """Require live CM calendar for this year and positive archived session evidence
    for any date crossed by the year-end lookback. Readiness only, not engine startup.
    """
    def __init__(self, today, holidays):
        self.year = today.year
        self.holidays = frozenset(holidays)
        if (any(type(day) is not date for day in self.holidays)
                or not any(day.year == self.year for day in self.holidays)):
            raise ValueError('Current-year NSE CM calendar unavailable')
        if self.year == 2027:
            if not _CM_2027_REQUIRED.issubset(self.holidays):
                raise ValueError('Current-year NSE CM calendar incomplete; review CMTR78111')
            # Do not silently override contradictory newer exchange information.
            if any(regular and day in self.holidays
                   for day, regular in _ROLLOVER_2026_CM.items()):
                raise ValueError('NSE CM calendar conflicts with dated archive')

    def is_regular(self, day):
        if day.year == self.year:
            return day.weekday() < 5 and day not in self.holidays
        if self.year == 2027 and day in _ROLLOVER_2026_CM:
            return _ROLLOVER_2026_CM[day]
        raise ValueError(f'NSE CM calendar coverage unavailable for {day}')


def load_readiness_calendar(today):
    # The shared loader is unchanged: a live/parse failure still blocks.
    from signal_runtime import load_nse_holidays
    holidays = load_nse_holidays(today, validate_session=False)
    return ReadinessCalendar(today, holidays)


def regular_session(day, calendar):
    if isinstance(calendar, ReadinessCalendar):
        return calendar.is_regular(day)
    # Plain sets remain supported for existing isolated callers/tests. Production
    # readiness entry points use ReadinessCalendar, not a set merged across years.
    if day.year not in {d.year for d in calendar}:
        raise ValueError(f'NSE calendar unavailable for {day.year}')
    return day.weekday() < 5 and day not in calendar


def completed_session(now, holidays):
    target = resolve_trade_date(now=now)
    while True:
        if regular_session(target, holidays):
            return target
        target -= timedelta(days=1)


def recent_sessions(target, holidays, count=5):
    result = []
    while len(result) < count:
        if regular_session(target, holidays):
            result.append(target)
        target -= timedelta(days=1)
    return sorted(result)


def recovery_allowed(now):
    # Delayed scheduled runs must not start a long rebuild near market open.
    hour = now.astimezone(IST).hour
    return hour >= 18 or hour < 6


def lake_client():
    import boto3
    from botocore.config import Config
    return boto3.client('s3', endpoint_url=os.environ['AWS_ENDPOINT_URL'],
                        aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
                        aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'],
                        region_name='auto', config=Config(connect_timeout=10, read_timeout=20,
                                                        retries={'max_attempts': 2}))


def lake_fingerprint(client, bucket, env, target):
    month = f'year={target.year}/month={target.month:02d}'
    prefixes = [f'{env}/market_data/equity_prices/{month}/day={target.day:02d}/',
                f'{env}/features/price_features/{month}/price_features_{target:%Y%m%d}.parquet',
                f'{env}/scores/momentum/{month}/momentum_{target:%Y%m%d}.parquet',
                f'{env}/scores/investmitra_score/{month}/investmitra_score_{target:%Y%m%d}.parquet']
    objects = {}
    for prefix in prefixes:
        found = []
        for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
            found.extend(o for o in page.get('Contents', []) if o['Key'].endswith('.parquet'))
        if not found:
            raise RuntimeError(f'Missing pipeline output: {prefix}')
        for obj in found:
            objects[obj['Key']] = obj['ETag']
    return objects


def read_receipt(client, bucket, key):
    from botocore.exceptions import ClientError
    try:
        return json.loads(client.get_object(Bucket=bucket, Key=key)['Body'].read())
    except ClientError as exc:
        if exc.response.get('Error', {}).get('Code') in ('NoSuchKey', '404'):
            return None
        raise


def receipt_matches(receipt, target, fingerprint, counts):
    if not (receipt and receipt.get('version') == 1
            and receipt.get('date') == target.isoformat()
            and receipt.get('objects') == fingerprint):
        return False
    previous = receipt.get('counts')
    if previous == counts:
        return True
    if not isinstance(previous, dict) or not isinstance(counts, dict):
        return False
    # These two values describe today's company-master classification, not the
    # dated producer outputs. A master refresh can change the eligible universe
    # without changing any prices/scores. inspect() still audits current coverage
    # before reaching this comparison; independently require complete, nonempty
    # coverage in both snapshots before accepting this narrow metadata drift.
    coverage_keys = {'classified_expected', 'classified_eligible'}
    for snapshot in (previous, counts):
        expected = snapshot.get('classified_expected')
        eligible = snapshot.get('classified_eligible')
        if (snapshot.get('signal_ready') is not True
                or type(expected) is not int or expected <= 0
                or type(eligible) is not int or eligible != expected):
            return False
    return ({key: value for key, value in previous.items() if key not in coverage_keys}
            == {key: value for key, value in counts.items() if key not in coverage_keys})


def database_counts(target, sessions):
    import psycopg2
    conn = psycopg2.connect(os.environ['CC_POSTGRES_URL'], connect_timeout=10,
                            options='-c statement_timeout=15000')
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute('SELECT trade_date, COUNT(*) FROM investmitra.equity_prices '
                        "WHERE trade_date = ANY(%s) AND source = 'NSE' GROUP BY trade_date", (sessions,))
            prices = dict(cur.fetchall())
            cur.execute('SELECT COUNT(*) FROM investmitra.daily_scores WHERE score_date = %s '
                        'AND investmitra_score IS NOT NULL', (target,))
            scores = cur.fetchone()[0]
            cur.execute('SELECT COUNT(*) FROM investmitra.equity_prices WHERE trade_date >= %s '
                        'AND trade_date <= %s', (target-timedelta(days=29), target))
            history = cur.fetchone()[0]
        from signal_input_readiness import audit
        coverage = audit(conn, target)
        if coverage['quarantined_ambiguous_symbols']:
            print('Identity quarantine (excluded from entries):', coverage['quarantined_ambiguous_symbols'])
        missing = [d for d in sessions if prices.get(d, 0) <= 0]
        return {'prices': prices.get(target, 0), 'scores': scores, 'history': history,
                'signal_ready': coverage['ready'],
                'classified_expected': coverage['expected_classified_priced_nse_symbols'],
                'classified_eligible': coverage['eligible_classified_priced_nse_symbols']}, missing
    finally:
        conn.close()


def inspect(target, sessions, mark=False, details=None):
    from verify_pipeline_data import verify
    client = lake_client()
    bucket, env = os.getenv('CC_BUCKET_RAW', 'cc-raw'), os.getenv('CC_ENV', 'prod')
    key = f'{env}/pipeline_readiness/{target.isoformat()}.json'
    counts, missing = database_counts(target, sessions)
    def status(reason):
        print(f'Pipeline readiness {target}: {reason}')
        if details is not None:
            details.update(reason=reason, counts=counts)
    if missing or counts['scores'] <= 0 or counts['history'] <= 10000 or not counts.get('signal_ready', False):
        problems = []
        if missing:
            problems.append('missing NSE prices for ' + ', '.join(map(str, missing)))
        if counts['scores'] <= 0:
            problems.append('dated scores missing')
        if counts['history'] <= 10000:
            problems.append('insufficient price history')
        if not counts.get('signal_ready', False):
            problems.append('classified NSE score coverage incomplete')
        reason = '; '.join(problems)
        status(reason)
        if mark:
            raise RuntimeError('Cannot mark ready: ' + reason)
        return False, missing
    # Validate actual date columns, not just filenames or database max dates.
    try:
        for stage in ('prices', 'features', 'momentum', 'composite'):
            verify(target, stage)
        stage = 'output fingerprint'
        fingerprint = lake_fingerprint(client, bucket, env, target)
    except Exception as exc:
        # Exception messages can contain signed URLs or connection details.
        status(f'{stage} validation failed ({type(exc).__name__}); inspect the producer job')
        if mark:
            raise
        return False, missing
    if mark:
        receipt = dict(version=1, date=target.isoformat(), objects=fingerprint, counts=counts,
                       validated_at=datetime.now(IST).isoformat(),
                       run_id=os.getenv('GITHUB_RUN_ID'), commit=os.getenv('GITHUB_SHA'))
        client.put_object(Bucket=bucket, Key=key, Body=json.dumps(receipt).encode('utf-8'),
                          ContentType='application/json')
        status('data validated and completion receipt published')
        return True, []
    receipt = read_receipt(client, bucket, key)
    ready = receipt_matches(receipt, target, fingerprint, counts)
    if ready:
        status('data validated and completion receipt matches')
    elif not receipt:
        status('data checks passed; completion receipt missing; finalize the successful dated rebuild')
    else:
        status('completion receipt differs from current data; rerun dated producers and finalization')
    return ready, missing


def output(values):
    path = os.getenv('GITHUB_OUTPUT')
    if path:
        with open(path, 'a', encoding='utf-8') as handle:
            for key, value in values.items():
                handle.write(f'{key}={value}\n')
    print(json.dumps(values))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--date', type=date.fromisoformat)
    parser.add_argument('--check-cutoff', action='store_true')
    parser.add_argument('--mark-ready', action='store_true')
    parser.add_argument('--check-only', action='store_true')
    args = parser.parse_args()
    now = datetime.now(IST)
    if args.check_cutoff:
        if not recovery_allowed(now):
            raise RuntimeError('Automatic rebuild cutoff reached (06:00 IST)')
        return
    from dotenv import load_dotenv
    load_dotenv('.env.prod')  # CLI on laptop; existing Actions environment wins.
    stage = 'live CM calendar and coverage'
    try:
        holidays = load_readiness_calendar(now.date())
        stage = 'completed session'
        expected = completed_session(now, holidays)
        target = args.date or expected
        if target > expected or not regular_session(target, holidays):
            raise ValueError('Requested date is not a completed regular NSE session')
        stage = 'five-session lookback'
        sessions = recent_sessions(target, holidays)
    except Exception as exc:
        # The report job runs even when this job fails. Emit fail-closed outputs
        # rather than leaving it with an empty reason or an unvalidated date.
        # Never include exception text: provider errors can contain private URLs.
        reason = f'Calendar/session validation failed ({type(exc).__name__}, {stage}); no recovery started'
        output({'date': '', 'ready': 'false', 'recover': 'false',
                'reason': reason, 'dates': '[]'})
        raise RuntimeError(reason) from None
    details = {}
    ready, missing = inspect(target, sessions, mark=args.mark_ready, details=details)
    recover = not ready and not args.check_only and recovery_allowed(now)
    output({'date': target.isoformat(), 'ready': str(ready).lower(),
            'recover': str(recover).lower(), 'reason': details.get('reason', 'validation incomplete'),
            'dates': json.dumps([d.isoformat() for d in (missing or [target])])})
    if not ready and not recover:
        raise RuntimeError('DATA NOT READY: ' + details.get('reason', 'validation incomplete')
                           + '; automated rebuild cutoff reached or check-only requested')


if __name__ == '__main__':
    main()
